"""A file restore that fails exits non-zero, says what is incomplete and ends with the reason."""

import os
import shutil
import subprocess  # nosec B404 - only GnuPG with disposable keys
import tarfile
from io import BytesIO
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from click.testing import CliRunner

from twindb_backup import LOG
from twindb_backup.cli import main

pytestmark = pytest.mark.timeout(30, method="thread")

COPY = "host/daily/files/_data-2026-12-29_00_00_00.tar.gz"
MEMBERS = [f"data/{number:02}" for number in range(16)]
MISSING = "The secret key for this backup is missing"
NOT_IN_KEYRING = f"{MISSING}, or gpg can't use it because its public key isn't in the keyring"


@pytest.fixture(name="archive", scope="module")
def fixture_archive():
    """A backup of files that don't compress, so half of it holds some of them."""
    archive = BytesIO()
    with tarfile.open(fileobj=archive, mode="w:gz") as tar:
        for name in MEMBERS:
            member = tarfile.TarInfo(name)
            member.size = 64 * 1024
            tar.addfile(member, BytesIO(os.urandom(member.size)))
    return archive.getvalue()


def run_gpg(*args, **kwargs):
    """Run gpg in the GnuPG home of the test and return its output."""
    command = [shutil.which("gpg"), "--batch", "--trust-model", "always", *args]
    return subprocess.run(command, check=True, stdout=subprocess.PIPE, **kwargs).stdout  # nosec B603 - see above


def encrypt(data, *recipients):
    """Encrypt a backup to one or more keys."""
    return run_gpg("--encrypt", *(f"--recipient={recipient}" for recipient in recipients), input=data)


def generate_key(name, passphrase=None):
    """Make another key in the GnuPG home of the test."""
    run_gpg(
        "--pinentry-mode=loopback", "--passphrase", passphrase or "", "--quick-generate-key", name, "rsa2048", "encr"
    )


def fingerprint(name):
    """Return the fingerprint of a key. Its last 16 digits are the key ID that a backup has."""
    records = [line.split(":") for line in run_gpg("--with-colons", "--list-keys", name).decode().splitlines()]
    return next(record[9] for record in records if record[0] == "fpr")


@pytest.fixture(name="restore")
def fixture_restore(tmp_path):
    """Return a function that restores a backup from keep_local_path with the command line tool."""
    output = tmp_path / "out"

    def run(backup, gpg=None):
        copy = COPY + (".gpg" if gpg else "")
        config = tmp_path / "backup.cfg"
        config.write_text(
            f"[destination]\nbackup_destination=s3\nkeep_local_path={tmp_path / 'local'}\n"
            + (f"[gpg]\nkeyring={gpg.keyring}\nrecipient={gpg.recipient}\n" if gpg else "")
        )
        path = tmp_path / "local" / copy
        path.parent.mkdir(parents=True)
        if backup is None:
            path.mkdir()
        else:
            path.write_bytes(backup)
        with patch.object(LOG, "handlers"):
            result = CliRunner().invoke(main, ["--config", str(config), "restore", "file", copy, "--dst", str(output)])
        return SimpleNamespace(
            code=result.exit_code,
            output=result.output,
            last_line=result.output.splitlines()[-1],
            files=sorted(str(path.relative_to(output)) for path in output.rglob("*") if path.is_file()),
            incomplete=f"The restore of {copy} is incomplete: {output} doesn't have all of its files" in result.output,
        )

    return run


@pytest.fixture(name="no_secret_key")
def fixture_no_secret_key(tmp_path, monkeypatch):
    """Return a function that moves the test to a GnuPG home without any key."""
    home = tmp_path / "empty"
    home.mkdir(mode=0o700)

    def switch():
        monkeypatch.setenv("GNUPGHOME", str(home))

    yield switch
    command = [shutil.which("gpgconf"), "--homedir", str(home), "--kill", "gpg-agent"]
    subprocess.run(command, check=True)  # nosec B603 - see above


@pytest.fixture(name="fake_cat")
def fixture_fake_cat(tmp_path, monkeypatch):
    """Return a function that puts a shell script in the place of the cat that reads a local copy."""

    def install(script):
        programs = tmp_path / "bin"
        programs.mkdir()
        (programs / "cat").write_text(f"#!/bin/sh\n{script}\n")
        (programs / "cat").chmod(0o755)
        monkeypatch.setenv("PATH", f"{programs}:{os.environ['PATH']}")

    return install


def check_failure(result):
    """Check what every failed restore has in common."""
    assert result.code == 1
    assert result.incomplete, result.output
    assert "Successfully restored" not in result.output


@pytest.mark.parametrize("encrypted", [False, True])
def test_whole_backup(restore, archive, request, encrypted):
    """The backup that the other tests damage restores in full."""
    gpg = request.getfixturevalue("gpg_config") if encrypted else None
    result = restore(encrypt(archive, gpg.recipient) if gpg else archive, gpg)

    assert result.code == 0
    assert result.files == MEMBERS
    assert "Successfully restored" in result.output
    assert not result.incomplete


def test_damaged_backup(restore, archive):
    """Half of an unencrypted backup leaves some files, and isn't a success."""
    result = restore(archive[: len(archive) // 2])

    check_failure(result)
    assert 0 < len(result.files) < len(MEMBERS)
    assert f"Failed to extract {COPY}: tar exited with code 2" in result.last_line


def test_damaged_encrypted_backup(restore, archive, gpg_config):
    """The reason is gpg's failure, not the tar that ran out of input. The secret key isn't missing."""
    backup = encrypt(archive, gpg_config.recipient)
    result = restore(backup[: len(backup) // 2], gpg_config)

    check_failure(result)
    assert 0 < len(result.files) < len(MEMBERS)
    assert "gpg" in result.last_line
    assert MISSING not in result.output


def test_corrupt_archive_in_gpg(restore, archive, gpg_config):
    """A backup that was cut before its encryption decrypts well, and still isn't a success."""
    result = restore(encrypt(archive[: len(archive) // 2], gpg_config.recipient), gpg_config)

    check_failure(result)
    assert "tar exited with code 2" in result.last_line


@pytest.mark.parametrize("encrypted", [False, True])
def test_unreadable_local_copy(restore, request, encrypted):
    """The reason is the copy that can't be read, not the gpg or tar that got nothing."""
    result = restore(None, request.getfixturevalue("gpg_config") if encrypted else None)

    check_failure(result)
    assert "Failed to read" in result.last_line
    assert "Is a directory" in result.last_line


@pytest.mark.parametrize("encrypted", [False, True])
def test_read_error(restore, archive, request, fake_cat, encrypted):
    """A disk can also fail in the middle of a copy. Then gpg fails too, but it isn't the reason."""
    gpg = request.getfixturevalue("gpg_config") if encrypted else None
    fake_cat('head -c 500000 "$1"\necho "Input/output error" >&2\nexit 1')
    result = restore(encrypt(archive, gpg.recipient) if gpg else archive, gpg)

    check_failure(result)
    assert 0 < len(result.files) < len(MEMBERS)
    assert "Failed to read" in result.last_line
    assert "Input/output error" in result.last_line


@pytest.mark.parametrize("trap", ["", "trap '' PIPE"])
def test_reader_stopped(restore, archive, gpg_config, fake_cat, trap):
    """The reason stays gpg's if the disk was fine, and only the end of gpg stopped the reader."""
    # An endless copy that starts with a packet of an unknown version, so gpg is the first to give up.
    fake_cat(f"{trap}\nprintf '\\211'\nexec yes")
    result = restore(archive, gpg_config)

    check_failure(result)
    assert "Failed to read" not in result.output
    assert "gpg" in result.last_line


def test_missing_keyring(restore, archive, tmp_path):
    """The directory is there already when gpg's settings turn out to be wrong."""
    keyring = tmp_path / "nonexistent.kbx"
    result = restore(archive, SimpleNamespace(keyring=keyring, recipient="backup@example.invalid"))

    check_failure(result)
    assert not result.files
    assert str(keyring) in result.last_line


def test_missing_secret_key(restore, archive, gpg_config, no_secret_key):
    """The last line names the key: its ID in the backup, and its fingerprint and user in the keyring."""
    backup = encrypt(archive, gpg_config.recipient)
    key = fingerprint(gpg_config.recipient)
    no_secret_key()
    result = restore(backup, gpg_config)

    check_failure(result)
    assert not result.files
    assert result.last_line.endswith(f"{MISSING}: {key[-16:]} ({key} {gpg_config.recipient})")


def test_missing_former_key(restore, archive, gpg_config):
    """The key is the one of the backup, not the recipient in the configuration."""
    generate_key("former@example.invalid")
    backup = encrypt(archive, "former@example.invalid")
    key = fingerprint("former@example.invalid")
    run_gpg("--yes", "--delete-secret-and-public-key", key)
    result = restore(backup, gpg_config)

    check_failure(result)
    assert result.last_line.endswith(f"{NOT_IN_KEYRING} {gpg_config.keyring}: {key[-16:]}")


@pytest.mark.parametrize("valid", [True, False])
def test_key_not_in_keyring(restore, archive, gpg_config, tmp_path, valid):
    """The secret key of an older backup is there, but gpg uses it only if the public key is in the keyring too."""
    generate_key("new@example.invalid")
    keyring = tmp_path / "new.kbx"
    if valid:
        new_key = run_gpg("--export", "new@example.invalid")
        run_gpg("--no-default-keyring", "--keyring", str(keyring), "--import", input=new_key)
    else:
        keyring.write_text("not a keyring")
    backup = encrypt(archive, gpg_config.recipient)
    result = restore(backup, SimpleNamespace(keyring=keyring, recipient="new@example.invalid"))

    check_failure(result)
    key_id = fingerprint(gpg_config.recipient)[-16:]
    assert result.last_line.endswith(f"{NOT_IN_KEYRING} {keyring}: {key_id}")


@pytest.mark.parametrize("setting", ["agent-program /nonexistent", "no-autostart"])
def test_no_agent(restore, archive, gpg_config, setting):
    """The key is there, but gpg can't ask its agent for it. A second key that isn't in the keyring doesn't matter."""
    generate_key("former@example.invalid")
    recipients = [gpg_config.recipient, "former@example.invalid"]
    backup = encrypt(archive, *recipients)
    key, former = map(fingerprint, recipients)
    run_gpg("--yes", "--delete-secret-and-public-key", former)
    subprocess.run([shutil.which("gpgconf"), "--kill", "gpg-agent"], check=True)  # nosec B603 - see above
    with open(os.path.join(os.environ["GNUPGHOME"], "gpg.conf"), "w", encoding="utf-8") as config:
        config.write(f"{setting}\n")
    result = restore(backup, gpg_config)

    check_failure(result)
    names = f"{key[-16:]} ({key} {gpg_config.recipient}) or {former[-16:]}"
    assert result.last_line.endswith(
        f"gpg-agent doesn't run, and gpg needs it for the secret key of this backup: {names}"
    )


def test_missing_secret_keys(restore, archive, gpg_config, no_secret_key):
    """One of the keys is enough, so the last line names each."""
    generate_key("second@example.invalid")
    recipients = [gpg_config.recipient, "second@example.invalid"]
    backup = encrypt(archive, *recipients)
    keys = [fingerprint(recipient) for recipient in recipients]
    no_secret_key()
    result = restore(backup, gpg_config)

    check_failure(result)
    names = [f"{key[-16:]} ({key} {recipient})" for key, recipient in zip(keys, recipients)]
    assert result.last_line.endswith(f"{MISSING}: {names[0]} or {names[1]}")


def test_one_of_two_keys(restore, archive, gpg_config):
    """A damaged backup isn't blamed on a key that gpg didn't need."""
    generate_key("second@example.invalid")
    backup = encrypt(archive, gpg_config.recipient, "second@example.invalid")
    run_gpg("--yes", "--delete-secret-keys", fingerprint("second@example.invalid"))
    result = restore(backup[: len(backup) // 2], gpg_config)

    check_failure(result)
    assert MISSING not in result.output


def test_locked_secret_key(restore, archive, gpg_config):
    """A key that gpg can't unlock isn't missing. gpg reports NO_SECKEY for it too."""
    home = os.environ["GNUPGHOME"]
    with open(os.path.join(home, "gpg-agent.conf"), "w", encoding="utf-8") as agent:
        agent.write("pinentry-program /bin/false\nmax-cache-ttl 0\ndefault-cache-ttl 0\n")
    subprocess.run([shutil.which("gpgconf"), "--kill", "gpg-agent"], check=True)  # nosec B603 - see above
    generate_key("locked@example.invalid", passphrase=os.urandom(8).hex())
    result = restore(encrypt(archive, "locked@example.invalid"), gpg_config)

    check_failure(result)
    assert "NO_SECKEY" in result.output
    assert MISSING not in result.output
