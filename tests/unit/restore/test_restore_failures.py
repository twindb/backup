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
    """gpg's failure is the reason, not the tar that ran out of input."""
    backup = encrypt(archive, gpg_config.recipient)
    result = restore(backup[: len(backup) // 2], gpg_config)

    check_failure(result)
    assert 0 < len(result.files) < len(MEMBERS)
    assert "gpg" in result.last_line


def test_corrupt_archive_in_gpg(restore, archive, gpg_config):
    """A backup that was cut before its encryption decrypts well, and still isn't a success."""
    result = restore(encrypt(archive[: len(archive) // 2], gpg_config.recipient), gpg_config)

    check_failure(result)
    assert "tar exited with code 2" in result.last_line


def test_unreadable_local_copy(restore):
    """A source that ends the program with SystemExit doesn't hide that the restore is incomplete."""
    check_failure(restore(None))
