"""Exercise both branches of a file backup without contacting a remote service."""

import fcntl
import os
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from twindb_backup.backup import _backup_stream
from twindb_backup.configuration.compression import CompressionConfig
from twindb_backup.copy.file_copy import FileCopy
from twindb_backup.modifiers.exceptions import ModifierException
from twindb_backup.restore import restore_from_file
from twindb_backup.source.file_source import FileSource

pytestmark = pytest.mark.timeout(15, method="thread")


@pytest.fixture(name="backup")
def fixture_backup(tmp_path, monkeypatch):
    """Stream a directory through the real modifiers into a consuming destination."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("socket.gethostname", lambda: "test-host")
    source = tmp_path / "source"
    source.mkdir()
    (source / "empty").touch()
    (source / "data.bin").write_bytes(os.urandom(2 * 1024**2))
    local = tmp_path / "local"

    def run(gpg=None):
        config = SimpleNamespace(
            compression=CompressionConfig(program="gzip"),
            keep_local_path=str(local),
            gpg=gpg,
            destination=Mock(side_effect=AssertionError("unexpected remote access")),
            exporter=Mock(),
        )
        uploaded = {}

        def save(stream, key):
            with stream as reader:
                uploaded[key] = reader.read()
                assert len(uploaded[key]) > fcntl.fcntl(reader, fcntl.F_GETPIPE_SZ)

        _backup_stream(config, FileSource("source", "daily"), SimpleNamespace(save=save))
        ((key, data),) = uploaded.items()
        assert key.endswith(".tar.gz.gpg" if gpg else ".tar.gz")
        assert [p for p in local.rglob("*") if p.is_file()] == [local / key]
        assert (local / key).read_bytes() == data
        return config, FileCopy(path=key)

    return run


def restore_and_compare(config, copy, tmp_path):
    """Check all files, including the empty file, after extraction."""
    output = tmp_path / "output"
    restore_from_file(config, copy, str(output))
    for path in (tmp_path / "source").iterdir():
        assert (output / "source" / path.name).read_bytes() == path.read_bytes()
    config.exporter.export.assert_called_once()


def test_encrypted_local_copy(backup, gpg_config, tmp_path):
    """Restore the retained ciphertext with the private key in GNUPGHOME alone."""
    config, copy = backup(gpg_config)
    restore_and_compare(config, copy, tmp_path)


def test_plain_local_copy(backup, tmp_path):
    """Keep and restore the compressed archive when GPG is disabled."""
    config, copy = backup()
    restore_and_compare(config, copy, tmp_path)


def test_missing_local_copy(backup, gpg_config, tmp_path):
    """Fetch the encrypted archive from the destination on a local miss."""
    config, copy = backup(gpg_config)
    remote = (tmp_path / "local" / copy.key).rename(tmp_path / "remote")
    destination = Mock()
    destination.get_stream.side_effect = lambda _: remote.open("rb")
    config.destination = Mock(return_value=destination)
    restore_and_compare(config, copy, tmp_path)
    destination.get_stream.assert_called_once_with(copy)


def test_local_decryption_failure(backup, gpg_config, tmp_path, caplog):
    """Reject truncated ciphertext without fallback or a success report."""
    config, copy = backup(gpg_config)
    with (tmp_path / "local" / copy.key).open("r+b") as archive:
        archive.truncate(os.fstat(archive.fileno()).st_size - 16)

    with pytest.raises(ModifierException, match="gpg"):
        restore_from_file(config, copy, str(tmp_path / "output"))
    assert "Successfully restored" not in caplog.text
    config.exporter.export.assert_not_called()


@pytest.mark.parametrize("failure", ["gpg", "tee"])
def test_backup_modifier_failure(failure, gpg_config, tmp_path, monkeypatch):
    """A destination can reach EOF even if encryption or the local write failed."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("socket.gethostname", lambda: "test-host")
    source = FileSource("input", "daily")
    (tmp_path / "input").write_bytes(os.urandom(2 * 1024**2))
    local = tmp_path / "local"
    if failure == "gpg":
        gpg_config = SimpleNamespace(keyring=gpg_config.keyring, recipient="missing@example.invalid")
    else:
        # A directory at the output filename makes tee fail even when run as root.
        (local / (source.get_name() + ".gz.gpg")).mkdir(parents=True)

    def consume(stream, _key):
        with stream as reader:
            reader.read()

    config = SimpleNamespace(compression=CompressionConfig(), keep_local_path=str(local), gpg=gpg_config)
    with pytest.raises(ModifierException, match=failure):
        _backup_stream(config, source, SimpleNamespace(save=consume))
    assert not list(local.rglob("*.gz"))
