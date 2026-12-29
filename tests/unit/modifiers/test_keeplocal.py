"""Check the modifier that keeps a local copy of a backup."""

import os
import stat

import pytest

from twindb_backup.modifiers.keeplocal import KeepLocal


def test_keeplocal(input_file, tmpdir):
    local_dir = str(tmpdir.join("/foo/bar"))
    with open(str(input_file), "r") as f:
        m = KeepLocal(f, str(local_dir))
        assert m.local_path == local_dir


def test_keeplocal_saves_file(input_file, tmpdir):
    local_copy = tmpdir.join("foo")

    with open(str(input_file), "r") as f:
        m = KeepLocal(f, str(local_copy))
        with m.get_stream() as m_f:
            remote_copy = m_f.read().decode("utf-8")
            with open(str(local_copy), "r") as l:
                assert l.read() == remote_copy


def test_local_copy_is_private(input_file, tmp_path, shared_umask):
    """Only the owner can read the copy or open the directories that the tool makes."""
    backup_dir = tmp_path / "local"
    local_copy = backup_dir / "master1" / "hourly" / "files" / "_etc.tar.gz"

    with open(str(input_file), "rb") as source:
        with KeepLocal(source, str(local_copy)).get_stream(check=True) as stream:
            assert stream.read() == b"foo bar"

    assert local_copy.read_bytes() == b"foo bar"
    modes = {path.name: stat.S_IMODE(path.stat().st_mode) for path in [backup_dir, *backup_dir.rglob("*")]}
    assert modes == {"local": 0o700, "master1": 0o700, "hourly": 0o700, "files": 0o700, "_etc.tar.gz": 0o600}
    assert os.umask(shared_umask) == shared_umask


@pytest.mark.usefixtures("shared_umask")
def test_existing_directory_mode(input_file, tmp_path):
    """A directory that is there already keeps the mode that an administrator gave it."""
    backup_dir = tmp_path / "local"
    backup_dir.mkdir(mode=0o750)

    with open(str(input_file), "rb") as source:
        KeepLocal(source, str(backup_dir / "copy"))

    assert stat.S_IMODE(backup_dir.stat().st_mode) == 0o750
