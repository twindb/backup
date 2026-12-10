"""FileSource().get_stream() with a tar that writes more to stderr than a pipe holds."""

# tar prints a warning for every file it can't read or that changes while it
# reads it. Each test reads the stream to its end within a time bound: a tar
# blocked on a full stderr pipe never ends it.

import mock
import pytest

from twindb_backup.source.file_source import FileSource


def read_stream(source):
    """Read the whole stream of ``source``."""
    with source.get_stream() as stream:
        return stream.read()


def test_tar_ok_big_stderr(stderr_flood, run_bounded):
    """A tar that succeeds with a lot of stderr streams the archive."""
    tar = stderr_flood("tar")
    src = FileSource("/foo/bar", "daily")

    with mock.patch("twindb_backup.source.file_source.LOG") as mock_log:
        assert run_bounded(lambda: read_stream(src), tar) == tar.stdout

    mock_log.error.assert_not_called()


def test_tar_closed_by_caller(stderr_flood, run_bounded):
    """A caller that reads the archive and closes the stream ends normally, as on master."""
    tar = stderr_flood("tar")
    src = FileSource("/foo/bar", "daily")

    def read_and_close():
        with src.get_stream() as stream:
            data = stream.read()
            stream.close()
        return data

    with mock.patch("twindb_backup.source.file_source.LOG") as mock_log:
        assert run_bounded(read_and_close, tar) == tar.stdout

    mock_log.error.assert_not_called()


@pytest.mark.parametrize("exit_code", [1, 2])
def test_tar_fails_big_stderr(stderr_flood, run_bounded, exit_code):
    """A tar that fails with a lot of stderr is logged and exits; exit code 1 (file changed) too."""
    tar = stderr_flood("tar", exit_code=exit_code)
    src = FileSource("/foo/bar", "daily")

    with mock.patch("twindb_backup.source.file_source.LOG") as mock_log:
        with pytest.raises(SystemExit) as exc_info:
            run_bounded(lambda: read_stream(src), tar)

    assert exc_info.value.code == 1
    mock_log.error.assert_called_once_with("Failed to read from %s: %s", "/foo/bar", tar.stderr)
