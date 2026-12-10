"""
FileSource().get_stream() with a tar that writes more to stderr than a pipe holds.

tar prints a warning for every file it can't read or that changes while it
reads it. Each test reads the stream to its end within a time bound: a tar
blocked on a full stderr pipe never ends it.
"""

import mock
import pytest

from twindb_backup.source.file_source import FileSource


def read_stream(source):
    with source.get_stream() as stream:
        return stream.read()


def test_get_stream_tar_succeeds_with_a_lot_of_stderr(stderr_flood, run_bounded):
    tar = stderr_flood("tar")
    src = FileSource("/foo/bar", "daily")

    with mock.patch("twindb_backup.source.file_source.LOG") as mock_log:
        assert run_bounded(lambda: read_stream(src), tar) == tar.stdout

    mock_log.error.assert_not_called()


@pytest.mark.parametrize("exit_code", [1, 2])
def test_get_stream_tar_fails_with_a_lot_of_stderr(stderr_flood, run_bounded, exit_code):
    """tar's exit code 1, for files that changed while it read them, is a failure too."""
    tar = stderr_flood("tar", exit_code=exit_code)
    src = FileSource("/foo/bar", "daily")

    with mock.patch("twindb_backup.source.file_source.LOG") as mock_log:
        with pytest.raises(SystemExit) as exc_info:
            run_bounded(lambda: read_stream(src), tar)

    assert exc_info.value.code == 1
    mock_log.error.assert_called_once_with("Failed to read from %s: %s", "/foo/bar", tar.stderr)
