"""FileSource().get_stream() with a tar that writes more to stderr than a pipe holds."""

# tar prints a warning for every file it can't read or that changes while it
# reads it. Each test reads the stream to its end within a time bound: a tar
# blocked on a full stderr pipe never ends it.

import signal
from io import BytesIO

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
    mock_log.warning.assert_not_called()


def test_tar_warns_big_stderr(stderr_flood, run_bounded):
    """Exit 1 keeps all archive bytes and reports the diagnostics after the stream closes."""
    tar = stderr_flood("tar", exit_code=1)
    src = FileSource("/foo/bar", "daily")

    with mock.patch("twindb_backup.source.file_source.LOG") as mock_log:
        assert run_bounded(lambda: read_stream(src), tar) == tar.stdout

    mock_log.warning.assert_called_once_with("tar exited with status 1 while backing up %s: %s", src.path, tar.stderr)
    mock_log.error.assert_not_called()


@mock.patch("twindb_backup.source.file_source.LOG")
def test_tar_warns_without_stderr(mock_log):
    """A silent exit 1 still identifies the source and the status."""
    src = FileSource("/foo/bar", "daily")
    proc = mock.Mock(stdout=BytesIO(b"archive"), returncode=1)
    with mock.patch("twindb_backup.util.Popen", return_value=proc):
        assert read_stream(src) == b"archive"

    mock_log.warning.assert_called_once_with(
        "tar exited with status 1 while backing up %s: %s", src.path, "no diagnostics"
    )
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


@pytest.mark.parametrize("exit_code", [2, 3])
def test_tar_fails_big_stderr(stderr_flood, run_bounded, exit_code):
    """Fatal tar exits still fail the run after the consumer reads the archive."""
    tar = stderr_flood("tar", exit_code=exit_code)
    src = FileSource("/foo/bar", "daily")

    def consume():
        with src.get_stream() as stream:
            assert stream.read() == tar.stdout

    with mock.patch("twindb_backup.source.file_source.LOG") as mock_log:
        with pytest.raises(SystemExit) as exc_info:
            run_bounded(consume, tar)

    assert exc_info.value.code == 1
    mock_log.warning.assert_not_called()
    mock_log.error.assert_called_once_with("Failed to read from %s: %s", "/foo/bar", tar.stderr)


@mock.patch("twindb_backup.source.file_source.LOG")
def test_tar_killed(mock_log):
    """A negative return code means a signal terminated tar."""
    proc = mock.Mock(stdout=BytesIO(), returncode=-signal.SIGHUP)
    with mock.patch("twindb_backup.util.Popen", return_value=proc), pytest.raises(SystemExit) as exc_info:
        read_stream(FileSource("/foo/bar", "daily"))

    assert exc_info.value.code == 1
    mock_log.error.assert_called_once_with("Failed to read from %s: %s", "/foo/bar", b"")
    mock_log.warning.assert_not_called()


@mock.patch("twindb_backup.source.file_source.LOG")
def test_tar_launch_failure(mock_log):
    """Failure to start tar still terminates the run."""
    error = FileNotFoundError("tar")
    with mock.patch("twindb_backup.util.Popen", side_effect=error), pytest.raises(SystemExit) as exc_info:
        read_stream(FileSource("/foo/bar", "daily"))

    assert exc_info.value.code == 1
    mock_log.error.assert_called_once_with("Failed to run %s: %s", ["tar", "cf", "-", "/foo/bar"], error)
    mock_log.warning.assert_not_called()


def test_consumer_failure(stderr_flood, run_bounded):
    """An exception from the caller takes precedence over tar's exit status."""
    tar = stderr_flood("tar", exit_code=1)

    def consume():
        with FileSource("/foo/bar", "daily").get_stream() as stream:
            assert stream.read() == tar.stdout
            raise RuntimeError("destination failed")

    with pytest.raises(RuntimeError, match="destination failed"):
        run_bounded(consume, tar)
