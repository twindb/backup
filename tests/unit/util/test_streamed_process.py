"""Tests for StreamedProcess: stdout in a pipe for the caller, stderr in a file."""

import tempfile
from subprocess import PIPE

import mock
import pytest

from twindb_backup.util import StreamedProcess


@pytest.fixture
def empty_tempdir(tmp_path, monkeypatch):
    """Make the tempfile module create its files in a new, empty directory."""
    path = tmp_path / "tempdir"
    path.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(path))
    return path


@pytest.fixture
def stderr_files(monkeypatch):
    """Record the temporary files that StreamedProcess opens for stderr."""
    files = []
    temporary_file = tempfile.TemporaryFile

    def record(*args, **kwargs):
        files.append(temporary_file(*args, **kwargs))
        return files[-1]

    monkeypatch.setattr(tempfile, "TemporaryFile", record)
    return files


def run(command, read=-1):
    """Read ``read`` bytes of the command's stdout, all of it by default."""
    with StreamedProcess(command) as proc:
        output = proc.stdout.read(read)
    return proc, output


@pytest.mark.parametrize("exit_code", [0, 1])
def test_streams_stdout_and_keeps_stderr(stderr_flood, run_bounded, stderr_files, exit_code):
    tar = stderr_flood("tar", exit_code=exit_code)

    proc, output = run_bounded(lambda: run(["tar", "cf", "-", "/foo"]), tar)

    assert output == tar.stdout
    assert proc.returncode == exit_code
    assert proc.stderr == tar.stderr
    assert [f.closed for f in stderr_files] == [True]


def test_caller_stops_reading_early(stderr_flood, run_bounded):
    """The rest of stdout is drained so that the command can exit, as communicate() does."""
    tar = stderr_flood("tar")

    proc, output = run_bounded(lambda: run(["tar"], read=10), tar)

    assert output == tar.stdout[:10]
    assert proc.returncode == 0
    assert proc.stderr == tar.stderr


def test_stderr_file_leaves_nothing_on_disk(stderr_flood, run_bounded, empty_tempdir):
    tar = stderr_flood("tar", exit_code=2)

    def run_and_list_tempdir():
        with StreamedProcess(["tar"]) as proc:
            output = proc.stdout.read()
            in_block = list(empty_tempdir.iterdir())
        return proc, output, in_block

    proc, output, in_block = run_bounded(run_and_list_tempdir, tar)

    assert (output, proc.returncode, proc.stderr) == (tar.stdout, 2, tar.stderr)
    assert in_block == []
    assert list(empty_tempdir.iterdir()) == []


@mock.patch("twindb_backup.util.Popen")
def test_stderr_file_closed_when_block_raises(mock_popen, stderr_files):
    with pytest.raises(RuntimeError):
        with StreamedProcess(["tar"]):
            raise RuntimeError("the caller failed")

    assert [f.closed for f in stderr_files] == [True]
    mock_popen.return_value.communicate.assert_not_called()


def test_command_not_found(tmp_path, stderr_files):
    with pytest.raises(OSError):
        with StreamedProcess([str(tmp_path / "no-such-command")]):
            pass

    assert [f.closed for f in stderr_files] == [True]


@mock.patch("twindb_backup.util.Popen")
def test_popen_arguments(mock_popen, stderr_files):
    stdin = mock.Mock()
    mock_popen.return_value.returncode = 0

    with StreamedProcess(["gzip", "-c", "-"], stdin=stdin):
        pass

    mock_popen.assert_called_once_with(["gzip", "-c", "-"], stdin=stdin, stdout=PIPE, stderr=stderr_files[0])
