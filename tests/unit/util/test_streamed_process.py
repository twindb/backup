"""Tests for StreamedProcess: stdout in a pipe for the caller, stderr in a file."""

import tempfile
from subprocess import PIPE  # nosec B404 - only the PIPE constant, for an assertion

import mock
import pytest

from twindb_backup.util import StreamedProcess


@pytest.fixture(name="empty_tempdir")
def fixture_empty_tempdir(tmp_path, monkeypatch):
    """Make the tempfile module create its files in a new, empty directory."""
    path = tmp_path / "tempdir"
    path.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(path))
    return path


@pytest.fixture(name="stderr_files")
def fixture_stderr_files(monkeypatch):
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
def test_stdout_and_stderr(stderr_flood, run_bounded, stderr_files, exit_code):
    """Stdout streams to the caller; stderr and the exit code are set after the block."""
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


@pytest.mark.parametrize("read_first", [True, False])
def test_caller_closes_stdout(stderr_flood, run_bounded, read_first):
    """A caller that closes stdout in the block gets no error; the command is waited for."""
    tar = stderr_flood("tar")

    def read_and_close():
        with StreamedProcess(["tar"]) as proc:
            if read_first:
                proc.stdout.read()
            proc.stdout.close()
        return proc

    proc = run_bounded(read_and_close, tar)

    assert proc.stderr.startswith(tar.stderr)
    if read_first:
        assert proc.returncode == 0
    else:
        # The command was still writing stdout when the caller closed it.
        assert proc.returncode != 0


def test_no_stderr_file_on_disk(stderr_flood, run_bounded, empty_tempdir):
    """The stderr file has no name in the temp directory, during the run or after it."""
    tar = stderr_flood("tar", exit_code=2)

    def run_and_list_tempdir():
        with StreamedProcess(["tar"]) as proc:
            output = proc.stdout.read()
            in_block = list(empty_tempdir.iterdir())
        return proc, output, in_block

    proc, output, in_block = run_bounded(run_and_list_tempdir, tar)

    assert (output, proc.returncode, proc.stderr) == (tar.stdout, 2, tar.stderr)
    assert not in_block
    assert not list(empty_tempdir.iterdir())


@mock.patch("twindb_backup.util.Popen")
def test_closes_file_on_error(mock_popen, stderr_files):
    """An exceptional exit stops and reaps the child without collecting its output."""
    with pytest.raises(RuntimeError):
        with StreamedProcess(["tar"]):
            raise RuntimeError("the caller failed")

    assert [f.closed for f in stderr_files] == [True]
    mock_popen.return_value.stdout.close.assert_called_once_with()
    mock_popen.return_value.kill.assert_called_once_with()
    mock_popen.return_value.wait.assert_called_once_with()
    mock_popen.return_value.communicate.assert_not_called()


def fail_after(script, wait_for=None):
    """Run a shell script whose caller fails, once the script has written ``wait_for``."""
    proc = StreamedProcess(["sh", "-c", script])
    with pytest.raises(RuntimeError):
        with proc:
            assert wait_for is None or proc.stdout.read(len(wait_for)) == wait_for
            raise RuntimeError("the caller failed")
    return proc


@pytest.mark.timeout(30, method="thread")
@pytest.mark.parametrize("rest", ["", "echo unread; "])
def test_both_fail(rest):
    """A caller that failed can find out that the command had failed before it, whatever is left in the pipe."""
    # The delay makes the caller fail between the end of the output and the end of the command.
    proc = fail_after(f"echo part; {rest}exec >&-; sleep 0.2; echo reason >&2; exit 3", b"part\n")
    assert (proc.returncode, proc.stderr) == (3, b"reason\n")


@pytest.mark.timeout(30, method="thread")
@pytest.mark.parametrize("trap", ["", "trap '' PIPE; "])
@pytest.mark.parametrize("script", ["cat /dev/zero", "echo; exec sleep 60", "echo; exec >&-; exec sleep 60"])
def test_stopped_command_has_no_result(script, trap):
    """A command that the caller's failure stopped didn't fail itself, even if it isn't writing any more."""
    proc = fail_after(trap + script, None if "zero" in script else b"\n")
    assert (proc.returncode, proc.stderr) == (None, None)


def test_command_not_found(tmp_path, stderr_files):
    """A command that can't start raises OSError, and the stderr file is closed."""
    with pytest.raises(OSError):
        with StreamedProcess([str(tmp_path / "no-such-command")]):
            pass

    assert [f.closed for f in stderr_files] == [True]


@mock.patch("twindb_backup.util.Popen")
def test_popen_arguments(mock_popen, stderr_files):
    """Stdout is a pipe and stderr is the temporary file."""
    stdin = mock.Mock()
    mock_popen.return_value.returncode = 0

    with StreamedProcess(["gzip", "-c", "-"], stdin=stdin):
        pass

    mock_popen.assert_called_once_with(["gzip", "-c", "-"], stdin=stdin, stdout=PIPE, stderr=stderr_files[0])
