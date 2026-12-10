"""run_command() with a command that writes more to stderr than a pipe holds."""

# Each test reads the command's output to its end within a time bound: a command
# blocked on a full stderr pipe never ends it.

import mock
import pytest

from twindb_backup.util import run_command


def read_output(command, ok_non_zero=False):
    """Read the whole output of ``command`` run by run_command()."""
    with run_command(command, ok_non_zero=ok_non_zero) as cout:
        return cout.read()


def test_run_cmd_ok_big_stderr(stderr_flood, run_bounded):
    """A command that succeeds with a lot of stderr streams its output."""
    cat = stderr_flood("cat")

    with mock.patch("twindb_backup.util.LOG") as mock_log:
        assert run_bounded(lambda: read_output(["cat", "/foo/bar"]), cat) == cat.stdout

    mock_log.error.assert_not_called()


def test_run_cmd_fails_big_stderr(stderr_flood, run_bounded):
    """A command that fails with a lot of stderr is logged with its stderr and exits."""
    cat = stderr_flood("cat", exit_code=1)

    with mock.patch("twindb_backup.util.LOG") as mock_log:
        with pytest.raises(SystemExit) as exc_info:
            run_bounded(lambda: read_output(["cat", "/foo/bar"]), cat)

    assert exc_info.value.code == 1
    assert mock_log.error.mock_calls == [
        mock.call("Command %s exited with error code %d", "cat /foo/bar", 1),
        mock.call(cat.stderr),
    ]


def test_run_cmd_ok_non_zero(stderr_flood, run_bounded):
    """With ok_non_zero, a failing command with a lot of stderr isn't an error."""
    cat = stderr_flood("cat", exit_code=1)

    with mock.patch("twindb_backup.util.LOG") as mock_log:
        output = run_bounded(lambda: read_output(["cat", "/foo/bar"], ok_non_zero=True), cat)

    assert output == cat.stdout
    mock_log.error.assert_not_called()
