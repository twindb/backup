"""Tests for the base Modifier."""

import mock
import pytest

from twindb_backup.modifiers.base import Modifier
from twindb_backup.modifiers.exceptions import ModifierException


def test_modifier(tmpdir):
    input_stream = tmpdir.join("in.txt")
    f_in = open(str(input_stream), "w+")
    m = Modifier(f_in)
    assert m.input == f_in


def test_modifier_get_stream(input_file):
    with open(str(input_file), "r") as f:
        m = Modifier(f)
        with m.get_stream() as m_f:
            assert m_f.read().decode("utf-8") == "foo bar"


# The tests below run a modifier command that writes more to stderr than a pipe
# holds. Each one reads the stream to its end within a time bound: a command
# blocked on a full stderr pipe never ends it.

INPUT_DATA = b"0123456789abcdef" * 16 * 1024


@pytest.fixture(name="big_input_file")
def fixture_big_input_file(tmp_path):
    """A 256 KiB input file."""
    path = tmp_path / "in.bin"
    path.write_bytes(INPUT_DATA)
    return path


def read_modified(input_path):
    """Read the whole output of Modifier.get_stream() over the file at ``input_path``."""
    with Modifier(open(input_path, "rb")).get_stream() as stream:
        return stream.read()


def read_reverted(input_path):
    """Read the whole output of Modifier.revert_stream() over the file at ``input_path``."""
    with Modifier(open(input_path, "rb")).revert_stream() as stream:
        return stream.read()


@pytest.mark.parametrize("exit_code", [0, 1])
def test_get_stream_big_stderr(stderr_flood, run_bounded, big_input_file, exit_code):
    """get_stream() doesn't check the exit code of the modifier command."""
    cat = stderr_flood("cat", exit_code=exit_code, copy_stdin=True)

    with mock.patch("twindb_backup.modifiers.base.LOG") as mock_log:
        assert run_bounded(lambda: read_modified(big_input_file), cat) == INPUT_DATA

    mock_log.error.assert_not_called()


def test_revert_ok_big_stderr(stderr_flood, run_bounded, big_input_file):
    """revert_stream() streams the output of a command that succeeds with a lot of stderr."""
    cat = stderr_flood("cat", copy_stdin=True)

    with mock.patch("twindb_backup.modifiers.base.LOG") as mock_log:
        assert run_bounded(lambda: read_reverted(big_input_file), cat) == INPUT_DATA

    mock_log.error.assert_not_called()


def test_revert_fails_big_stderr(stderr_flood, run_bounded, big_input_file):
    """revert_stream() logs a failing command's stderr and raises ModifierException."""
    cat = stderr_flood("cat", exit_code=1, copy_stdin=True)

    with mock.patch("twindb_backup.modifiers.base.LOG") as mock_log:
        with pytest.raises(ModifierException, match="cat - exited with non-zero code."):
            run_bounded(lambda: read_reverted(big_input_file), cat)

    assert mock_log.error.mock_calls == [
        mock.call("cat - exited with non-zero code."),
        mock.call(cat.stderr),
    ]
