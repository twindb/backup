"""BinlogSource().get_stream() with a cat that writes more to stderr than a pipe holds."""

# Each test reads the stream to its end within a time bound: a cat blocked on
# a full stderr pipe never ends it.

import mock
import pytest

from twindb_backup.source.binlog_source import BinlogSource


def binlog_source():
    """Return a BinlogSource whose MySQL client says the binlogs are in /var/lib/mysql."""
    mysql_client = mock.MagicMock()
    cursor = mysql_client.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = {"log_bin_basename": "/var/lib/mysql/mysql-bin"}
    return BinlogSource("hourly", mysql_client, "mysql-bin.000001")


def read_stream(source):
    """Read the whole stream of ``source``."""
    with source.get_stream() as stream:
        return stream.read()


def test_binlog_ok_big_stderr(stderr_flood, run_bounded):
    """A cat that succeeds with a lot of stderr streams the binlog."""
    cat = stderr_flood("cat")
    src = binlog_source()

    with mock.patch("twindb_backup.source.binlog_source.LOG") as mock_log:
        assert run_bounded(lambda: read_stream(src), cat) == cat.stdout

    mock_log.error.assert_not_called()


def test_binlog_fails_big_stderr(stderr_flood, run_bounded):
    """A cat that fails with a lot of stderr is logged with its stderr and exits."""
    cat = stderr_flood("cat", exit_code=1)
    src = binlog_source()

    with mock.patch("twindb_backup.source.binlog_source.LOG") as mock_log:
        with pytest.raises(SystemExit) as exc_info:
            run_bounded(lambda: read_stream(src), cat)

    assert exc_info.value.code == 1
    mock_log.error.assert_called_once_with("Failed to read from %s: %s", "/var/lib/mysql/mysql-bin.000001", cat.stderr)
