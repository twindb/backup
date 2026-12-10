"""Fixtures for the unit tests."""

import os
import signal
import sys
import threading

import pytest

from twindb_backup import LOG, setup_logging

setup_logging(LOG, debug=True)

# A pipe holds 64 KiB on Linux. A stand-in writes well over that to stderr.
STDERR_FLOOD_KIB = 256

# What a stand-in writes to stdout, unless it copies its stdin there.
STAND_IN_STDOUT = bytes(range(256)) * 1024

# How long a test waits for a stream to end. A child blocked on a full
# stderr pipe never ends it: the test then kills the child and fails.
STREAM_TIMEOUT = 5

_STAND_IN_SCRIPT = """#!{python}
import os
import sys

with open({pidfile!r}, "w") as pidfile:
    pidfile.write(str(os.getpid()))
if {copy_stdin!r}:
    data = sys.stdin.buffer.read()
else:
    data = bytes(range(256)) * 1024
sys.stderr.buffer.write({line!r} * {count!r})
sys.stderr.buffer.flush()
sys.stdout.buffer.write(data)
sys.stdout.buffer.flush()
sys.exit({exit_code!r})
"""


class StandIn:  # pylint: disable=too-few-public-methods
    """A stand-in for a command such as ``tar`` or ``cat``.

    It writes ``STDERR_FLOOD_KIB`` KiB to stderr first, then its output to
    stdout, and exits with ``exit_code``.

    :param bin_dir: Directory for the script; the fixture puts it first on ``PATH``.
    :param name: Command name, such as ``tar``.
    :param exit_code: Exit code of the stand-in.
    :param copy_stdin: Copy stdin to stdout, as ``cat -`` does, instead of
        writing ``STAND_IN_STDOUT``.
    """

    def __init__(self, bin_dir, name, exit_code=0, copy_stdin=False):
        """Write the stand-in's script to ``bin_dir``."""
        line = f"{name}: stand-in warning, like the one tar prints for a file it can't read\n".encode()
        count = STDERR_FLOOD_KIB * 1024 // len(line) + 1
        self.stderr = line * count
        self.stdout = None if copy_stdin else STAND_IN_STDOUT
        self._pidfile = bin_dir / f"{name}.pid"
        script = bin_dir / name
        script.write_text(
            _STAND_IN_SCRIPT.format(
                python=sys.executable,
                pidfile=str(self._pidfile),
                copy_stdin=copy_stdin,
                line=line,
                count=count,
                exit_code=exit_code,
            )
        )
        script.chmod(0o755)

    def kill(self):
        """Kill the stand-in if it is still running, so that a blocked stream ends."""
        try:
            pid = int(self._pidfile.read_text())
            os.kill(pid, signal.SIGKILL)
        except (FileNotFoundError, ValueError, ProcessLookupError):
            pass


@pytest.fixture
def stderr_flood(tmp_path, monkeypatch):
    """
    Factory of stand-in commands that write more to stderr than a pipe holds.
    Their directory is first on ``PATH`` for the test.
    Takes the arguments of :class:`StandIn`, except ``bin_dir``.
    """
    bin_dir = tmp_path / "stand-in-bin"
    bin_dir.mkdir()
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ['PATH']}")

    def make(name, exit_code=0, copy_stdin=False):
        return StandIn(bin_dir, name, exit_code=exit_code, copy_stdin=copy_stdin)

    return make


@pytest.fixture
def run_bounded():
    """
    Return a function that calls ``func()`` in a daemon thread and waits for it
    at most ``STREAM_TIMEOUT`` seconds. It returns what ``func()`` returns, or
    raises what it raises, ``SystemExit`` included. If ``func()`` doesn't end in
    time, it kills ``stand_in``, which ends the stream, and fails the test.
    """

    def run(func, stand_in):
        outcome = {}

        def target():
            try:
                outcome["result"] = func()
            except BaseException as err:
                outcome["error"] = err

        thread = threading.Thread(target=target, daemon=True)
        thread.start()
        thread.join(STREAM_TIMEOUT)
        if thread.is_alive():
            stand_in.kill()
            thread.join(STREAM_TIMEOUT)
            pytest.fail(
                f"The stream didn't end within {STREAM_TIMEOUT} seconds:"
                " the child blocked writing to a full stderr pipe."
            )
        if "error" in outcome:
            raise outcome["error"]
        return outcome["result"]

    return run


@pytest.fixture
def cache_dir(tmpdir):
    cache_path = tmpdir.mkdir("cache")
    return cache_path


@pytest.fixture
def config_content():
    return """
[source]
backup_dirs=/ /root/ /etc "/dir with space/" '/dir foo'
backup_mysql=yes

[destination]
backup_destination={destination}
keep_local_path=/var/backup/local

[s3]
AWS_ACCESS_KEY_ID="XXXXX"
AWS_SECRET_ACCESS_KEY="YYYYY"
AWS_DEFAULT_REGION="us-east-1"
BUCKET="twindb-backups"

[az]
connection_string="DefaultEndpointsProtocol=https;AccountName=ACCOUNT_NAME;AccountKey=ACCOUNT_KEY;EndpointSuffix=core.windows.net"
container_name="twindb-backups"
remote_path="/backups/mysql"

[gcs]
GC_CREDENTIALS_FILE="XXXXX"
GC_ENCRYPTION_KEY=
BUCKET="twindb-backups"

[mysql]
mysql_defaults_file=/etc/twindb/my.cnf
expire_log_days = 8

[ssh]
ssh_user="root"
ssh_key=/root/.ssh/id_rsa
port={port}
backup_host='127.0.0.1'
backup_dir=/tmp/backup

[retention]
hourly_copies=24
daily_copies=7
weekly_copies=4
monthly_copies=12
yearly_copies=3
"""
