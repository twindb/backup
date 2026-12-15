"""Commands started with SshClient.get_remote_handlers get all their input before the block ends."""

import configparser
import io
import os

import pytest

from twindb_backup.destination.ssh import Ssh
from twindb_backup.ssh.client import SshClient
from twindb_backup.ssh.exceptions import SshClientException


class _Stream:
    """A file-like backup stream, as Ssh.save takes it."""

    def __init__(self, data):
        self._data = io.BytesIO(data)

    def __enter__(self):
        return self._data

    def __exit__(self, *args):
        return False


@pytest.mark.timeout(60)
def test_write_config_complete(ssh_server, tmp_path):
    """write_config returns after the whole config is in the remote file."""
    cfg = configparser.ConfigParser()
    cfg["mysqld"] = {"datadir": "/var/lib/mysql", "server_id": "7"}
    expected = io.StringIO()
    cfg.write(expected)
    path = tmp_path / "my.cnf"

    SshClient(**ssh_server).write_config(str(path), cfg)

    assert path.read_text(encoding="utf-8") == expected.getvalue()


@pytest.mark.timeout(60)
def test_save_complete(ssh_server, tmp_path):
    """Ssh.save returns after the whole backup stream is in the remote file."""
    data = os.urandom(4 * 1024 * 1024)
    dst = Ssh(
        str(tmp_path),
        ssh_host=ssh_server["host"],
        ssh_port=ssh_server["port"],
        ssh_user=ssh_server["user"],
        ssh_key=ssh_server["key"],
    )

    dst.save(_Stream(data), "daily/files/backup.tar.gz")

    assert (tmp_path / "daily" / "files" / "backup.tar.gz").read_bytes() == data


@pytest.mark.timeout(60)
def test_remote_failure_raises(ssh_server, tmp_path):
    """A non-zero exit of the remote command raises SshClientException."""
    with pytest.raises(SshClientException, match="exited with code 1"):
        with SshClient(**ssh_server).get_remote_handlers(f"cat - > {tmp_path}/missing/file") as (cin, _, _):
            cin.write(b"data")


@pytest.mark.timeout(60)
def test_read_until_eof(ssh_server, tmp_path):
    """Reading the command's stdout to the end still works."""
    path = tmp_path / "my.cnf"
    path.write_text("[mysqld]\nserver_id = 7\n", encoding="utf-8")

    with SshClient(**ssh_server).get_remote_handlers(f"cat {path}") as (_, cout, _):
        assert cout.read() == b"[mysqld]\nserver_id = 7\n"


@pytest.mark.timeout(60)
def test_body_error_propagates(ssh_server, tmp_path):
    """An error inside the with block propagates as it is, without waiting for the command."""
    with pytest.raises(ValueError, match="stream failed"):
        with SshClient(**ssh_server).get_remote_handlers(f"cat - > {tmp_path}/file") as (cin, _, _):
            cin.write(b"partial")
            raise ValueError("stream failed")
