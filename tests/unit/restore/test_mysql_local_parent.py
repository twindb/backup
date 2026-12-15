"""Restore an encrypted incremental across the change in local archive names."""

import gzip
import os
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock

import pytest

from twindb_backup.backup import _backup_stream
from twindb_backup.configuration.compression import CompressionConfig
from twindb_backup.copy.mysql_copy import MySQLCopy
from twindb_backup.destination.local import Local
from twindb_backup.restore import restore_from_mysql
from twindb_backup.source.mysql_source import MySQLConnectInfo, MySQLSource
from twindb_backup.status.mysql_status import MySQLStatus


@pytest.fixture(name="mysql_chain")
def fixture_mysql_chain(tmp_path, monkeypatch, gpg_config):
    """Back up a synthetic full and incremental and mirror their status locally."""
    monkeypatch.setattr("socket.gethostname", lambda: "test-host")
    local = tmp_path / "local"
    remote = tmp_path / "remote"
    dst = Local(str(remote))
    config = SimpleNamespace(
        keep_local_path=str(local),
        destination=Mock(return_value=dst),
        gpg=gpg_config,
        compression=CompressionConfig(),
        mysql=SimpleNamespace(xtrabackup_binary=None),
        exporter=None,
    )
    status = MySQLStatus()

    def backup(run_type, kind, payload, parent=None):
        source = MySQLSource(MySQLConnectInfo("unused"), run_type, kind)
        path = tmp_path / kind
        path.write_bytes(payload)
        source.get_stream = lambda: path.open("rb")
        (remote / source.get_prefix() / "mysql").mkdir(parents=True)
        callbacks = []
        _backup_stream(config, source, dst, callbacks=callbacks)
        copy = MySQLCopy(
            source.host, run_type, source.basename, type=kind, parent=parent, backup_started=1, backup_finished=2
        )
        status.add(copy)
        status.save(dst)
        modifier, kwargs = callbacks.pop()
        modifier.callback(**kwargs)
        return copy

    full_data, inc_data = os.urandom(256 * 1024), os.urandom(256 * 1024)
    full = backup("daily", "full", full_data)
    incremental = backup("hourly", "incremental", inc_data, full.key)
    dst.get_stream = Mock(wraps=dst.get_stream)
    return SimpleNamespace(
        config=config, dst=dst, full=full, incremental=incremental, full_data=full_data, inc_data=inc_data
    )


@pytest.fixture(name="extracted")
def fixture_extracted(monkeypatch):
    """Capture decrypted payloads in place of xbstream and stub database preparation."""
    extracted = []

    def extract(stream, *_args):
        extracted.append(stream.read())
        return True

    monkeypatch.setattr("twindb_backup.restore._extract_xbstream", extract)
    prepare = MagicMock()
    prepare.return_value.__enter__.return_value.returncode = 0
    monkeypatch.setattr("twindb_backup.restore.Popen", prepare)
    return extracted


@pytest.mark.timeout(15, method="thread")
@pytest.mark.parametrize("parent_location", ["remote", "local", "cache"])
def test_local_incremental_parent(tmp_path, mysql_chain, extracted, parent_location):
    """Only download an uncached full parent missing under its exact encrypted key."""
    config = mysql_chain.config
    full = mysql_chain.full
    local = tmp_path / "local"
    legacy = (local / full.key).with_suffix("")
    legacy_data = gzip.compress(mysql_chain.full_data)
    legacy.write_bytes(legacy_data)
    if parent_location != "local":
        (local / full.key).unlink()

    cache = None
    if parent_location == "cache":
        cache = MagicMock()
        cache.__contains__.side_effect = lambda key: key == full.name

    output = str(tmp_path / "output")
    restore_from_mysql(config, mysql_chain.incremental, output, tmp_dir=str(tmp_path), cache=cache)

    if parent_location == "remote":
        config.destination.assert_called_once_with(backup_source=full.host)
        mysql_chain.dst.get_stream.assert_called_once_with(full)
    else:
        config.destination.assert_not_called()
    if cache:
        cache.restore_in.assert_called_once_with(full.name, output)
        assert extracted == [mysql_chain.inc_data]
    else:
        assert extracted == [mysql_chain.full_data, mysql_chain.inc_data]
    assert legacy.read_bytes() == legacy_data
