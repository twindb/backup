"""Exercise both retention policies through the file and MySQL pruning paths."""

from unittest.mock import Mock, call

import pytest

from twindb_backup import get_files_to_delete
from twindb_backup.configuration import TwinDBBackupConfig
from twindb_backup.configuration.exceptions import ConfigurationError
from twindb_backup.source.file_source import FileSource
from twindb_backup.source.mysql_source import MySQLConnectInfo, MySQLSource


@pytest.mark.parametrize("media", ["files", "mysql"])
@pytest.mark.parametrize(
    "interval, remote_deletes, local_deletes",
    [("monthly", [], ["1"]), ("daily", ["1"], []), ("weekly", ["1", "2"], ["1", "2"])],
)
def test_independent_policies(tmp_path, media, interval, remote_deletes, local_deletes):
    """Apply independent remote and local counts to both backup types."""
    cfg = tmp_path / "backup.cfg"
    cfg.write_text(
        f"[destination]\nkeep_local_path={tmp_path}\n"
        "[retention]\nmonthly_copies=all\ndaily_copies=1\nweekly_copies=0\n"
        "[retention_local]\nmonthly_copies=1\ndaily_copies=ALL\nweekly_copies=0\n"
    )
    config = TwinDBBackupConfig(cfg)
    dst = Mock(remote_path="s3://test-bucket")
    dst.list_files.return_value = ["1", "2"]
    status = Mock()
    if media == "files":
        src = FileSource("data", interval)
        prefix = "data"
        args = ()
    else:
        src = MySQLSource(MySQLConnectInfo(str(tmp_path / "my.cnf")), interval, "full", dst=dst)
        prefix = "mysql"
        args = (status,)

    directory = tmp_path / src.get_prefix() / media
    directory.mkdir(parents=True)
    copies = {i: directory / f"{prefix}-{i}.gz.gpg" for i in ("1", "2")}
    for path in copies.values():
        path.touch()

    src.apply_retention_policy(dst, config, interval, *args)
    if media == "mysql":
        assert status.remove.call_args_list == [call(i) for i in remote_deletes]

    assert dst.delete.call_args_list == [call(i) for i in remote_deletes]
    assert [i for i, path in copies.items() if not path.exists()] == local_deletes


@pytest.mark.parametrize("section", ["retention", "retention_local"])
@pytest.mark.parametrize("invalid", ["-1", "1.5", "", "forever"])
def test_invalid_policy(tmp_path, section, invalid):
    """Validate both policies before pruning even a different interval."""
    cfg = tmp_path / "backup.cfg"
    cfg.write_text(
        f"[destination]\nkeep_local_path={tmp_path}\n[retention]\ndaily_copies=0\n"
        + ("[retention_local]\n" if section == "retention_local" else "")
        + f"monthly_copies={invalid}\n"
    )
    dst = Mock(remote_path="s3://test-bucket")
    dst.list_files.return_value = ["copy"]
    with pytest.raises(ConfigurationError, match=f"{section}.*monthly_copies"):
        FileSource("data", "daily").apply_retention_policy(dst, TwinDBBackupConfig(cfg), "daily")
    dst.delete.assert_not_called()


@pytest.mark.parametrize("invalid", [-1, None, False, "unlimited"])
def test_invalid_count(invalid):
    """Reject invalid counts passed directly to the deletion helper."""
    with pytest.raises(ValueError):
        get_files_to_delete(["first", "last"], invalid)
