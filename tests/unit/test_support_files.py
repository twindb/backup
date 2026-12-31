"""Check the config and the cron file in support/. The package creates them on a new install."""

import re
from pathlib import Path

from twindb_backup import INTERVALS
from twindb_backup.configuration import TwinDBBackupConfig
from twindb_backup.destination.ssh import Ssh

SUPPORT_DIR = Path(__file__).resolve().parents[2] / "support"


def test_example_config_parses():
    """Every section of the example config is read, with the defaults that docs/usage.rst describes."""
    config = TwinDBBackupConfig(config_file=str(SUPPORT_DIR / "twindb-backup.cfg"))

    assert config.backup_dirs == ["/etc", "/root", "/home"]
    assert config.backup_mysql is False
    assert config.tar_options is None
    assert isinstance(config.destination(), Ssh)
    assert config.keep_local_path == "/var/backup/local"
    assert config.compression.program == "gzip"
    assert config.gpg is None
    assert config.exporter is None
    for section in ("ssh", "s3", "gcs", "az"):
        assert getattr(config, section) is not None, section
    # The tool copies the binary logs if there is a [mysql] section, and fails without a server.
    assert config.mysql is None
    assert config.gcs.gc_credentials_file
    for interval in INTERVALS:
        assert getattr(config.run_intervals, interval) is True
        assert isinstance(getattr(config.retention, interval), int)
        assert isinstance(getattr(config.retention_local, interval), int)


def test_cron_file_runs_the_tool():
    """The tool is found in /usr/bin and each interval runs once."""
    lines = (SUPPORT_DIR / "twindb-backup.cron").read_text(encoding="utf-8").splitlines()
    settings = [line for line in lines if line and not line.startswith("#")]

    name, path = settings.pop(0).split("=")
    assert name == "PATH"
    assert "/usr/bin" in path.split(":")
    assert not any(directory.startswith("/opt/twindb-backup") for directory in path.split(":"))

    jobs = [re.fullmatch(r"@(\w+)\s+root twindb-backup backup (\w+)", line).groups() for line in settings]
    assert jobs == [(interval, interval) for interval in INTERVALS]
