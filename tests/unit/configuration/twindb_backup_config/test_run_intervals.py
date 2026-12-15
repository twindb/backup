from twindb_backup.configuration import TwinDBBackupConfig
from twindb_backup.configuration.run_intervals import RunIntervals


def test_run_intervals(config_file):
    tbc = TwinDBBackupConfig(config_file=str(config_file))
    assert tbc.run_intervals == RunIntervals()


def test_partial_intervals(tmp_path):
    """Unspecified intervals default to enabled without losing explicit switches."""
    cfg = tmp_path / "backup.cfg"
    cfg.write_text("[intervals]\nrun_daily=no\nrun_weekly=no\n")
    assert TwinDBBackupConfig(cfg).run_intervals == RunIntervals(daily=False, weekly=False)
