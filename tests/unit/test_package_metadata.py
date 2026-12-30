"""Check the entry point, version and requirements of the installed distribution."""

from importlib.metadata import distribution

from packaging.requirements import Requirement

import twindb_backup

DEVELOPMENT_ONLY = {"black", "flask", "isort", "mock", "moto", "pylint", "pytest", "sphinx", "yamllint"}


def test_console_script():
    """The twindb-backup command runs twindb_backup.cli:main."""
    scripts = distribution("twindb-backup").entry_points.select(group="console_scripts")
    assert {(script.name, script.value) for script in scripts} == {("twindb-backup", "twindb_backup.cli:main")}


def test_version_matches_module():
    """The distribution version is twindb_backup.__version__."""
    assert distribution("twindb-backup").version == twindb_backup.__version__


def test_no_dev_tools_at_runtime():
    """Development and documentation tools stay out of the runtime requirements."""
    names = {Requirement(requirement).name.lower() for requirement in distribution("twindb-backup").requires}
    assert names
    assert not names & DEVELOPMENT_ONLY
