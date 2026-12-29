"""Check that a version bump updates the install commands in the docs."""

import configparser
import re
from pathlib import Path

import pytest

from twindb_backup import __version__

SOURCE_DIR = Path(__file__).resolve().parents[2]
# Where an install command has a version.
VERSION = re.compile(
    r"/releases/download/([^/]+)/|twindb-backup_([^-]+)-1_amd64\.deb"
    r"|github\.com/twindb/backup@([^\"]+)|githubusercontent\.com/twindb/backup/([^/]+)/"
)


@pytest.mark.parametrize("document, versions", [("README.rst", 3), ("docs/installation.rst", 6)])
def test_bump_updates_the_docs(document, versions):
    """The rules in setup.cfg replace the version in every install command."""
    # bumpversion itself doesn't start on Python 3.15, so this applies its rules.
    config = configparser.RawConfigParser()
    config.read(SOURCE_DIR / "setup.cfg", encoding="utf-8")
    text = (SOURCE_DIR / document).read_text(encoding="utf-8")

    for name, rule in config.items():
        if name.startswith("bumpversion:file") and name.endswith(f":{document}"):
            search = rule["search"].format(current_version=__version__)
            assert search in text, name
            text = text.replace(search, rule["replace"].format(new_version="98.7.6"))

    assert config["bumpversion"]["current_version"] == __version__
    assert ["".join(groups) for groups in VERSION.findall(text)] == ["98.7.6"] * versions
