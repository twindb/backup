"""Check the installed twindb-backup package from its own interpreter."""

# packaging/smoke-test.sh runs this on a clean Ubuntu, with the source tree mounted:
#
#     /opt/twindb-backup/python/bin/python3 -I packaging/smoke_test.py
#
# It checks that:
#
# * the interpreter is the version in .python-version;
# * twindb_backup comes from the package, not from the source tree;
# * the installed distributions are exactly the runtime ones in uv.lock;
# * every module of the source tree imports.
#
# The exit code is non-zero if anything fails.

import importlib
import re
import sys
import tomllib
from importlib.metadata import distributions
from pathlib import Path

import twindb_backup

SOURCE_DIR = Path(__file__).resolve().parent.parent
PROJECT = "twindb-backup"


def normalize(name):
    """Return the distribution's name as uv.lock spells it."""
    return re.sub(r"[-_.]+", "-", name).lower()


def runtime_versions(lock):
    """
    Collect what the project requires at run time, directly or not. Development groups aren't followed.

    :param lock: The parsed ``uv.lock``.
    :type lock: dict
    :return: Locked versions by distribution name.
    :rtype: dict
    """
    packages = {}
    for package in lock["package"]:
        packages.setdefault(package["name"], []).append(package)

    versions = {}
    queue = [PROJECT]
    while queue:
        name = queue.pop()
        if name in versions:
            continue
        versions[name] = {package.get("version") for package in packages[name]}
        for package in packages[name]:
            required = list(package.get("dependencies", []))
            for extra in package.get("optional-dependencies", {}).values():
                required.extend(extra)
            queue.extend(dependency["name"] for dependency in required)
    del versions[PROJECT]
    return versions


def check_distributions():
    """
    Compare the installed distributions with uv.lock.

    :return: Failures.
    :rtype: list
    """
    with open(SOURCE_DIR / "uv.lock", "rb") as lock_file:
        locked = runtime_versions(tomllib.load(lock_file))
    installed = {normalize(dist.name): dist.version for dist in distributions()}
    if installed.pop(PROJECT, None) != twindb_backup.__version__:
        return [f"{PROJECT} {twindb_backup.__version__} isn't installed"]

    failures = [f"{name} is installed, but isn't a runtime dependency" for name in installed.keys() - locked.keys()]
    failures += [f"{name} isn't installed" for name in locked.keys() - installed.keys()]
    for name in installed.keys() & locked.keys():
        if installed[name] not in locked[name]:
            failures.append(f"{name} is {installed[name]}, uv.lock has {locked[name]}")
    return failures


def check_imports():
    """
    Import every module of the source tree from the package.

    :return: Failures.
    :rtype: list
    """
    failures = []
    for path in sorted((SOURCE_DIR / "twindb_backup").rglob("*.py")):
        parts = path.relative_to(SOURCE_DIR).with_suffix("").parts
        name = ".".join(parts[:-1] if parts[-1] == "__init__" else parts)
        try:
            importlib.import_module(name)
        except Exception as err:  # pylint: disable=broad-exception-caught
            failures.append(f"import {name}: {err!r}")
    return failures


def check_interpreter():
    """
    Check the interpreter's version and that ``twindb_backup`` is in its tree.

    :return: Failures.
    :rtype: list
    """
    failures = []
    version = (SOURCE_DIR / ".python-version").read_text(encoding="utf-8").strip()
    running = ".".join(str(part) for part in sys.version_info[:3])
    if not f"{running}.".startswith(f"{version}."):
        failures.append(f"the interpreter is {running}, .python-version has {version}")
    if not Path(twindb_backup.__file__).is_relative_to(sys.prefix):
        failures.append(f"twindb_backup is {twindb_backup.__file__}, outside {sys.prefix}")
    return failures


def main():
    """Run every check and print the failures."""
    failures = check_interpreter() + check_distributions() + check_imports()
    for failure in failures:
        print(f"FAIL: {failure}")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
