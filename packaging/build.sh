#!/usr/bin/env bash
#
# Build the self-contained twindb-backup .deb. `make package` runs it in a container of packaging/Dockerfile.
#
# It puts a python-build-standalone CPython, the runtime dependencies from uv.lock and TwinDB Backup in
# /opt/twindb-backup, their final path, and packages that directory with nfpm. So never run it on a real machine.
#
# Environment:
#   PACKAGE_VERSION_SUFFIX
#       Marks a build that isn't a release: +ci.12.1 builds 3.3.0+ci.12.1-1, which sorts above 3.3.0-1 and
#       below 3.3.1-1. A + followed by letters, digits and dots. Empty by default, for a release's version.
#       twindb_backup.__version__ doesn't change.

set -euo pipefail

INSTALL_DIR=/opt/twindb-backup
OUTPUT_DIR=/dist
PACKAGE_VERSION_SUFFIX="${PACKAGE_VERSION_SUFFIX:-}"

cd "$(dirname "$0")/.."
# shellcheck source=packaging/common.sh
. packaging/common.sh
require_container

if [[ -n "${PACKAGE_VERSION_SUFFIX}" && ! "${PACKAGE_VERSION_SUFFIX}" =~ ^\+[A-Za-z0-9.]+$ ]]; then
    fail "PACKAGE_VERSION_SUFFIX must be a + followed by letters, digits and dots, not '${PACKAGE_VERSION_SUFFIX}'"
fi
if [[ -e "${INSTALL_DIR}" ]]; then
    fail "${INSTALL_DIR} already exists: build in a clean container"
fi

# Build from a copy: the source tree is read-only, and a stale build/ in it would end up in the wheel.
WORK_DIR="$(mktemp -d)"
trap 'rm -rf "${WORK_DIR}"' EXIT
mkdir "${WORK_DIR}/src"
cp -R .python-version AUTHORS.rst HISTORY.rst LICENSE README.rst packaging pyproject.toml setup.cfg support \
    twindb_backup uv.lock "${WORK_DIR}/src"
cd "${WORK_DIR}/src"

echo "==> Installing CPython $(cat .python-version) from python-build-standalone"
UV_PYTHON_INSTALL_DIR="${WORK_DIR}/python" uv python install --no-bin "$(cat .python-version)"
mkdir "${INSTALL_DIR}"
# uv also makes a cpython-3.15 symlink to the directory.
mv "$(find "${WORK_DIR}/python" -mindepth 1 -maxdepth 1 -type d -name 'cpython-*')" "${INSTALL_DIR}/python"
PYTHON="${INSTALL_DIR}/python/bin/python3"
"${PYTHON}" -VV
# uv marks its interpreters as externally managed. This one is the package's own.
find "${INSTALL_DIR}/python/lib" -name EXTERNALLY-MANAGED -delete
# The package has only what uv.lock has, and pip isn't in it.
uv pip uninstall --python "${PYTHON}" pip

echo "==> Installing the runtime dependencies from uv.lock"
uv export --quiet --locked --no-default-groups --no-emit-project --python "${PYTHON}" \
    --output-file "${WORK_DIR}/requirements.txt"
uv pip install --python "${PYTHON}" --require-hashes --no-deps --only-binary :all: -r "${WORK_DIR}/requirements.txt"

echo "==> Installing TwinDB Backup"
uv build --python "${PYTHON}" --wheel --out-dir "${WORK_DIR}/wheel" .
uv pip install --python "${PYTHON}" --no-deps "${WORK_DIR}"/wheel/*.whl
uv pip check --python "${PYTHON}"
# Bytecode that the package doesn't have would be written at run time, and stay behind after a removal.
# It is never checked against the sources, so their timestamps don't matter.
"${PYTHON}" -m compileall -q -j 0 --invalidation-mode unchecked-hash "${INSTALL_DIR}/python/lib"
# postinst creates the config and the cron file from these.
install -D -m 644 -t "${INSTALL_DIR}/support" support/twindb-backup.cfg support/twindb-backup.cron

echo "==> Building the package"
VERSION="$("${PYTHON}" -I -c 'import twindb_backup; print(twindb_backup.__version__)')${PACKAGE_VERSION_SUFFIX}"
export VERSION
mkdir "${WORK_DIR}/dist"
nfpm package --config packaging/nfpm.yaml --packager deb --target "${WORK_DIR}/dist/"
# dist/ holds one package, the last one built, and it belongs to whoever owns dist/.
rm -f "${OUTPUT_DIR}"/twindb-backup_*.deb
cp "${WORK_DIR}"/dist/*.deb "${OUTPUT_DIR}/"
chown --reference="${OUTPUT_DIR}" "${OUTPUT_DIR}"/twindb-backup_*.deb
ls -l "${OUTPUT_DIR}"/twindb-backup_*.deb
