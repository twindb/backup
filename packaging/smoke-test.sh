#!/usr/bin/env bash
#
# Install the package from dist/ on a clean Ubuntu and test it. `make package-smoke-test` runs it in a container.

set -euo pipefail

cd "$(dirname "$0")/.."
# shellcheck source=packaging/common.sh
. packaging/common.sh
require_container

CONFIG=/etc/twindb/twindb-backup.cfg
CRON=/etc/cron.d/twindb-backup
PACKAGE="$(find_package dist)"
PACKAGE_VERSION="$(dpkg-deb --field "${PACKAGE}" Version)"
TOOL_VERSION="$(sed -n 's/^__version__ = "\(.*\)"$/\1/p' twindb_backup/__init__.py)"

echo "==> Checking the version of ${PACKAGE}"
[[ "$(basename "${PACKAGE}")" == "twindb-backup_${PACKAGE_VERSION}_amd64.deb" ]] || fail "the file name isn't the version"
if [[ "${PACKAGE_VERSION}" != "${TOOL_VERSION}-1" ]]; then
    # A build that isn't a release sorts after the release of its __version__ and before any later one.
    [[ "${PACKAGE_VERSION}" == "${TOOL_VERSION}+"*-1 ]] || fail "${PACKAGE_VERSION} isn't ${TOOL_VERSION}[+suffix]-1"
    IFS=. read -r major minor patch <<<"${TOOL_VERSION}"
    dpkg --compare-versions "${PACKAGE_VERSION}" gt "${TOOL_VERSION}-1" || fail "it isn't above ${TOOL_VERSION}-1"
    for later in "${major}.${minor}.$((patch + 1))-1" "$((major + 1)).0.0-1"; do
        dpkg --compare-versions "${PACKAGE_VERSION}" lt "${later}" || fail "it isn't below ${later}"
    done
fi

echo "==> Installing it with apt"
export DEBIAN_FRONTEND=noninteractive
apt-get -qq update
apt-get -qq install -y "./${PACKAGE}" </dev/null

echo "==> Checking the files"
check_tree
conffiles="$(dpkg-query --show --showformat='${Conffiles}' twindb-backup)"
[[ -z "${conffiles}" ]] || fail "the package has conffiles: ${conffiles}"
unsafe="$(find /opt/twindb-backup ! -type l \( ! -user root -o ! -group root -o -perm /022 \) | head)"
[[ -z "${unsafe}" ]] || fail "root runs these files, and others can change them: ${unsafe}"
cmp support/twindb-backup.cfg "${CONFIG}"
cmp support/twindb-backup.cron "${CRON}"
[[ "$(stat -c '%a %U:%G' "${CONFIG}")" == "600 root:root" ]] || fail "wrong mode or owner of ${CONFIG}"
[[ "$(stat -c '%a %U:%G' "${CRON}")" == "644 root:root" ]] || fail "wrong mode or owner of ${CRON}"

echo "==> Running the tool as cron does"
tool="$(run_as_cron sh -c 'command -v twindb-backup')" || fail "cron doesn't find the tool"
[[ "${tool}" == /usr/bin/twindb-backup ]] || fail "cron runs ${tool}"
check_version "${TOOL_VERSION}"
usage="$(run_as_cron twindb-backup --help)" || fail "twindb-backup --help exits with $?"
[[ "${usage}" == "Usage: "* ]] || fail "twindb-backup --help prints no usage: ${usage}"

echo "==> Checking the interpreter, its packages and every module"
/opt/twindb-backup/python/bin/python3 -I packaging/smoke_test.py

echo "==> Backing up and restoring files with the default settings"
# They upload over SSH to twindb@127.0.0.1. sshd, the user and the directory are the server's part of that, not the
# package's. docs/usage.rst has the commands for them.
apt-get -qq install -y openssh-server </dev/null >/dev/null
install -d -m 755 /run/sshd
useradd --create-home twindb
install -d -m 700 -o twindb -g twindb /srv/backups
install -d -m 700 /root/.ssh
ssh-keygen -q -t ed25519 -N '' -f /root/.ssh/id_ed25519
install -d -m 700 -o twindb -g twindb /home/twindb/.ssh
install -m 600 -o twindb -g twindb /root/.ssh/id_ed25519.pub /home/twindb/.ssh/authorized_keys
/usr/sbin/sshd
run_as_cron twindb-backup backup daily
copy="$(find /srv/backups -path '*/daily/files/_etc-*.tar.gz')"
[[ -f "${copy}" ]] || fail "no backup of /etc on the destination"
cmp "${copy}" "/var/backup/local/${copy#/srv/backups/}"
# The copies have what only root can read, such as /etc/shadow.
readable="$(find /var/backup -perm /077 | head)"
[[ -z "${readable}" ]] || fail "other users can read the local copies: ${readable}"
run_as_cron twindb-backup restore file "${copy}" --dst /tmp/restored >/dev/null
diff -r /etc/apt /tmp/restored/etc/apt

echo "==> Checking that running the tool left the package's files alone"
check_tree

echo "==> Checking that the build script refuses to run where /opt/twindb-backup exists"
if refusal="$(bash packaging/build.sh 2>&1)"; then
    fail "packaging/build.sh ran"
fi
[[ "${refusal}" == *"/opt/twindb-backup already exists"* ]] || fail "packaging/build.sh failed otherwise: ${refusal}"

echo "==> Checking that the build script refuses a bad version suffix"
for suffix in local +a-b "+a b" +; do
    if refusal="$(PACKAGE_VERSION_SUFFIX="${suffix}" bash packaging/build.sh 2>&1)"; then
        fail "packaging/build.sh took the suffix '${suffix}'"
    fi
    [[ "${refusal}" == *"PACKAGE_VERSION_SUFFIX must be"* ]] || fail "it failed otherwise on '${suffix}': ${refusal}"
done

echo "The smoke test passed for ${PACKAGE}"
