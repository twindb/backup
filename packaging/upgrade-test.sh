#!/usr/bin/env bash
#
# Upgrade 3.3.0's Omnibus package to the package from dist/, then remove and purge it, and check that the config
# and the cron file survive every step. `make package-upgrade-test` runs it in a container.

set -euo pipefail

cd "$(dirname "$0")/.."
# shellcheck source=packaging/common.sh
. packaging/common.sh
require_container

CONFIG=/etc/twindb/twindb-backup.cfg
CRON=/etc/cron.d/twindb-backup
OLD_URL=https://twindb-release.s3.amazonaws.com/twindb-backup/3.3.0/jammy/twindb-backup_3.3.0-1_amd64.deb
OLD_SHA256=c97077f49db791e3bdb82e5e3ababd07a099afe85a5ffc99587b299f7ba7e66c
OLD_PACKAGE=/tmp/twindb-backup_3.3.0-1_amd64.deb
PACKAGE="$(find_package dist)"
PACKAGE_VERSION="$(dpkg-deb --field "${PACKAGE}" Version)"
TOOL_VERSION="$(sed -n 's/^__version__ = "\(.*\)"$/\1/p' twindb_backup/__init__.py)"

dpkg --compare-versions "${PACKAGE_VERSION}" gt 3.3.0-1 \
    || fail "${PACKAGE_VERSION} isn't an upgrade of 3.3.0-1: build it with a PACKAGE_VERSION_SUFFIX, such as +local"

# Print everything about the config and the cron file that a package could change.
state() {
    stat -c '%n %F %a %U:%G %s %y' "${CONFIG}" "${CRON}"
    sha256sum "${CONFIG}" "${CRON}"
}

check_state() {
    [[ "$(state)" == "${STATE}" ]] || fail "$1 changed the config or the cron file. Before:
${STATE}
After:
$(state)"
}

install_old() {
    apt-get -qq install -y --no-install-recommends "${OLD_PACKAGE}" </dev/null >/dev/null
    # 3.3.0 writes bytecode next to its modules when it runs. dpkg doesn't know those files.
    [[ "$(twindb-backup --version)" == 3.3.0 ]] || fail "3.3.0 doesn't run"
    [[ -n "$(find /opt/twindb-backup -name '*.pyc' -print -quit)" ]] || fail "3.3.0 left no bytecode to clean up"
    find /opt/twindb-backup -mindepth 1 | sort >/tmp/old-tree
}

install_new() {
    apt-get -qq install -y "$@" "./${PACKAGE}" </dev/null
}

check_new() {
    [[ "$(dpkg-query --show --showformat='${db:Status-Abbrev}${Version}' twindb-backup)" == "ii ${PACKAGE_VERSION}" ]] \
        || fail "${PACKAGE_VERSION} isn't installed"
    [[ "$(run_as_cron twindb-backup --version)" == "${TOOL_VERSION}" ]] || fail "the tool doesn't run"
    left="$(find /opt/twindb-backup -mindepth 1 | sort | comm -12 /tmp/old-tree - | head)"
    [[ -z "${left}" ]] || fail "3.3.0 left files: ${left}"
    check_tree
}

check_removed() {
    [[ ! -e /opt/twindb-backup ]] || fail "$1 left /opt/twindb-backup: $(find /opt/twindb-backup | head)"
    [[ ! -e /usr/bin/twindb-backup && ! -L /usr/bin/twindb-backup ]] || fail "$1 left /usr/bin/twindb-backup"
}

export DEBIAN_FRONTEND=noninteractive
apt-get -qq update
apt-get -qq install -y --no-install-recommends ca-certificates curl </dev/null >/dev/null
curl --fail --silent --show-error --retry 3 --output "${OLD_PACKAGE}" "${OLD_URL}"
echo "${OLD_SHA256}  ${OLD_PACKAGE}" | sha256sum --check --quiet

echo "==> Installing 3.3.0 and changing its config and cron file"
install_old
printf '[source]\nbackup_dirs=/srv/example\n' >"${CONFIG}"
printf '# Changed\n@daily root twindb-backup backup daily\n' >"${CRON}"
chmod 640 "${CONFIG}"
STATE="$(state)"

echo "==> Upgrading to ${PACKAGE_VERSION}"
install_new
check_state "The upgrade"
check_new

echo "==> Installing ${PACKAGE_VERSION} again, as a later upgrade would"
install_new --reinstall
check_state "The second install"
check_new

echo "==> Removing it"
apt-get -qq remove -y twindb-backup </dev/null
check_state "The removal"
check_removed "The removal"

echo "==> Purging it"
install_new
apt-get -qq purge -y twindb-backup </dev/null
check_state "The purge"
check_removed "The purge"

echo "==> Installing it where 3.3.0 was removed, not purged"
install_old
apt-get -qq remove -y twindb-backup </dev/null
[[ -L /usr/bin/twindb-backup ]] || fail "3.3.0's removal no longer leaves its symlink: this case tests nothing"
install_new
check_state "The install over a removed 3.3.0"
check_new
apt-get -qq purge -y twindb-backup </dev/null
check_state "The purge after 3.3.0"

echo "==> Installing it where only one of the two files is absent"
rm "${CONFIG}"
cp -p "${CRON}" /tmp/cron
install_new
cmp support/twindb-backup.cfg "${CONFIG}"
[[ "$(stat -c %a "${CONFIG}")" == 600 ]] || fail "the new config's mode isn't 600"
cmp /tmp/cron "${CRON}"
apt-get -qq purge -y twindb-backup </dev/null
echo "# Changed" >>"${CONFIG}"
cp -p "${CONFIG}" /tmp/config
# An administrator's symlink counts as present, even while its target is missing.
ln -sf /srv/example/cron "${CRON}"
install_new
cmp /tmp/config "${CONFIG}"
[[ "$(readlink "${CRON}")" == /srv/example/cron && ! -e /srv/example/cron ]] || fail "it wrote through a symlink"

echo "The upgrade test passed for ${PACKAGE}"
