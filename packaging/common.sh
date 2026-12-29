# shellcheck shell=bash
#
# Functions for the scripts in packaging/. Source it, don't run it.

fail() {
    echo "FAIL: $*" >&2
    exit 1
}

# The scripts write /opt, /etc and /usr/bin, where a host's own TwinDB Backup lives.
require_container() {
    [[ -e /.dockerenv || -e /run/.containerenv ]] || fail "$0 runs only in a disposable container, from make"
}

# Print the path of the package in the directory $1.
find_package() {
    local packages=("$1"/twindb-backup_*_amd64.deb)
    [[ ${#packages[@]} -eq 1 && -f "${packages[0]}" ]] || fail "expected one package in $1: run make package"
    echo "${packages[0]}"
}

# Run a command as cron does: with the PATH of the installed cron file, or cron's own, and nothing else.
run_as_cron() {
    local path
    path="$(sed -n 's/^PATH=//p' /etc/cron.d/twindb-backup)"
    env -i HOME=/root LOGNAME=root SHELL=/bin/sh PATH="${path:-/usr/bin:/bin}" "$@"
}

# Check that cron can run the installed tool, and that it is version $1.
check_version() {
    local printed
    printed="$(run_as_cron twindb-backup --version)" || fail "twindb-backup --version exits with $?"
    [[ "${printed}" == "$1" ]] || fail "twindb-backup --version prints '${printed}', not $1"
}

# Check that /opt/twindb-backup holds exactly the files of the installed package, unchanged.
check_tree() {
    local difference
    difference="$(diff <(dpkg -L twindb-backup | grep '^/opt/twindb-backup' | sort) \
        <(find /opt/twindb-backup | sort) | head -20)" || true
    [[ -z "${difference}" ]] || fail "/opt/twindb-backup isn't what the package lists (<) but has (>):
${difference}"
    difference="$(dpkg --verify twindb-backup | head -20)"
    [[ -z "${difference}" ]] || fail "files of the package changed:
${difference}"
}
