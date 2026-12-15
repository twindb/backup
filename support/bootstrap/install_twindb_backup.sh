#!/usr/bin/env bash
#
# Install TwinDB Backup from the source in /twindb-backup in a Python 3.15
# virtual environment in /opt/twindb-backup, and put the tool on PATH.
# The runtime dependencies are the exact versions in uv.lock, as in
# development and CI, without the dev and docs groups.
# With DEV set, the install is editable: changes in /twindb-backup take
# effect without installing again.

set -exu

if ! command -v uv > /dev/null; then
    curl -LsSf https://astral.sh/uv/install.sh \
        | env UV_INSTALL_DIR=/usr/local/bin UV_NO_MODIFY_PATH=1 sh
fi

uv venv --python 3.15 /opt/twindb-backup

cd /twindb-backup
export UV_PROJECT_ENVIRONMENT=/opt/twindb-backup
if test -z "${DEV:-}"; then
    uv sync --locked --no-default-groups --no-editable
else
    uv sync --locked --no-default-groups
fi

ln -sf /opt/twindb-backup/bin/twindb-backup /usr/local/bin/twindb-backup
