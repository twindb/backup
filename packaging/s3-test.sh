#!/usr/bin/env bash
#
# Install the package from dist/ on a clean Ubuntu, back up files to a stand-in for S3 and restore them.
# `make package-s3-test` runs it in a container of the s3-test stage in packaging/Dockerfile.
#
# The stand-in is moto's server. packaging/s3_test.py runs it, and has the checks.

set -euo pipefail

cd "$(dirname "$0")/.."
# shellcheck source=packaging/common.sh
. packaging/common.sh
require_container

PACKAGE="$(find_package dist)"
MOTO=/opt/moto

echo "==> Installing ${PACKAGE} with apt"
export DEBIAN_FRONTEND=noninteractive
apt-get -qq update
apt-get -qq install -y "./${PACKAGE}" </dev/null
# gpg is for the configuration (see docs/installation.rst), and git for a repository to back up.
apt-get -qq install -y gpg git </dev/null >/dev/null

echo "==> Installing the stand-in for S3 with the versions in uv.lock"
uv export --quiet --locked --only-group dev --no-emit-project --output-file /tmp/dev.txt
uv venv --quiet "${MOTO}"
uv pip install --quiet --python "${MOTO}/bin/python" --constraint /tmp/dev.txt "moto[s3]" flask flask-cors

# From here on, nothing outside the container has an address. So no request gets to AWS, whatever sends it.
echo "nameserver 127.0.0.1" >/etc/resolv.conf
if getent hosts s3.amazonaws.com; then
    fail "the container still finds AWS"
fi

"${MOTO}/bin/python" packaging/s3_test.py

echo "==> Checking that running the tool left the package's files alone"
check_tree

echo "The S3 test passed for ${PACKAGE}"
