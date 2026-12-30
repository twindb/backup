#!/usr/bin/env bash
#
# Check that a version can be released, and make or update the draft of its GitHub release.
# .github/workflows/release.yml runs it for a new tag, at the tag's commit. It never changes a published release.
#
#   packaging/release.sh check 4.0.0
#   packaging/release.sh draft 4.0.0 <SHA-256 of the tested package in dist/>
#
# It needs git, with the history of origin/master, and gh. Environment:
#   GITHUB_REPOSITORY
#       The repository of the release, owner/name. GitHub Actions sets it.
#   GH_TOKEN
#       gh's token. check only reads. draft needs "contents: write", also to see the drafts.

set -euo pipefail

cd "$(dirname "$0")/.."
# shellcheck source=packaging/common.sh
. packaging/common.sh

# The release notes have this where the package's SHA-256 goes.
PLACEHOLDER="@SHA256@"

usage() {
    echo "Usage: $0 check <tag> | draft <tag> <SHA-256>" >&2
    exit 2
}

# Print a line for each release of the tag that the token can see, published or not:
# whether it is a draft, and the names of its files.
releases() {
    local all
    all="$(gh api --paginate "repos/${GITHUB_REPOSITORY}/releases?per_page=100" \
        --jq '.[] | [.tag_name, (.draft | tostring), (.assets | map(.name) | join(" "))] | join("|")')" ||
        fail "can't list the releases of ${GITHUB_REPOSITORY}"
    awk -F "|" -v tag="${TAG}" '$1 == tag { print $2 "|" $3 }' <<<"${all}"
}

# Stop if the tag has a published release. Leave the drafts in DRAFTS.
check_unpublished() {
    DRAFTS="$(releases)"
    if grep -q "^false" <<<"${DRAFTS}"; then
        fail "release ${TAG} is published. Nothing changes it: release another version"
    fi
}

check() {
    local version placeholders
    [[ "${TAG}" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || fail "the tag must be a version like 4.0.0, not '${TAG}'"
    version="$(sed -n 's/^__version__ = "\(.*\)"$/\1/p' twindb_backup/__init__.py)"
    [[ "${version}" == "${TAG}" ]] || fail "the tag is ${TAG}, but twindb_backup.__version__ is '${version}'"

    git merge-base --is-ancestor HEAD origin/master || fail "commit $(git rev-parse HEAD) isn't on master"

    [[ -s "${NOTES}" ]] || fail "version ${TAG} has no release notes in ${NOTES}"
    placeholders="$({ grep -o "${PLACEHOLDER}" "${NOTES}" || true; } | wc -l)"
    [[ "${placeholders}" -eq 1 ]] || fail "${NOTES} must have ${PLACEHOLDER} once, for the package's SHA-256"
    grep -qF "${URL}" "${NOTES}" || fail "${NOTES} doesn't have the package's address, ${URL}"

    check_unpublished
}

draft() {
    local package="dist/${PACKAGE}" sha256="$1" tagged work
    [[ "${sha256}" =~ ^[0-9a-f]{64}$ ]] || fail "'${sha256}' isn't a SHA-256"
    [[ "$(find_package dist)" == "${package}" ]] || fail "dist/ has another package than ${PACKAGE}"
    sha256sum --check --status <<<"${sha256}  ${package}" || fail "${package} isn't the package that passed the tests"

    # The tests may have taken a while.
    check
    tagged="$(gh api "repos/${GITHUB_REPOSITORY}/commits/tags/${TAG}" --jq ".sha")" || fail "can't find the tag ${TAG}"
    [[ "${tagged}" == "$(git rev-parse HEAD)" ]] ||
        fail "the tag ${TAG} is on ${tagged} now, but the tested commit is $(git rev-parse HEAD)"

    work="$(mktemp -d)"
    # shellcheck disable=SC2064 # work is local, so the trap needs its value now
    trap "rm -rf '${work}'" EXIT
    # Comments, such as markdownlint's, are for the file in the repository.
    sed -e "/^<!--.*-->\$/d" -e "s/${PLACEHOLDER}/${sha256}/" "${NOTES}" >"${work}/notes.md"

    if [[ -z "${DRAFTS}" ]]; then
        echo "==> Making the draft of release ${TAG}"
        gh release create "${TAG}" "${package}" --repo "${GITHUB_REPOSITORY}" --draft --verify-tag \
            --title "Release ${TAG}" --notes-file "${work}/notes.md"
    else
        [[ "$(wc -l <<<"${DRAFTS}")" -eq 1 ]] || fail "release ${TAG} has more than one draft. Delete all but one"
        [[ "${DRAFTS}" == "true|" || "${DRAFTS}" == "true|${PACKAGE}" ]] ||
            fail "the draft of release ${TAG} has other files than ${PACKAGE}: ${DRAFTS#*|}"
        echo "==> Updating the draft of release ${TAG}"
        gh release edit "${TAG}" --repo "${GITHUB_REPOSITORY}" --title "Release ${TAG}" --notes-file "${work}/notes.md"
        # Somebody may have published the draft since.
        check_unpublished
        gh release upload "${TAG}" "${package}" --repo "${GITHUB_REPOSITORY}" --clobber
    fi

    echo "==> Checking the file in the draft"
    gh release download "${TAG}" --repo "${GITHUB_REPOSITORY}" --pattern "${PACKAGE}" --dir "${work}"
    sha256sum --check <<<"${sha256}  ${work}/${PACKAGE}" || fail "the draft's ${PACKAGE} isn't the tested package"
    echo "The draft of release ${TAG} is ready. Read it and publish it: https://github.com/${GITHUB_REPOSITORY}/releases"
}

[[ $# -ge 2 ]] || usage
TAG="$2"
NOTES="packaging/release-notes/${TAG}.md"
PACKAGE="twindb-backup_${TAG}-1_amd64.deb"
URL="https://github.com/twindb/backup/releases/download/${TAG}/${PACKAGE}"
DRAFTS=""

case "$1:$#" in
check:2) check ;;
draft:3) draft "$3" ;;
*) usage ;;
esac
