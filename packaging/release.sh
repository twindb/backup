#!/usr/bin/env bash
#
# Check that a version can be released, make or update the draft of its GitHub release, and publish it.
#
# .github/workflows/release.yml runs these for a new tag, at the tag's commit. They need git, with the history of
# origin/master, and gh. They never change a published release:
#
#   packaging/release.sh check 4.0.0
#   packaging/release.sh draft 4.0.0 <SHA-256 of the tested package in dist/>
#
# A person runs this after reading the draft, from any checkout. It needs gh, logged in as a maintainer:
#
#   packaging/release.sh publish 4.0.0
#
# publish keeps out of the way of draft. GitHub can't change a release on the condition that it is still a draft, so
# draft alone can't rule out that somebody publishes in the middle of it. But publish refuses while a run of the workflow
# for the tag is queued or active. Its last check comes right before its only change, and a run that starts after that
# check needs much longer to get to draft, which then finds the release published. The button on the release's page
# checks nothing, so nobody should use it.
#
# Environment:
#   GITHUB_REPOSITORY
#       The repository of the release, owner/name. GitHub Actions sets it. twindb/backup by default.
#   GH_TOKEN
#       gh's token, if gh isn't logged in. check only reads. The others need "contents: write", also to see the drafts.

set -euo pipefail

cd "$(dirname "$0")/.."
# shellcheck source=packaging/common.sh
. packaging/common.sh

# The release notes have this where the package's SHA-256 goes.
PLACEHOLDER="@SHA256@"
GITHUB_REPOSITORY="${GITHUB_REPOSITORY:-twindb/backup}"

usage() {
    echo "Usage: $0 check <tag> | draft <tag> <SHA-256> | publish <tag>" >&2
    exit 2
}

# Print the SHA-256 of a file. macOS may have only shasum.
hash_file() {
    if command -v sha256sum >/dev/null; then
        sha256sum "$1"
    else
        shasum -a 256 "$1"
    fi | cut -d " " -f 1
}

check_tag() {
    [[ "${TAG}" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || fail "the tag must be a version like 4.0.0, not '${TAG}'"
}

# Print the commit of the tag on GitHub, also if the tag is annotated.
tagged_commit() {
    gh api "repos/${GITHUB_REPOSITORY}/commits/refs/tags/${TAG}" --jq ".sha" || fail "can't find the tag ${TAG}"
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

# Stop unless DRAFTS is one draft with no other file than the package.
check_draft() {
    [[ "$(wc -l <<<"${DRAFTS}")" -eq 1 ]] || fail "release ${TAG} has more than one draft. Delete all but one"
    [[ "${DRAFTS}" == "true|" || "${DRAFTS}" == "true|${PACKAGE}" ]] ||
        fail "the draft of release ${TAG} has other files than ${PACKAGE}: ${DRAFTS#*|}"
}

# Stop unless the package in the draft has the SHA-256 $1, and the draft's notes have it too.
check_package() {
    local downloaded notes
    WORK="${WORK:-$(mktemp -d)}"
    gh release download "${TAG}" --repo "${GITHUB_REPOSITORY}" --pattern "${PACKAGE}" --dir "${WORK}" --clobber ||
        fail "the draft of release ${TAG} has no ${PACKAGE}"
    downloaded="$(hash_file "${WORK}/${PACKAGE}")"
    notes="$(gh release view "${TAG}" --repo "${GITHUB_REPOSITORY}" --json body --jq ".body")"
    [[ "${downloaded}" == "${1:-${downloaded}}" ]] || fail "the draft's ${PACKAGE} isn't the tested package"
    grep -qF "${downloaded}" <<<"${notes}" || fail "the draft's notes don't have the SHA-256 of its ${PACKAGE}"
}

check() {
    local version placeholders
    check_tag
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
    local package="dist/${PACKAGE}" sha256="$1" tagged
    [[ "${sha256}" =~ ^[0-9a-f]{64}$ ]] || fail "'${sha256}' isn't a SHA-256"
    [[ "$(find_package dist)" == "${package}" ]] || fail "dist/ has another package than ${PACKAGE}"
    [[ "$(hash_file "${package}")" == "${sha256}" ]] || fail "${package} isn't the package that passed the tests"

    # The tests may have taken a while.
    check
    tagged="$(tagged_commit)"
    [[ "${tagged}" == "$(git rev-parse HEAD)" ]] ||
        fail "the tag ${TAG} is on ${tagged} now, but the tested commit is $(git rev-parse HEAD)"

    WORK="$(mktemp -d)"
    # Comments, such as markdownlint's, are for the file in the repository.
    sed -e "/^<!--.*-->\$/d" -e "s/${PLACEHOLDER}/${sha256}/" "${NOTES}" >"${WORK}/notes.md"

    if [[ -z "${DRAFTS}" ]]; then
        echo "==> Making the draft of release ${TAG}"
        gh release create "${TAG}" "${package}" --repo "${GITHUB_REPOSITORY}" --draft --verify-tag \
            --title "Release ${TAG}" --notes-file "${WORK}/notes.md"
    else
        check_draft
        echo "==> Updating the draft of release ${TAG}"
        gh release edit "${TAG}" --repo "${GITHUB_REPOSITORY}" --title "Release ${TAG}" --notes-file "${WORK}/notes.md"
        # publish can't have run since the check above, but somebody may have used the button.
        check_unpublished
        gh release upload "${TAG}" "${package}" --repo "${GITHUB_REPOSITORY}" --clobber
    fi

    echo "==> Checking the draft"
    check_package "${sha256}"
    check_unpublished
    echo "The draft of release ${TAG} is ready: https://github.com/${GITHUB_REPOSITORY}/releases"
    echo "Read it. When this workflow has ended, publish it with: packaging/release.sh publish ${TAG}"
}

# Stop unless the last run of the Release workflow for the tag passed, for the commit that the tag is on now, and no
# run is queued or active.
check_runs() {
    local tagged runs
    tagged="$(tagged_commit)"
    runs="$(gh run list --repo "${GITHUB_REPOSITORY}" --workflow release.yml --branch "${TAG}" --limit 100 \
        --json status,conclusion,headSha --jq '.[] | [.status, .conclusion, .headSha] | join("|")')" ||
        fail "can't list the runs of the Release workflow"
    [[ -n "${runs}" ]] || fail "the Release workflow has no run for ${TAG}"
    if grep -qv "^completed|" <<<"${runs}"; then
        fail "the Release workflow is running for ${TAG}, and may change the draft. Wait until it ends"
    fi
    [[ "${runs%%$'\n'*}" == "completed|success|${tagged}" ]] ||
        fail "the last run of the Release workflow for ${TAG} failed, or the tag has moved from its commit since"
}

publish() {
    check_tag
    check_unpublished
    [[ -n "${DRAFTS}" ]] || fail "release ${TAG} has no draft"
    check_runs
    check_draft
    echo "==> Checking the package in the draft of release ${TAG}"
    check_package
    # Again, right before the only change: a run may have started since. See the top of this file.
    check_runs

    echo "==> Publishing release ${TAG}"
    gh release edit "${TAG}" --repo "${GITHUB_REPOSITORY}" --draft=false --verify-tag
}

[[ $# -ge 2 ]] || usage
TAG="$2"
NOTES="packaging/release-notes/${TAG}.md"
PACKAGE="twindb-backup_${TAG}-1_amd64.deb"
URL="https://github.com/twindb/backup/releases/download/${TAG}/${PACKAGE}"
DRAFTS=""
WORK=""
trap '[[ -z "${WORK}" ]] || rm -rf "${WORK}"' EXIT

case "$1:$#" in
check:2) check ;;
draft:3) draft "$3" ;;
publish:2) publish ;;
*) usage ;;
esac
