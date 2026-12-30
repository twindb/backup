#!/usr/bin/env bash
# Check that a version can be released, make or update the draft of its GitHub release, and publish it.
# .github/workflows/release.yml runs it at the tag's commit: check and draft for a new tag, and publish when a person
# starts the workflow for the tag. It never changes a published release.
#
#   packaging/release.sh check 4.0.0
#   packaging/release.sh draft 4.0.0 <SHA-256 of the tested package in dist/>
#   packaging/release.sh publish 4.0.0 <SHA-256 of the package in the draft that the person has read>
#
# GitHub can't change a release on the condition that it is still a draft. So draft and publish must never run at the
# same time, and the workflow's concurrency group sees to that: it has one run at a time for a tag. Outside of the
# workflow both refuse to run. The button on the release's page doesn't wait for the workflow, so nobody should use it.
#
# It needs git, with the history of origin/master, and gh. Environment:
#   GITHUB_REPOSITORY, GITHUB_REF
#       The repository of the release, owner/name, and the full name of the tag. GitHub Actions sets them.
#   GH_TOKEN
#       gh's token. check only reads. draft and publish need "contents: write", also to see the drafts, and publish
#       needs "actions: read".

set -euo pipefail

cd "$(dirname "$0")/.."
# shellcheck source=packaging/common.sh
. packaging/common.sh

# The release notes have this where the package's SHA-256 goes.
PLACEHOLDER="@SHA256@"

usage() {
    echo "Usage: $0 check <tag> | draft <tag> <SHA-256> | publish <tag> <SHA-256>" >&2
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

# Stop unless DRAFTS is one draft with no other file than the package.
check_draft() {
    [[ "$(wc -l <<<"${DRAFTS}")" -eq 1 ]] || fail "release ${TAG} has more than one draft. Delete all but one"
    [[ "${DRAFTS}" == "true|" || "${DRAFTS}" == "true|${PACKAGE}" ]] ||
        fail "the draft of release ${TAG} has other files than ${PACKAGE}: ${DRAFTS#*|}"
}

# Stop unless the package in the draft has the SHA-256 $1, and the draft's notes have it too.
check_package() {
    local notes
    gh release download "${TAG}" --repo "${GITHUB_REPOSITORY}" --pattern "${PACKAGE}" --dir "${WORK}" --clobber ||
        fail "the draft of release ${TAG} has no ${PACKAGE}"
    sha256sum --check --status <<<"$1  ${WORK}/${PACKAGE}" ||
        fail "the package in the draft of release ${TAG} doesn't have the SHA-256 $1"
    notes="$(gh release view "${TAG}" --repo "${GITHUB_REPOSITORY}" --json body --jq ".body")"
    grep -qF "$1" <<<"${notes}" || fail "the notes in the draft of release ${TAG} don't have the SHA-256 $1"
}

# Stop unless the tag is on this commit. The full name of the tag also finds the commit of an annotated one.
check_commit() {
    local commit tagged
    commit="$(git rev-parse HEAD)"
    tagged="$(gh api "repos/${GITHUB_REPOSITORY}/commits/refs/tags/${TAG}" --jq ".sha")" ||
        fail "can't find the tag ${TAG}"
    [[ "${tagged}" == "${commit}" ]] || fail "the tag ${TAG} is on ${tagged} now, but the tested commit is ${commit}"
}

# Stop unless the last run that a push of the tag started has passed for this commit. It made the draft.
check_run() {
    local run
    run="$(gh run list --repo "${GITHUB_REPOSITORY}" --workflow release.yml --event push --branch "${TAG}" --limit 1 \
        --json status,conclusion,headSha --jq '.[] | [.status, .conclusion, .headSha] | join("|")')" ||
        fail "can't list the runs of the Release workflow"
    [[ "${run}" == "completed|success|$(git rev-parse HEAD)" ]] ||
        fail "the last run for a push of the tag ${TAG} hasn't passed for this commit: ${run:-there is none}"
}

# Stop unless this is a run of the workflow for the tag, where nothing else changes the release, with a SHA-256 in $1.
check_call() {
    [[ "${GITHUB_REF:-}" == "refs/tags/${TAG}" ]] ||
        fail "only the Release workflow may do this, in a run for the tag ${TAG}. See CONTRIBUTING.rst"
    [[ "$1" =~ ^[0-9a-f]{64}$ ]] || fail "'$1' isn't a SHA-256"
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
    local package="dist/${PACKAGE}" sha256="$1"
    check_call "${sha256}"
    [[ "$(find_package dist)" == "${package}" ]] || fail "dist/ has another package than ${PACKAGE}"
    sha256sum --check --status <<<"${sha256}  ${package}" || fail "${package} isn't the package that passed the tests"
    # The tests may have taken a while.
    check
    check_commit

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
        # Somebody may have used the button since.
        check_unpublished
        gh release upload "${TAG}" "${package}" --repo "${GITHUB_REPOSITORY}" --clobber
    fi

    echo "==> Checking the draft"
    check_package "${sha256}"
    check_unpublished
    echo "The draft of release ${TAG} is ready: https://github.com/${GITHUB_REPOSITORY}/releases"
    echo "Read it. Then publish it with this command, which has the SHA-256 of its package:"
    echo "gh workflow run release.yml --repo ${GITHUB_REPOSITORY} --ref ${TAG} -f sha256=${sha256}"
}

publish() {
    local sha256="$1"
    check_call "${sha256}"
    check
    [[ -n "${DRAFTS}" ]] || fail "release ${TAG} has no draft"
    check_draft
    check_commit
    check_run
    echo "==> Checking the draft of release ${TAG}"
    check_package "${sha256}"
    echo "==> Publishing release ${TAG}"
    gh release edit "${TAG}" --repo "${GITHUB_REPOSITORY}" --draft=false --verify-tag
}

[[ $# -ge 2 ]] || usage
TAG="$2"
NOTES="packaging/release-notes/${TAG}.md"
PACKAGE="twindb-backup_${TAG}-1_amd64.deb"
URL="https://github.com/twindb/backup/releases/download/${TAG}/${PACKAGE}"
DRAFTS=""
WORK="$(mktemp -d)"
trap 'rm -rf "${WORK}"' EXIT

case "$1:$#" in
check:2) check ;;
draft:3) draft "$3" ;;
publish:3) publish "$3" ;;
*) usage ;;
esac
