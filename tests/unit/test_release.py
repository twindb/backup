"""Check packaging/release.sh, which the Release workflow runs, with a repository and releases of its own."""

import hashlib
import json
import os
import shutil
import subprocess  # nosec B404 - only git and release.sh, in a temporary directory
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
NOTES_DIR = Path("packaging/release-notes")
TAG = "4.0.0"
PACKAGE = f"twindb-backup_{TAG}-1_amd64.deb"
URL = f"https://github.com/twindb/backup/releases/download/{TAG}/{PACKAGE}"
NOTES = f"## Ubuntu\n  * Ubuntu noble\n    * {URL}\n    * SHA-256: @SHA256@\n"
CONTENT = b"the tested package"

# gh with the releases in a file, for the commands and the --jq expressions of release.sh only.
FAKE_GH = f"#!{sys.executable}\n" + '''
import json, os, re, sys
from pathlib import Path

state_file = Path(os.environ["FAKE_GH_STATE"])
state = json.loads(state_file.read_text())
args = sys.argv[1:]
state["calls"].append(args)


def options():
    """Return the values of the options. The flags have none."""
    values = {}
    rest = args[3:]
    while rest:
        name = rest.pop(0)
        values[name] = None if name in ("--draft", "--verify-tag", "--clobber") or name[0] != "-" else rest.pop(0)
    return values


def find():
    """Return the only release of the tag."""
    (release,) = [release for release in state["releases"] if release["tag"] == args[2]]
    return release


def add_file(release, path):
    content = Path(path).read_text()
    release["files"][Path(path).name] = "damaged" if state.get("damage") else content


if state.get("api_error"):
    sys.exit("gh: HTTP 503")
if args[:2] == ["api", "--paginate"]:
    assert args[2] == "repos/example/backup/releases?per_page=100"
    fields = '[.tag_name, (.draft | tostring), (.assets | map(.name) | join(" "))]'
    assert args[3:] == ["--jq", f'.[] | {fields} | join("|")']
    for release in state["releases"]:
        print(release["tag"], str(release["draft"]).lower(), " ".join(release["files"]), sep="|")
elif args[0] == "api":
    tag = re.fullmatch("repos/example/backup/commits/tags/(.*)", args[1])[1]
    assert args[2:] == ["--jq", ".sha"]
    print(state["tags"][tag])
elif args[:2] == ["release", "create"]:
    given = options()
    assert "--draft" in given and "--verify-tag" in given
    notes = Path(given["--notes-file"]).read_text()
    release = {"tag": args[2], "draft": True, "title": given["--title"], "notes": notes, "files": {}}
    add_file(release, args[3])
    state["releases"].append(release)
elif args[:2] == ["release", "edit"]:
    given = options()
    assert "--draft" not in given
    find().update(title=given["--title"], notes=Path(given["--notes-file"]).read_text())
    find()["draft"] = not state.get("publish_after_edit")
elif args[:2] == ["release", "upload"]:
    assert args[3] not in find()["files"] or "--clobber" in options()
    add_file(find(), args[3])
elif args[:2] == ["release", "download"]:
    given = options()
    (Path(given["--dir"]) / given["--pattern"]).write_text(find()["files"][given["--pattern"]])
else:
    sys.exit(f"unexpected gh {args}")
state_file.write_text(json.dumps(state))
'''


class Release:
    """A repository on a tagged commit of master, with a package in dist/, and its releases."""

    def __init__(self, tmp_path):
        """Make the repository."""
        self.path = tmp_path / "repository"
        self.package = self.path / "dist" / PACKAGE
        self._state = tmp_path / "state.json"
        self._bin = tmp_path / "bin"
        self._bin.mkdir()
        (self._bin / "gh").write_text(FAKE_GH, encoding="utf-8")
        (self._bin / "gh").chmod(0o755)

        (self.path / NOTES_DIR).mkdir(parents=True)
        for name in ("release.sh", "common.sh"):
            shutil.copy(ROOT / "packaging" / name, self.path / "packaging")
        self.package.parent.mkdir()
        self.package.write_bytes(CONTENT)
        self.write_version(TAG)
        self.write_notes(NOTES)
        self.git("init", "--quiet", "--initial-branch=master")
        self.commit()
        # What a checkout of the tag has: origin/master, and a detached HEAD.
        self.git("update-ref", "refs/remotes/origin/master", "HEAD")
        self.git("checkout", "--quiet", "--detach")
        published = {"tag": "3.3.0", "draft": False, "title": "Release 3.3.0", "notes": "", "files": {}}
        self.set_state(releases=[published], tags={TAG: self.git("rev-parse", "HEAD")}, calls=[])

    def git(self, *args):
        """Run git in the repository and return its output."""
        identity = ["-c", "user.name=Example", "-c", "user.email=user@example.com", "-c", "commit.gpgsign=false"]
        command = ["git", *identity, *args]
        git = subprocess.run(command, cwd=self.path, stdout=subprocess.PIPE, text=True, check=True)  # nosec B603
        return git.stdout.strip()

    def commit(self):
        """Commit everything but dist/."""
        self.git("add", "packaging", "twindb_backup")
        self.git("commit", "--quiet", "--allow-empty", "--message", "Change")

    def write_version(self, version):
        """Set twindb_backup.__version__."""
        module = self.path / "twindb_backup" / "__init__.py"
        module.parent.mkdir(exist_ok=True)
        module.write_text(f'"""TwinDB Backup"""\n__version__ = "{version}"\n', encoding="utf-8")

    def write_notes(self, text):
        """Write the release notes of the tag."""
        (self.path / NOTES_DIR / f"{TAG}.md").write_text(text, encoding="utf-8")

    @property
    def state(self):
        """What GitHub has, and the calls of gh."""
        return json.loads(self._state.read_text(encoding="utf-8"))

    def set_state(self, **changes):
        """Change what GitHub has."""
        state = self.state if self._state.exists() else {}
        self._state.write_text(json.dumps(state | changes), encoding="utf-8")

    def add(self, draft, files=(PACKAGE,)):
        """Add a release of the tag."""
        release = {"tag": TAG, "draft": draft, "title": "Old", "notes": "Old", "files": dict.fromkeys(files, "old")}
        self.set_state(releases=[*self.state["releases"], release])

    def run(self, *args):
        """Run release.sh and return the finished process."""
        return subprocess.run(  # nosec B603 B607 - the script under test
            ["packaging/release.sh", *args],
            cwd=self.path,
            env={
                **os.environ,
                "PATH": f"{self._bin}:{os.environ['PATH']}",
                "GITHUB_REPOSITORY": "example/backup",
                "FAKE_GH_STATE": str(self._state),
            },
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            check=False,
        )

    def check(self, tag=TAG):
        """Run the check of a tag."""
        return self.run("check", tag)

    def draft(self, sha256=None):
        """Make or update the draft with the package in dist/."""
        return self.run("draft", TAG, sha256 or hashlib.sha256(self.package.read_bytes()).hexdigest())

    def assert_refused(self, process, reason):
        """The script fails with the reason, and changed no release."""
        assert process.returncode == 1, process.stdout
        assert reason in process.stdout.splitlines()[-1]
        assert not [call for call in self.state["calls"] if call[0] == "release"]


@pytest.fixture(name="release")
def fixture_release(tmp_path):
    """Return a repository whose tag can be released."""
    return Release(tmp_path)


def test_check(release):
    """A new version on master with release notes passes."""
    process = release.check()
    assert process.returncode == 0, process.stdout


def test_check_older_commit(release):
    """The tagged commit needn't be the last one on master."""
    tagged = release.git("rev-parse", "HEAD")
    release.commit()
    release.git("update-ref", "refs/remotes/origin/master", "HEAD")
    release.git("checkout", "--quiet", tagged)
    process = release.check()
    assert process.returncode == 0, process.stdout


@pytest.mark.parametrize("path", sorted((ROOT / NOTES_DIR).glob("*.md")), ids=lambda path: path.stem)
def test_check_committed_notes(release, path):
    """The release notes in the repository are fit for their release."""
    release.write_version(path.stem)
    shutil.copy(path, release.path / NOTES_DIR)
    process = release.check(path.stem)
    assert process.returncode == 0, process.stdout


@pytest.mark.parametrize("tag", ["v4.0.0", "4.0", "4.0.0-rc1", ""])
def test_check_no_version(release, tag):
    """A tag that isn't a version fails."""
    release.assert_refused(release.check(tag), f"must be a version like 4.0.0, not '{tag}'")


def test_check_other_version(release):
    """A tag without the version bump fails."""
    release.write_version("3.3.0")
    release.assert_refused(release.check(), "the tag is 4.0.0, but twindb_backup.__version__ is '3.3.0'")


def test_check_not_on_master(release):
    """A commit that isn't merged fails."""
    release.commit()
    release.assert_refused(release.check(), "isn't on master")


@pytest.mark.parametrize(
    "notes, reason",
    [
        (None, "has no release notes"),
        ("", "has no release notes"),
        (NOTES.replace("@SHA256@", ""), "must have @SHA256@ once"),
        (NOTES + "@SHA256@", "must have @SHA256@ once"),
        (NOTES.replace(TAG, "3.3.0"), f"doesn't have the package's address, {URL}"),
    ],
    ids=["missing", "empty", "no hash", "two hashes", "other package"],
)
def test_check_notes(release, notes, reason):
    """A version without complete release notes fails."""
    release.write_notes(notes or "")
    if notes is None:
        (release.path / NOTES_DIR / f"{TAG}.md").unlink()
    release.assert_refused(release.check(), reason)


def test_check_published(release):
    """A published release fails, also with a draft beside it."""
    release.add(draft=False)
    release.add(draft=True)
    release.assert_refused(release.check(), "release 4.0.0 is published")


def test_check_draft(release):
    """A draft passes, so the workflow can run again."""
    release.add(draft=True)
    process = release.check()
    assert process.returncode == 0, process.stdout


@pytest.mark.parametrize("command", ["check", "draft"])
def test_unknown_releases(release, command):
    """Without an answer from GitHub, the release may be published."""
    release.set_state(api_error=True)
    release.assert_refused(getattr(release, command)(), "can't list the releases")


def test_draft_new(release):
    """The draft has the package, its SHA-256 and the notes."""
    process = release.draft()
    assert process.returncode == 0, process.stdout
    sha256 = hashlib.sha256(CONTENT).hexdigest()
    assert release.state["releases"][1:] == [
        {
            "tag": TAG,
            "draft": True,
            "title": "Release 4.0.0",
            "notes": NOTES.replace("@SHA256@", sha256),
            "files": {PACKAGE: CONTENT.decode()},
        }
    ]


@pytest.mark.parametrize("files", [(), (PACKAGE,)], ids=["no file", "older package"])
def test_draft_again(release, files):
    """Another run for the tag updates the draft it finds."""
    release.add(draft=True, files=files)
    process = release.draft()
    assert process.returncode == 0, process.stdout
    updated = release.state["releases"][1:]
    release.set_state(releases=release.state["releases"][:1])
    assert release.draft().returncode == 0
    assert updated == release.state["releases"][1:]


def test_draft_comments(release):
    """Comments in the release notes are for this repository."""
    release.write_notes("<!-- markdownlint-disable-file -->\n" + NOTES)
    assert release.draft().returncode == 0
    assert release.state["releases"][1]["notes"].startswith("## Ubuntu\n")


def test_draft_published(release):
    """A release that was published during the tests stays as it is."""
    release.add(draft=False)
    release.assert_refused(release.draft(), "release 4.0.0 is published")


def test_draft_published_meanwhile(release):
    """The package of a draft that is published during the update stays as it is."""
    release.add(draft=True)
    release.set_state(publish_after_edit=True)
    process = release.draft()
    assert process.returncode == 1
    assert "release 4.0.0 is published" in process.stdout
    assert release.state["releases"][1]["files"] == {PACKAGE: "old"}


def test_draft_not_tested_package(release):
    """A package with another SHA-256 than the tested one isn't released."""
    release.assert_refused(release.draft(hashlib.sha256(b"another").hexdigest()), "isn't the package that passed")


def test_draft_no_hash(release):
    """The hash of the tested package can't be left out."""
    release.assert_refused(release.run("draft", TAG, ""), "'' isn't a SHA-256")


def test_draft_suffix(release):
    """A build with a suffix isn't a release."""
    sha256 = hashlib.sha256(CONTENT).hexdigest()
    release.package.rename(release.package.with_name("twindb-backup_4.0.0+ci.1.1-1_amd64.deb"))
    release.assert_refused(release.draft(sha256), f"dist/ has another package than {PACKAGE}")


def test_draft_moved_tag(release):
    """A tag that moved during the tests isn't on the tested commit."""
    release.set_state(tags={TAG: "0" * 40})
    release.assert_refused(release.draft(), "the tag 4.0.0 is on 0000000000000000000000000000000000000000 now")


def test_draft_two_drafts(release):
    """With several drafts, gh would change any one of them."""
    release.add(draft=True)
    release.add(draft=True)
    release.assert_refused(release.draft(), "more than one draft")


def test_draft_other_files(release):
    """A release has one package. The script doesn't delete what somebody added."""
    release.add(draft=True, files=(PACKAGE, "other.rpm"))
    release.assert_refused(release.draft(), f"has other files than {PACKAGE}: {PACKAGE} other.rpm")


def test_draft_damaged_upload(release):
    """The file in the draft is checked too."""
    release.set_state(damage=True)
    process = release.draft()
    assert process.returncode == 1
    assert "isn't the tested package" in process.stdout


@pytest.mark.parametrize("args", [(), ("check",), ("check", TAG, "more"), ("draft", TAG), ("publish", TAG)])
def test_usage(release, args):
    """Anything else than the two commands is an error."""
    process = release.run(*args)
    assert process.returncode == 2
    assert process.stdout.startswith("Usage: ")
