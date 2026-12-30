"""Check packaging/release.sh and how the Release workflow runs it, with a repository and releases of its own."""

import hashlib
import json
import os
import re
import shutil
import subprocess  # nosec B404 - only git and release.sh, in a temporary directory
import sys
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from itertools import count
from pathlib import Path
from threading import Lock

import pytest
import yaml

pytestmark = pytest.mark.timeout(60, method="thread")

ROOT = Path(__file__).resolve().parents[2]
WORKFLOW = yaml.safe_load((ROOT / ".github" / "workflows" / "release.yml").read_text(encoding="utf-8"))
NOTES_DIR = Path("packaging/release-notes")
TAG = "4.0.0"
PACKAGE = f"twindb-backup_{TAG}-1_amd64.deb"
URL = f"https://github.com/twindb/backup/releases/download/{TAG}/{PACKAGE}"
NOTES = f"## Ubuntu\n  * Ubuntu noble\n    * {URL}\n    * SHA-256: @SHA256@\n"
CONTENT = b"the tested package"

# gh with the releases in a file, for the commands and the --jq expressions of release.sh only. state["meanwhile"] is
# what happens at a moment right before or after a change: a person presses the button on the release's page, or
# everything pauses until the test goes on.
FAKE_GH = f"#!{sys.executable}\n" + '''
import json, os, re, sys, time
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
        flag = "=" in name or name in ("--draft", "--verify-tag", "--clobber") or name[0] != "-"
        values[name] = None if flag else rest.pop(0)
    return values


def find():
    """Return the only release of the tag."""
    (release,) = [release for release in state["releases"] if release["tag"] == args[2]]
    return release


def add_file(release, path):
    content = Path(path).read_text()
    release["files"][Path(path).name] = "damaged" if state.get("damage") else content


def meanwhile(moment):
    """Let something else happen at this moment."""
    global state
    if state.get("meanwhile", {}).get("moment") != moment:
        return
    if state.pop("meanwhile")["action"] == "button":
        find()["draft"] = False
        return
    state_file.write_text(json.dumps(state))
    state_file.with_name("paused").touch()
    while not state_file.with_name("go on").exists():
        time.sleep(0.01)
    state = json.loads(state_file.read_text())


if state.get("api_error"):
    sys.exit("gh: HTTP 503")
if args[:2] == ["api", "--paginate"]:
    assert args[2] == "repos/example/backup/releases?per_page=100"
    fields = '[.tag_name, (.draft | tostring), (.assets | map(.name) | join(" "))]'
    assert args[3:] == ["--jq", f'.[] | {fields} | join("|")']
    for release in state["releases"]:
        print(release["tag"], str(release["draft"]).lower(), " ".join(release["files"]), sep="|")
elif args[0] == "api":
    tag = re.fullmatch("repos/example/backup/commits/refs/tags/(.*)", args[1])[1]
    assert args[2:] == ["--jq", ".sha"]
    print(state["tags"][tag])
elif args[:2] == ["release", "create"]:
    given = options()
    assert "--draft" in given and "--verify-tag" in given
    notes = Path(given["--notes-file"]).read_text()
    release = {"tag": args[2], "draft": True, "title": given["--title"], "notes": notes, "files": {}}
    add_file(release, args[3])
    state["releases"].append(release)
elif args == ["release", "edit", args[2], "--repo", "example/backup", "--draft=false", "--verify-tag"]:
    meanwhile("before the publication")
    find()["draft"] = False
elif args[:2] == ["release", "edit"]:
    given = options()
    assert not [name for name in given if name.startswith("--draft")]
    meanwhile("before the notes")
    find().update(title=given["--title"], notes=Path(given["--notes-file"]).read_text())
    meanwhile("after the notes")
elif args[:2] == ["release", "upload"]:
    meanwhile("before the package")
    assert args[3] not in find()["files"] or "--clobber" in options()
    add_file(find(), args[3])
    meanwhile("after the package")
elif args[:2] == ["release", "download"]:
    given = options()
    meanwhile("during the download")
    if given["--pattern"] not in find()["files"]:
        sys.exit("no assets match the file pattern")
    (Path(given["--dir"]) / given["--pattern"]).write_text(find()["files"][given["--pattern"]])
elif args[:2] == ["release", "view"]:
    assert args[5:] == ["--json", "body", "--jq", ".body"]
    print(find()["notes"])
elif args[:2] == ["run", "list"]:
    selection = ["--workflow", "release.yml", "--event", "push", "--branch", "4.0.0", "--limit", "1"]
    fields = ["--json", "status,conclusion,headSha", "--jq", '.[] | [.status, .conclusion, .headSha] | join("|")']
    assert args[2:] == ["--repo", "example/backup", *selection, *fields]
    print(*["|".join(run) for run in state["runs"][:1]], sep="\\n")
else:
    sys.exit(f"unexpected gh {args}")
state_file.write_text(json.dumps(state))
'''


def sha256_of(content):
    """Return the SHA-256 of a package."""
    return hashlib.sha256(content).hexdigest()


class Workflow:
    """A stand-in for GitHub, which runs release.yml for one release."""

    def __init__(self, release):
        """Start without any run."""
        self._release = release
        self._groups = defaultdict(Lock)
        self._run_ids = count(1)
        self._started = []

    def run(self, event, **values):
        """Run the script of the workflow's last job, as GitHub does: with one run at a time in a concurrency group."""
        context = {
            "github.event_name": event,
            "github.ref": f"refs/tags/{TAG}",
            "github.run_id": str(next(self._run_ids)),
            "github.token": "token",
            "inputs.sha256": "",
            "needs.package.outputs.sha256": "",
        } | values

        def expand(text):
            return re.sub(r"\$\{\{ (\S+) \}\}", lambda match: context[match[1]], text)

        def is_active(step):
            name, value = re.fullmatch(r"(\S+) == '(\w+)'", step["if"]).groups()
            return context[name] == value

        with self._groups[expand(WORKFLOW["concurrency"]["group"])]:
            self._started.append(event)
            (step,) = [step for step in WORKFLOW["jobs"]["release"]["steps"] if "run" in step and is_active(step)]
            environment = {name: expand(value) for name, value in step["env"].items()}
            process = self._release.run("bash", "-e", "-c", step["run"], **environment)
            if event == "push":
                conclusion = "failure" if process.returncode else "success"
                earlier = self._release.state["runs"]
                self._release.set_state(runs=[["completed", conclusion, self._release.commit_id], *earlier])
            return process

    def overlap(self, moment, first, second):
        """Pause the first run at a moment, start the second one, and return the processes of both."""
        paused, go_on = (self._release.path.with_name(name) for name in ("paused", "go on"))
        self._release.set_state(meanwhile={"moment": moment, "action": "pause"}, calls=[])
        self._started.clear()
        with ThreadPoolExecutor() as pool:
            runs = [pool.submit(first)]
            while not paused.exists() and not runs[0].done():
                time.sleep(0.01)
            runs.append(pool.submit(second))
            time.sleep(0.3)
            started = len(self._started)
            go_on.touch()
            processes = [run.result() for run in runs]
        assert paused.exists(), processes[0].stdout
        assert started == 1, "the runs overlap"
        return processes


class Release:
    """A repository on a tagged commit of master, with a package in dist/, and its releases."""

    def __init__(self, tmp_path):
        """Make the repository."""
        self.path = tmp_path / "repository"
        self.package = self.path / "dist" / PACKAGE
        self._state = tmp_path / "state.json"
        self.workflow = Workflow(self)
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
        self.commit_id = self.git("rev-parse", "HEAD")
        self.set_state(releases=[published], tags={TAG: self.commit_id}, runs=[], calls=[])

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

    def run(self, *args, **environment):
        """Run release.sh, or another command, and return the finished process."""
        return subprocess.run(  # nosec B603 B607 - the script under test
            args if args[:1] == ("bash",) else ["packaging/release.sh", *args],
            cwd=self.path,
            env={
                **os.environ,
                "PATH": f"{self._bin}:{os.environ['PATH']}",
                "GITHUB_REPOSITORY": "example/backup",
                "GITHUB_REF": f"refs/tags/{TAG}",
                "GITHUB_REF_NAME": TAG,
                "FAKE_GH_STATE": str(self._state),
                **environment,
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
        """Make or update the draft with the package in dist/, as a push of the tag does."""
        sha256 = sha256_of(self.package.read_bytes()) if sha256 is None else sha256
        return self.workflow.run("push", **{"needs.package.outputs.sha256": sha256})

    def publish(self, content=CONTENT):
        """Publish the draft, as a person does who has read it when it had a package with this content."""
        return self.workflow.run("workflow_dispatch", **{"inputs.sha256": sha256_of(content)})

    def assert_refused(self, process, reason):
        """The script fails with the reason, and changed no release."""
        assert process.returncode == 1, process.stdout
        assert reason in process.stdout.splitlines()[-1]
        reads = (["release", "view"], ["release", "download"])
        assert not [call for call in self.state["calls"] if call[0] == "release" and call[:2] not in reads]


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


@pytest.mark.parametrize("command", ["check", "draft", "publish"])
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


@pytest.mark.parametrize("moment", ["after the notes", "before the package"])
def test_button_during_draft(release, moment):
    """The button on the release's page doesn't wait for the workflow. Then the run fails at least."""
    release.add(draft=True)
    release.set_state(meanwhile={"moment": moment, "action": "button"})
    process = release.draft()
    assert process.returncode == 1
    assert "release 4.0.0 is published" in process.stdout.splitlines()[-1]


def test_draft_not_tested_package(release):
    """A package with another SHA-256 than the tested one isn't released."""
    release.assert_refused(release.draft(sha256_of(b"another")), "isn't the package that passed")


def test_draft_no_hash(release):
    """The hash of the tested package can't be left out."""
    release.assert_refused(release.draft(""), "'' isn't a SHA-256")


def test_draft_suffix(release):
    """A build with a suffix isn't a release."""
    release.package.rename(release.package.with_name("twindb-backup_4.0.0+ci.1.1-1_amd64.deb"))
    release.assert_refused(release.draft(sha256_of(CONTENT)), f"dist/ has another package than {PACKAGE}")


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
    assert "the package in the draft of release 4.0.0 doesn't have the SHA-256" in process.stdout


def test_publish(release):
    """A person publishes the draft of a run that passed, and changes nothing else in it."""
    assert release.draft().returncode == 0
    draft = release.state["releases"][1]
    draft["notes"] = "Edited\n" + draft["notes"]
    release.set_state(releases=[draft])
    process = release.publish()
    assert process.returncode == 0, process.stdout
    assert release.state["releases"] == [draft | {"draft": False}]


def with_package(content, draft):
    """Return the release that a run makes of a package."""
    notes = NOTES.replace("@SHA256@", sha256_of(content))
    return {"tag": TAG, "draft": draft, "title": "Release 4.0.0", "notes": notes, "files": {PACKAGE: content.decode()}}


@pytest.mark.parametrize("moment", ["during the download", "before the publication"])
def test_draft_during_publish(release, moment):
    """A run that wants to update the draft waits for the publication to end. Then it changes nothing."""
    assert release.draft().returncode == 0
    release.package.write_bytes(b"another build")
    publish, draft = release.workflow.overlap(moment, release.publish, release.draft)

    assert publish.returncode == 0, publish.stdout
    assert release.state["releases"][1:] == [with_package(CONTENT, draft=False)]
    assert draft.returncode == 1
    assert "release 4.0.0 is published" in draft.stdout.splitlines()[-1]


@pytest.mark.parametrize("moment", ["before the notes", "after the notes", "before the package", "after the package"])
def test_publish_during_draft(release, moment):
    """A publication waits for the run that updates the draft. Then the draft isn't the one that the person read."""
    assert release.draft().returncode == 0
    release.package.write_bytes(b"another build")
    draft, publish = release.workflow.overlap(moment, release.draft, release.publish)

    assert draft.returncode == 0, draft.stdout
    assert release.state["releases"][1:] == [with_package(b"another build", draft=True)]
    assert publish.returncode == 1
    assert f"doesn't have the SHA-256 {sha256_of(CONTENT)}" in publish.stdout.splitlines()[-1]

    process = release.publish(b"another build")
    assert process.returncode == 0, process.stdout
    assert release.state["releases"][1:] == [with_package(b"another build", draft=False)]


@pytest.mark.parametrize(
    "runs, reason",
    [
        ([], "there is none"),
        ([["completed", "failure", "tagged"], ["completed", "success", "tagged"]], "completed|failure|"),
        ([["queued", "", "tagged"], ["completed", "success", "tagged"]], "queued||"),
        ([["completed", "success", "0" * 40]], "completed|success|0000"),
    ],
    ids=["none", "failed", "waiting", "other commit"],
)
def test_publish_without_passed_run(release, runs, reason):
    """The last run for a push of the tag has to have passed for the commit that the tag is on."""
    release.draft()
    runs = [[status, conclusion, commit.replace("tagged", release.commit_id)] for status, conclusion, commit in runs]
    release.set_state(runs=runs, calls=[])
    release.assert_refused(release.publish(), f"hasn't passed for this commit: {reason}")


def test_publish_moved_tag(release):
    """A tag that moved isn't on the commit of the draft's package."""
    release.draft()
    release.set_state(tags={TAG: "0" * 40}, calls=[])
    release.assert_refused(release.publish(), "the tag 4.0.0 is on 0000000000000000000000000000000000000000 now")


@pytest.mark.parametrize(
    "change, reason",
    [
        ({"files": {PACKAGE: "another"}}, "the package in the draft of release 4.0.0 doesn't have the SHA-256"),
        ({"notes": NOTES}, "the notes in the draft of release 4.0.0 don't have the SHA-256"),
        ({"files": {}}, f"has no {PACKAGE}"),
        ({"files": {PACKAGE: CONTENT.decode(), "other.rpm": ""}}, "has other files than"),
        ({"draft": False}, "release 4.0.0 is published"),
        ({"tag": "4.0.1"}, "release 4.0.0 has no draft"),
    ],
    ids=["other package", "no hash", "no package", "other files", "published", "no draft"],
)
def test_publish_incomplete_draft(release, change, reason):
    """The package and its hash in the notes have to match, and nothing else may be there."""
    release.draft()
    release.set_state(releases=[release.state["releases"][1] | change], calls=[])
    release.assert_refused(release.publish(), reason)


@pytest.mark.parametrize("sha256", ["", "yes", f" {'0' * 64}"])
def test_publish_no_hash(release, sha256):
    """The person has to say which package they have read about."""
    release.draft()
    release.set_state(calls=[])
    release.assert_refused(
        release.workflow.run("workflow_dispatch", **{"inputs.sha256": sha256}), f"'{sha256}' isn't a SHA-256"
    )


@pytest.mark.parametrize("ref", ["", "refs/heads/master", "refs/heads/4.0.0", "refs/tags/4.0.1"])
@pytest.mark.parametrize("command", ["draft", "publish"])
def test_outside_workflow(release, command, ref):
    """Only a run of the workflow for the tag has its concurrency group, so nothing else may change the release."""
    process = release.run(command, TAG, sha256_of(CONTENT), GITHUB_REF=ref)
    release.assert_refused(process, "only the Release workflow may do this, in a run for the tag 4.0.0")


def test_workflow():
    """No run is cancelled in the middle of a change, and only the job with the concurrent steps can write."""
    assert WORKFLOW["concurrency"]["cancel-in-progress"] is False
    assert WORKFLOW["permissions"] == {"contents": "read"}
    permissions = {name: job["permissions"] for name, job in WORKFLOW["jobs"].items() if "permissions" in job}
    assert permissions == {"release": {"contents": "write", "actions": "read"}}


@pytest.mark.parametrize(
    "args", [(), ("check",), ("check", TAG, "more"), ("draft", TAG), ("publish", TAG), ("delete", TAG)]
)
def test_usage(release, args):
    """Anything else than the three commands is an error."""
    process = release.run(*args)
    assert process.returncode == 2
    assert process.stdout.startswith("Usage: ")
