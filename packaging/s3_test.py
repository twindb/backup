"""Back up files to a stand-in for S3 with the installed twindb-backup package, and restore them."""

# packaging/s3-test.sh runs this in a disposable container, after it has installed the package:
#
#     /opt/moto/bin/python packaging/s3_test.py
#
# It takes the configuration and the cron job from docs/usage.rst, and runs the tool as cron does.
# It stops at the first check that fails, with a non-zero exit code.

import configparser
import hashlib
import io
import json
import os
import re
import shlex
import stat
import subprocess  # nosec B404 - only the tool, gpg and git, in a disposable container
import sys
import textwrap
import time
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from pathlib import Path
from threading import Thread
from urllib.parse import parse_qs

import boto3
from botocore.exceptions import ClientError
from moto.core import DEFAULT_ACCOUNT_ID
from moto.s3.models import s3_backends
from moto.server import DomainDispatcherApplication, create_backend_app
from werkzeug.serving import WSGIRequestHandler, make_server

SOURCE_DIR = Path(__file__).resolve().parent.parent
CONFIG = Path("/etc/twindb/twindb-backup.cfg")
CRON = Path("/etc/cron.d/twindb-backup")
PLAIN_CONFIG = Path("/etc/twindb/plain.cfg")
PLAIN_BUCKET = "example-plain-backups"

# The tool uploads and copies an archive in parts if it is larger than this.
MULTIPART_THRESHOLD = 256 * 1024**2
LARGE = Path("/srv/large")
EXAMPLE = Path("/srv/example")
RESTORED = Path("/srv/restored")
RECIPIENT = "backup@example.com"
# The secret key isn't on the machine that makes the backups. A restore gets it with GNUPGHOME.
SECRET_HOME = Path("/root/restore-gnupg")

# Only the stand-in knows these. They tell the tool's requests from the test's.
TOOL_KEY = "stand-in-tool"
TEST_KEY = "stand-in-test"

INTERVALS = ("daily", "weekly", "monthly")
TIMESTAMP = "%Y-%m-%d_%H_%M_%S"

# Query parameters and x-amz- headers that need no permission besides the operation's own.
LIST_PARAMETERS = {"continuation-token", "delimiter", "encoding-type", "list-type", "marker", "max-keys", "prefix"}
PLAIN_HEADERS = re.compile(
    r"x-amz-(content-sha256|copy-source|copy-source-if-match|copy-source-range|date|decoded-content-length"
    r"|sdk-checksum-algorithm|storage-class|trailer|mp-object-size|checksum-.*)"
)


def step(message):
    """Print what comes next."""
    print(f"==> {message}", flush=True)


def check(condition, message):
    """Stop the test unless the condition holds."""
    if not condition:
        sys.exit(f"FAIL: {message}")


class Request:
    """A request to the stand-in, as far as its S3 permissions depend on it."""

    def __init__(self, environ):
        """Read the request from its WSGI environment."""
        self.method = environ["REQUEST_METHOD"]
        self.bucket, _, self.key = environ["PATH_INFO"].lstrip("/").partition("/")
        self.parameters = set(parse_qs(environ["QUERY_STRING"], keep_blank_values=True))
        names = {name[5:].replace("_", "-").lower() for name in environ if name.startswith("HTTP_")}
        self.headers = {name for name in names if name.startswith("x-amz-")}
        credential = re.search(r"Credential=([^/]+)/", environ.get("HTTP_AUTHORIZATION", ""))
        self.client = credential and credential[1]

    def __str__(self):
        """Describe the request for a failure."""
        return f"{self.method} /{self.bucket}/{self.key} {sorted(self.parameters)} {sorted(self.headers)}"

    def permissions(self):
        """Return the permissions that S3 asks for. A request that this doesn't know fails the test."""
        # https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-with-s3-policy-actions.html
        permission = None
        if not self.key:
            if self.method == "HEAD" or (self.method == "GET" and self.parameters <= LIST_PARAMETERS):
                permission = "s3:ListBucket"
        elif self.method in ("GET", "HEAD") and not self.parameters:
            permission = "s3:GetObject"
        elif self.method == "PUT" and self.parameters in (set(), {"partNumber", "uploadId"}):
            permission = "s3:PutObject"
        elif self.method == "POST" and self.parameters in ({"uploads"}, {"uploadId"}):
            permission = "s3:PutObject"
        elif self.method == "DELETE" and not self.parameters:
            permission = "s3:DeleteObject"
        # A header can ask for more, as x-amz-tagging and x-amz-acl do.
        known = permission and all(map(PLAIN_HEADERS.fullmatch, self.headers))
        check(known, f"the tool may need another S3 permission for {self}")
        return {permission, "s3:GetObject"} if "x-amz-copy-source" in self.headers else {permission}


class QuietHandler(WSGIRequestHandler):
    """A request handler that doesn't print every request."""

    def log_request(self, *_args, **_kwargs):
        """Print nothing. StandIn has the requests."""


class StandIn:
    """moto's S3 server, which keeps a log of the requests."""

    def __init__(self):
        """Start the server on a free port."""
        self.requests = []
        self._app = DomainDispatcherApplication(create_backend_app)
        server = make_server("127.0.0.1", 0, self._serve, threaded=True, request_handler=QuietHandler)
        Thread(target=server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{server.server_port}"
        self.client = boto3.client(
            "s3",
            endpoint_url=self.url,
            region_name="us-east-1",
            aws_access_key_id=TEST_KEY,
            aws_secret_access_key=TEST_KEY,
        )

    def _serve(self, environ, start_response):
        self.requests.append(Request(environ))
        return self._app(environ, start_response)

    def objects(self, bucket):
        """Return the storage class and the ETag of each object in the bucket, by key."""
        pages = self.client.get_paginator("list_objects_v2").paginate(Bucket=bucket)
        return {
            item["Key"]: (item["StorageClass"], item["ETag"]) for page in pages for item in page.get("Contents", [])
        }

    @staticmethod
    def content(bucket, key):
        """Return the content of an object, also of an archived one, which no request can read."""
        return s3_backends[DEFAULT_ACCOUNT_ID]["global"].get_object(bucket, key).value


class Tool:
    """The installed tool, run as cron runs it."""

    def __init__(self, stand_in):
        """Let boto3 in the tool find the stand-in."""
        self._environment = {"AWS_ENDPOINT_URL": stand_in.url, "TZ": os.environ["TZ"]}

    def run(self, command, stderr=subprocess.STDOUT, **environment):
        """Run a command line with a shell, in cron's environment and the given one."""
        variables = [f"{name}={value}" for name, value in (self._environment | environment).items()]
        run_as_cron = ["bash", "-c", '. packaging/common.sh; run_as_cron "$@"', "bash"]
        return subprocess.run(  # nosec B603 - the tool's own command line
            [*run_as_cron, "env", *variables, "sh", "-c", command],
            cwd=SOURCE_DIR,
            stdout=subprocess.PIPE,
            stderr=stderr,
            text=True,
            timeout=600,
            check=False,
        )

    def backup(self, command):
        """Run a backup job. cron sends an email if the job writes errors or warnings."""
        job = self.run(command, stderr=subprocess.PIPE)
        check(job.returncode == 0, f"'{command}' exits with {job.returncode}: {job.stderr}")
        check(not job.stderr, f"'{command}' succeeds, but prints: {job.stderr}")

    def restore(self, url, destination, config=CONFIG, home=SECRET_HOME):
        """Restore a copy in a directory and return the finished process."""
        command = ["twindb-backup", "--config", config, "restore", "file", url, "--dst", destination]
        return self.run(shlex.join(map(str, command)), GNUPGHOME=home)


def documented(title, language):
    """Return the first example in a section of docs/usage.rst."""
    text = (SOURCE_DIR / "docs/usage.rst").read_text(encoding="utf-8")
    pattern = rf"^{re.escape(title)}\n[-~]+\n.*?^\.\. code-block:: {language}\n\n(.*?)^(?=\S)"
    example = re.search(pattern, text, re.MULTILINE | re.DOTALL)
    check(example, f"docs/usage.rst has no {language} example in '{title}'")
    return textwrap.dedent(example[1])


def documented_permissions():
    """Return the permissions in the policy of docs/usage.rst, by the resource that they are for."""
    permissions = defaultdict(set)
    for statement in json.loads(documented("Amazon S3", "json"))["Statement"]:
        check(statement["Effect"] == "Allow", f"docs/usage.rst has a policy that denies something: {statement}")
        actions = statement["Action"]
        permissions[statement["Resource"]].update([actions] if isinstance(actions, str) else actions)
    return permissions


def write_config():
    """Configure the tool as docs/usage.rst says, with the placeholders replaced, and return the configuration."""
    config = configparser.ConfigParser()
    config.read_string(documented("Keep every monthly backup in Glacier Deep Archive", "ini"))
    config.read_string(documented("Encryption", "ini"))
    config["source"]["backup_dirs"] = f"{LARGE} {EXAMPLE}"
    config["s3"]["aws_access_key_id"] = TOOL_KEY
    config["s3"]["aws_secret_access_key"] = TOOL_KEY
    config["gpg"]["recipient"] = RECIPIENT
    with CONFIG.open("w", encoding="utf-8") as file:
        config.write(file)

    plain = configparser.ConfigParser()
    plain.read_dict(config)
    del plain["gpg"]
    plain["source"]["backup_dirs"] = str(EXAMPLE)
    plain["s3"]["bucket"] = PLAIN_BUCKET
    with PLAIN_CONFIG.open("w", encoding="utf-8") as file:
        plain.write(file)
    return config


def write_cron():
    """Schedule the backups as docs/usage.rst says and return the command of the only job."""
    CRON.write_text(documented("Weekly and monthly S3 file copies", "text"), encoding="utf-8")
    jobs = re.findall(r"^@(\w+) root (.*)$", CRON.read_text(encoding="utf-8"), re.MULTILINE)
    check(jobs == [("daily", "twindb-backup backup daily")], f"docs/usage.rst has other jobs than a daily one: {jobs}")
    return jobs[0][1]


def run_gpg(*args, home=SECRET_HOME, **kwargs):
    """Run gpg and return its output."""
    command = ["gpg", "--batch", "--homedir", str(home), *args]
    return subprocess.run(command, stdout=subprocess.PIPE, check=True, **kwargs).stdout  # nosec B603 B607


def make_key(keyring):
    """Make the key, put its public half in the keyring and return the IDs of the encryption key and the key."""
    SECRET_HOME.mkdir(mode=0o700)
    run_gpg("--quiet", "--passphrase", "", "--quick-generate-key", RECIPIENT, "default", "default", "never")
    Path(keyring).parent.mkdir(mode=0o700, exist_ok=True)
    run_gpg("--quiet", "--import", home=Path(keyring).parent, input=run_gpg("--export"))
    check(Path(keyring).exists(), f"gpg doesn't keep public keys in {keyring}")
    secret = run_gpg("--with-colons", "--list-secret-keys", home=Path(keyring).parent)
    check(not secret, "the machine that makes the backups has the secret key")
    keys = [line.split(":") for line in run_gpg("--with-colons", "--list-keys").decode().splitlines()]
    fingerprint, _ = [key[9] for key in keys if key[0] == "fpr"]
    (encryption_key,) = [key[4] for key in keys if key[0] == "sub"]
    return encryption_key, fingerprint


def run_git(*args, repository=EXAMPLE / "repository"):
    """Run git in a repository and return its output."""
    identity = ["-c", "user.name=Example", "-c", f"user.email={RECIPIENT}"]
    command = ["git", "-C", str(repository), *identity, *args]
    return subprocess.run(command, stdout=subprocess.PIPE, check=True, text=True).stdout  # nosec B603 B607


def make_sources():
    """Make a source whose archive needs a multipart upload, and one with all kinds of files."""
    LARGE.mkdir()
    # Random data doesn't compress.
    with (LARGE / "random").open("wb") as file:
        for _ in range(MULTIPART_THRESHOLD // 1024**2 + 4):
            file.write(os.urandom(1024**2))

    repository = EXAMPLE / "repository"
    repository.mkdir(parents=True)
    run_git("init", "--quiet", "--initial-branch=main")
    (repository / "file with spaces").write_text("Example\n", encoding="utf-8")
    run_git("add", ".")
    run_git("commit", "--quiet", "--message", "Add a file")

    data = EXAMPLE / "data"
    data.mkdir()
    # Enough to notice when only a part of it is restored.
    for number in range(16):
        (data / f"{number:02}").write_bytes(os.urandom(256 * 1024))
    (data / "empty").touch()
    (data / "only root").write_text("secret\n", encoding="utf-8")
    (data / "only root").chmod(0o400)
    (data / "script").write_text("#!/bin/sh\n", encoding="utf-8")
    (data / "script").chmod(0o755)
    os.chown(data / "script", 1000, 1000)
    (data / "hard link").hardlink_to(data / "script")
    (data / "symlink").symlink_to("../repository/file with spaces")
    (data / "dangling").symlink_to("/nonexistent")
    (EXAMPLE / "private").mkdir(mode=0o700)
    (EXAMPLE / "shared").mkdir()
    (EXAMPLE / "shared").chmod(0o1777)


def read_tree(root):
    """Describe everything in a directory: type, mode, owner, time, content and links."""
    tree = {}
    names = defaultdict(list)
    for path in sorted([root, *root.rglob("*")]):
        status = path.lstat()
        name = str(path.relative_to(root))
        content = None
        if stat.S_ISLNK(status.st_mode):
            content = os.readlink(path)
        elif stat.S_ISREG(status.st_mode):
            names[status.st_ino].append(name)
            with path.open("rb") as file:
                content = (hashlib.file_digest(file, "sha256").hexdigest(), names[status.st_ino])
        tree[name] = (stat.filemode(status.st_mode), status.st_uid, status.st_gid, int(status.st_mtime), content)
    return tree


def check_restored(source, destination):
    """Compare a restored directory with its source."""
    expected = read_tree(source)
    restored = read_tree(destination / source.relative_to("/"))
    wrong = sorted(name for name in expected | restored if expected.get(name) != restored.get(name))
    details = [f"{name}: {expected.get(name)} became {restored.get(name)}" for name in wrong[:5]]
    check(not wrong, f"{len(wrong)} files of {source} differ after the restore: {details}")


class Test:
    """The steps of the test, which build on each other."""

    def __init__(self):
        """Prepare the sources, the key, the configuration and the stand-in."""
        step("Preparing the files, the key and the configuration of docs/usage.rst")
        # The tool names a copy by the local time, and the copies of a week and a month depend on it. With noon as
        # the local time, no midnight comes in the middle of the test.
        os.environ["TZ"] = f"NOON{time.gmtime().tm_hour - 12:+d}"
        time.tzset()
        make_sources()
        self.config = write_config()
        self.job = write_cron()
        self.key = make_key(self.config["gpg"]["keyring"])
        self.bucket = self.config["s3"]["bucket"]
        self.stand_in = StandIn()
        self.tool = Tool(self.stand_in)
        for bucket in (self.bucket, PLAIN_BUCKET):
            self.stand_in.client.create_bucket(Bucket=bucket)
        self.prefix = os.uname().nodename

    def object_key(self, interval, source, timestamp, suffix=".tar.gz.gpg"):
        """Return the key of a copy."""
        return f"{self.prefix}/{interval}/files/{str(source).replace('/', '_')}-{timestamp}{suffix}"

    def copies(self, interval, source, bucket=None):
        """Return the keys of the copies of a source, oldest first."""
        pattern = re.escape(self.object_key(interval, source, "@", "")).replace("@", r"[\d_-]{19}\.tar\.gz(\.gpg)?")
        return sorted(key for key in self.stand_in.objects(bucket or self.bucket) if re.fullmatch(pattern, key))

    def latest(self, source, interval="daily", bucket=None):
        """Return the URL of the newest copy of a source."""
        bucket = bucket or self.bucket
        return f"s3://{bucket}/{self.copies(interval, source, bucket)[-1]}"

    def check_encryption(self, key):
        """Check that only the test's key decrypts an object."""
        # The recipients come first. gpg fails, since the rest isn't there.
        command = ["gpg", "--batch", "--homedir", str(SECRET_HOME), "--status-fd", "1", "--list-only", "--decrypt"]
        output = subprocess.run(  # nosec B603 B607
            command,
            input=self.stand_in.content(self.bucket, key)[:4096],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            check=False,
        ).stdout.decode()
        recipients = re.findall(r"^\[GNUPG:\] ENC_TO (\w+)", output, re.MULTILINE)
        check(recipients == [self.key[0]], f"{key} is encrypted to {recipients}, not to {self.key[0]}")

    def first_backup(self):
        """Check that one daily job writes a copy for each interval."""
        step("Running the first daily backup")
        self.tool.backup(self.job)
        objects = self.stand_in.objects(self.bucket)
        check(len(objects) == 6, f"the first backup wrote other than six objects: {sorted(objects)}")
        for source in (LARGE, EXAMPLE):
            digests = set()
            for interval in INTERVALS:
                keys = self.copies(interval, source)
                check(len(keys) == 1, f"{source} has {len(keys)} {interval} copies after the first backup")
                expected = "DEEP_ARCHIVE" if interval == "monthly" else "STANDARD"
                check(objects[keys[0]][0] == expected, f"{keys[0]} is in {objects[keys[0]][0]}, not {expected}")
                self.check_encryption(keys[0])
                digests.add(hashlib.sha256(self.stand_in.content(self.bucket, keys[0])).digest())
            check(len(digests) == 1, f"the copies of {source} differ")
        operations = Counter(
            (request.method, "x-amz-copy-source" in request.headers)
            for request in self.stand_in.requests
            if request.client == TOOL_KEY and "partNumber" in request.parameters
        )
        check(operations[("PUT", False)] > 1, f"{LARGE} wasn't uploaded in parts")
        check(operations[("PUT", True)] > 2, f"{LARGE} wasn't copied in parts")

    def second_backup(self):
        """Check that another daily job doesn't repeat the weekly and monthly copies."""
        step("Running the second one")
        before = self.stand_in.objects(self.bucket)
        self.tool.backup(self.job)
        after = self.stand_in.objects(self.bucket)
        check(before.items() <= after.items(), "the second backup changed or deleted objects of the first")
        added = sorted(after.keys() - before.keys())
        expected = sorted(self.copies("daily", source)[-1] for source in (LARGE, EXAMPLE))
        check(added == expected, f"the second backup added {added}, not a daily copy of each source")
        for key in added:
            check(after[key][0] == "STANDARD", f"{key} is in {after[key][0]}, not STANDARD")
            self.check_encryption(key)

    def retention(self):
        """Check which copies go when there are too many."""
        step("Running one with more copies than the retention keeps")
        limits = {interval: self.config["retention"][f"{interval}_copies"] for interval in INTERVALS}
        check(limits["monthly"] == "all", f"docs/usage.rst keeps {limits['monthly']} monthly copies")
        now = datetime.now()
        # More monthly copies than the default limit, 12, and copies from before the test for every interval.
        for source in (LARGE, EXAMPLE):
            for interval, count, days in (("daily", 7, 1), ("weekly", 6, 7), ("monthly", 15, 31)):
                for age in range(1, count + 1):
                    timestamp = (now - timedelta(days=age * days)).strftime(TIMESTAMP)
                    self.stand_in.client.put_object(
                        Bucket=self.bucket,
                        Key=self.object_key(interval, source, timestamp),
                        Body=b"An older copy",
                        StorageClass="DEEP_ARCHIVE" if interval == "monthly" else "STANDARD",
                    )
        before = {
            (interval, source): self.copies(interval, source) for interval in INTERVALS for source in (LARGE, EXAMPLE)
        }
        self.tool.backup(self.job)
        for (interval, source), keys in before.items():
            copies = self.copies(interval, source)
            if interval == "daily":
                check(copies[-1] > keys[-1], f"the third backup made no daily copy of {source}")
                keys = [*keys, copies[-1]]
            if limits[interval] != "all":
                surplus = len(keys) - int(limits[interval])
                check(surplus > 0, f"too few {interval} copies to test the retention")
                keys = keys[surplus:]
            check(copies == keys, f"the {interval} copies of {source} are {copies}, not {keys}")

    def restores(self):
        """Check that a restore gives back each source."""
        step("Restoring each source")
        listed = self.tool.run("twindb-backup ls").stdout.splitlines()
        for source in (LARGE, EXAMPLE):
            url = self.latest(source)
            check(url in listed, f"twindb-backup ls doesn't list {url}")
            self.check_restore(source, url, RESTORED / source.name)
        restored = RESTORED / "example/srv/example/repository"
        run_git("fsck", "--full", "--strict", repository=restored)
        check(run_git("log", repository=restored) == run_git("log"), "the restored repository has another history")
        check(not run_git("status", "--porcelain", repository=restored), "the restored repository has changes")

    def check_restore(self, source, url, destination, **options):
        """Restore a source and compare it."""
        restore = self.tool.restore(url, destination, **options)
        check(restore.returncode == 0, f"the restore of {url} exits with {restore.returncode}: {restore.stdout}")
        check("Successfully restored" in restore.stdout, f"the restore of {url} doesn't say that it succeeded")
        check_restored(source, destination)

    def check_failure(self, url, destination, reason, **options):
        """Check that a restore fails, says what is incomplete and has the reason in its last line."""
        restore = self.tool.restore(url, destination, **options)
        check(restore.returncode == 1, f"the restore of {url} exits with {restore.returncode}: {restore.stdout}")
        incomplete = f"is incomplete: {destination} doesn't have all of its files"
        check(
            incomplete in restore.stdout, f"the restore doesn't say that {destination} is incomplete: {restore.stdout}"
        )
        last_line = restore.stdout.splitlines()[-1]
        check(re.search(reason, last_line), f"the last line of the restore isn't about '{reason}': {last_line}")

    def archived_copy(self):
        """Check a restore from Glacier, before and after S3 has retrieved the copy."""
        step("Restoring an archived copy")
        url = self.latest(EXAMPLE, "monthly")
        self.check_failure(url, RESTORED / "archived", f"{re.escape(url)} is archived. Request a Glacier restore")
        key = url.removeprefix(f"s3://{self.bucket}/")
        self.stand_in.client.restore_object(Bucket=self.bucket, Key=key, RestoreRequest={"Days": 1})
        self.check_restore(EXAMPLE, url, RESTORED / "archived")

    def missing_key(self):
        """Check that a restore without the secret key names it."""
        step("Restoring without the secret key")
        encryption_key, fingerprint = self.key
        reason = rf"The secret key for this backup is missing: {encryption_key} \({fingerprint} {RECIPIENT}\)$"
        home = Path(self.config["gpg"]["keyring"]).parent
        self.check_failure(self.latest(EXAMPLE), RESTORED / "no-key", reason, home=home)

    def damaged_copies(self):
        """Check that a restore of half a backup fails, with encryption and without."""
        step("Restoring damaged backups")
        self.tool.backup(f"twindb-backup --config {PLAIN_CONFIG} backup daily")
        plain = self.latest(EXAMPLE, bucket=PLAIN_BUCKET)
        self.check_restore(EXAMPLE, plain, RESTORED / "plain", config=PLAIN_CONFIG)

        damaged = ((self.bucket, CONFIG, "gpg .* exited"), (PLAIN_BUCKET, PLAIN_CONFIG, "tar exited with code 2"))
        for bucket, config, reason in damaged:
            url = self.latest(EXAMPLE, bucket=bucket)
            key = url.removeprefix(f"s3://{bucket}/")
            content = self.stand_in.content(bucket, key)
            self.stand_in.client.upload_fileobj(io.BytesIO(content[: len(content) // 2]), bucket, key)
            destination = RESTORED / f"damaged-{bucket}"
            self.check_failure(url, destination, reason, config=config)
            files = len(list(destination.glob("srv/example/data/[01][0-9]")))
            check(0 < files < 16, f"the damaged backup in {bucket} restored {files} of 16 files: this tests nothing")

    def permissions(self):
        """Check which S3 permissions the tool's requests need."""
        step("Checking the S3 permissions of the tool's requests")
        clients = Counter(request.client for request in self.stand_in.requests)
        check(set(clients) == {TOOL_KEY, TEST_KEY}, f"other clients than the tool and the test: {clients}")
        needed = Counter()
        for request in self.stand_in.requests:
            if request.client == TOOL_KEY:
                needed.update(request.permissions())
        # S3 has permissions for the bucket and permissions for its objects.
        bucket = f"arn:aws:s3:::{self.bucket}"
        expected = {bucket: {"s3:ListBucket"}, f"{bucket}/*": set(needed) - {"s3:ListBucket"}}
        policy = documented_permissions()
        check("s3:ListBucket" in needed and policy == expected, f"the tool needs {expected}, not {dict(policy)}")
        print(f"{clients[TOOL_KEY]} requests: {dict(needed)}")


def main():
    """Run the steps in order."""
    test = Test()
    test.first_backup()
    test.second_backup()
    test.retention()
    test.restores()
    test.archived_copy()
    test.missing_key()
    test.damaged_copies()
    test.permissions()


if __name__ == "__main__":
    try:
        main()
    except (ClientError, subprocess.SubprocessError) as err:
        sys.exit(f"FAIL: {err}")
