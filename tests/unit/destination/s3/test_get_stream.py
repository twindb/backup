"""S3 restores must stream to a real pipe, including with the default forkserver."""

import fcntl
import gzip
import os
import shutil
import subprocess  # nosec B404 - run only GnuPG tools with fixed arguments and no shell
import tarfile
import tracemalloc
from io import BytesIO
from threading import Thread
from types import SimpleNamespace
from unittest.mock import Mock, patch

import psutil
import pytest
from botocore.exceptions import ClientError
from botocore.stub import Stubber
from click.testing import CliRunner
from s3transfer.exceptions import RetriesExceededError

from twindb_backup import LOG
from twindb_backup.cli import main
from twindb_backup.destination.exceptions import S3DestinationError
from twindb_backup.destination.s3 import S3
from twindb_backup.modifiers.exceptions import ModifierException
from twindb_backup.restore import restore_from_file

# A leaked writer can block read() forever. A stuck join can also outlive a
# signal-based timeout, so use pytest-timeout's independent watchdog.
pytestmark = pytest.mark.timeout(10, method="thread")

COPY = SimpleNamespace(key="host/daily/files/backup.tar.gz")
PAYLOAD = bytes(range(256)) * 8192


@pytest.fixture(name="destination")
def isolated_destination(request):
    """Restore the environment after the S3 fixture sets synthetic credentials."""
    with patch.dict(os.environ):
        yield request.getfixturevalue("s3")


def test_stream_bytes_and_eof(destination):
    """Stream more than the pipe can hold and check EOF and descriptor cleanup."""

    def download(bucket, key, output, **_kwargs):
        assert (bucket, key) == (destination.bucket, COPY.key)
        output.write(PAYLOAD)

    destination.s3_client.download_fileobj = Mock(side_effect=download)
    stream = destination.get_stream(COPY)
    destination.s3_client.download_fileobj.assert_not_called()

    with stream as read_fd:
        assert isinstance(read_fd, int)
        assert len(PAYLOAD) > fcntl.fcntl(read_fd, fcntl.F_GETPIPE_SZ)
        with os.fdopen(read_fd, "rb", closefd=False) as reader:
            assert reader.read() == PAYLOAD
            assert reader.read(1) == b""

    destination.s3_client.download_fileobj.assert_called_once()
    assert destination.s3_client.download_fileobj.call_args.args[2].closed
    with pytest.raises(OSError):
        os.fstat(read_fd)


def test_worker_start_failure(destination, monkeypatch):
    """A worker that never starts owns neither end and must not be joined."""
    descriptors = os.pipe()
    monkeypatch.setattr(os, "pipe", lambda: descriptors)
    failure = RuntimeError("cannot start worker")
    with patch.object(Thread, "start", side_effect=failure), patch.object(Thread, "join") as join:
        with pytest.raises(RuntimeError) as caught:
            with destination.get_stream(COPY):
                pytest.fail("stream opened without a worker")

    assert caught.value is failure
    join.assert_not_called()
    for descriptor in descriptors:
        with pytest.raises(OSError):
            os.fstat(descriptor)


@pytest.fixture(name="backoff")
def retry_wait():
    """Record retry delays without sleeping."""
    with patch("twindb_backup.destination.s3.Event") as event:
        event.return_value.wait.return_value = False
        yield event.return_value.wait


def test_retries_before_output(destination, backoff):
    """A transient error before the first write can be retried safely."""
    failure = ClientError({"Error": {"Code": "SlowDown"}}, "GetObject")

    def download(_bucket, _key, output, **_kwargs):
        if download_fileobj.call_count == 1:
            raise failure
        output.write(b"recovered")

    download_fileobj = destination.s3_client.download_fileobj = Mock(side_effect=download)
    with destination.get_stream(COPY) as read_fd:
        with os.fdopen(read_fd, "rb", closefd=False) as reader:
            assert reader.read() == b"recovered"

    assert download_fileobj.call_count == 2
    backoff.assert_called_once_with(2)


def test_exhausted_retries(destination, backoff, caplog):
    """EOF after the final failure must be followed by a context exit error."""
    failure = ClientError({"Error": {"Code": "SlowDown"}}, "GetObject")
    destination.s3_client.download_fileobj = Mock(side_effect=failure)
    with pytest.raises(S3DestinationError) as caught:
        with destination.get_stream(COPY) as read_fd:
            assert os.read(read_fd, 1) == b""

    assert caught.value.__cause__ is failure
    assert destination.s3_client.download_fileobj.call_count == 10
    assert backoff.call_count == 9
    assert "Successfully streamed" not in caplog.text


def test_no_retry_after_output(destination, backoff):
    """A failed download must leave exactly one prefix in the pipe."""
    failure = ClientError({"Error": {"Code": "SlowDown"}}, "GetObject")

    def download(_bucket, _key, output, **_kwargs):
        output.write(b"prefix")
        raise failure

    destination.s3_client.download_fileobj = Mock(side_effect=download)
    with pytest.raises(S3DestinationError) as caught:
        with destination.get_stream(COPY) as read_fd:
            with os.fdopen(read_fd, "rb", closefd=False) as reader:
                assert reader.read() == b"prefix"

    assert caught.value.__cause__ is failure
    destination.s3_client.download_fileobj.assert_called_once()
    backoff.assert_not_called()


def test_no_sdk_replay(destination):
    """Exercise boto3's single-part transfer with a mid-response timeout."""
    failure = TimeoutError("read interrupted")
    body = Mock()
    body.read.side_effect = [b"prefix", failure]
    with Stubber(destination.s3_client) as stub:
        stub.add_response("head_object", {"ContentLength": 12})
        stub.add_response("get_object", {"Body": body})
        stub.add_response("get_object", {"Body": BytesIO(b"prefixsuffix")})
        with pytest.raises(S3DestinationError) as caught:
            with destination.get_stream(COPY) as read_fd:
                with os.fdopen(read_fd, "rb", closefd=False) as reader:
                    assert reader.read() == b"prefix"

    assert isinstance(caught.value.__cause__, RetriesExceededError)
    assert caught.value.__cause__.last_exception is failure


@pytest.mark.parametrize("consumer_raises", [False, True])
def test_blocked_writer(destination, consumer_raises, caplog):
    """Release a blocked writer on both normal and exceptional early exit."""

    def download(_bucket, _key, output, **_kwargs):
        output.write(PAYLOAD)

    destination.s3_client.download_fileobj = Mock(side_effect=download)
    failure = ValueError("consumer failed")

    def consume():
        with destination.get_stream(COPY) as read_fd:
            # The writer started, but the rest cannot fit until we read more.
            assert os.read(read_fd, 1) == PAYLOAD[:1]
            if consumer_raises:
                raise failure

    if consumer_raises:
        with pytest.raises(ValueError) as caught:
            consume()
        assert caught.value is failure
    else:
        consume()

    assert destination.s3_client.download_fileobj.call_args.args[2].closed
    assert "Successfully streamed" not in caplog.text


def test_late_restore_failure(destination, tmp_path, caplog):
    """Even when tar succeeds, a late download error must prevent success reporting."""
    failure = OSError("failed after last chunk")

    def download(_bucket, _key, output, **_kwargs):
        output.write(gzip.compress(bytes(10240)))  # A complete, empty tar archive.
        raise failure

    destination.s3_client.download_fileobj = Mock(side_effect=download)
    config = SimpleNamespace(keep_local_path=None, destination=lambda: destination, gpg=None, exporter=Mock())
    with pytest.raises(S3DestinationError) as caught:
        restore_from_file(config, COPY, str(tmp_path))

    assert caught.value.__cause__ is failure
    assert "Successfully restored" not in caplog.text
    config.exporter.export.assert_not_called()


@pytest.fixture(name="encrypt_backup")
def fixture_encrypt_backup(destination, tmp_path, gpg_config):
    """Serve a GPG-encrypted payload from stubbed S3 using a disposable key."""
    ciphertext = tmp_path / "data.gpg"

    def download(_bucket, _key, output, **_kwargs):
        with ciphertext.open("rb") as source:
            shutil.copyfileobj(source, output, length=65536)

    def encrypt(data):
        subprocess.run(  # nosec B603 - local fixture in a disposable GnuPG home
            [
                shutil.which("gpg"),
                "--batch",
                "--recipient",
                gpg_config.recipient,
                "--output",
                str(ciphertext),
                "--encrypt",
            ],
            input=data,
            check=True,
        )
        return SimpleNamespace(keep_local_path=None, destination=lambda: destination, gpg=gpg_config, exporter=Mock())

    destination.s3_client.download_fileobj = download
    return encrypt


def test_restore_no_secret_keyring(encrypt_backup, tmp_path):
    """GPG can decrypt with the private key in GNUPGHOME alone."""
    archive = BytesIO()
    with tarfile.open(fileobj=archive, mode="w:gz") as tar:
        member = tarfile.TarInfo("data.bin")
        member.size = len(PAYLOAD)
        tar.addfile(member, BytesIO(PAYLOAD))

    config = encrypt_backup(archive.getvalue())
    output = tmp_path / "out"
    restore_from_file(config, COPY, str(output))
    assert (output / "data.bin").read_bytes() == PAYLOAD


@pytest.fixture(name="encrypted_restore")
def fixture_encrypted_restore(encrypt_backup):
    """Encrypt enough invalid tar data to fill both pipes after tar rejects the header."""
    return encrypt_backup(b"invalid archive" + os.urandom(4 * 1024**2))


def test_missing_tar(encrypted_restore, tmp_path, monkeypatch, caplog):
    """A tar launch error must reap GPG before joining the blocked S3 writer."""
    (tmp_path / "gpg").symlink_to(shutil.which("gpg"))
    monkeypatch.setenv("PATH", str(tmp_path))
    with pytest.raises(SystemExit) as caught:
        restore_from_file(encrypted_restore, COPY, str(tmp_path / "out"))

    assert caught.value.code == 1
    assert "Failed to decompress" in caplog.text
    assert "Successfully restored" not in caplog.text
    encrypted_restore.exporter.export.assert_not_called()
    assert not any(child.name() == "gpg" for child in psutil.Process().children())


@pytest.mark.parametrize("corrupt", [False, True])
def test_tar_rejection(encrypted_restore, tmp_path, caplog, corrupt):
    """Discard unread GPG output in bounded space and still check the final GPG status."""
    if corrupt:
        with (tmp_path / "data.gpg").open("r+b") as ciphertext:
            ciphertext.truncate(os.fstat(ciphertext.fileno()).st_size - 16)

    tracing = tracemalloc.is_tracing()
    if not tracing:
        tracemalloc.start()
    baseline, _ = tracemalloc.get_traced_memory()
    tracemalloc.reset_peak()
    try:
        if corrupt:
            with pytest.raises(ModifierException, match="gpg"):
                restore_from_file(encrypted_restore, COPY, str(tmp_path / "out"))
        else:
            restore_from_file(encrypted_restore, COPY, str(tmp_path / "out"))
        _, peak = tracemalloc.get_traced_memory()
    finally:
        if not tracing:
            tracemalloc.stop()

    assert "exited with code" in caplog.text
    assert "Successfully restored" not in caplog.text
    encrypted_restore.exporter.export.assert_not_called()
    assert peak - baseline < 2 * 1024**2


@pytest.mark.parametrize("encrypted", [False, True])
def test_archived_cli(destination, backoff, tmp_path, request, encrypted):
    """An empty pipe can fail tar and GPG. The CLI must explain the S3 error."""
    key = "host/monthly/files/data.tar.gz" + (".gpg" if encrypted else "")
    cfg = tmp_path / "backup.cfg"
    settings = (
        "[destination]\nbackup_destination=s3\n"
        "[s3]\nbucket=test-bucket\naws_access_key_id=test\naws_secret_access_key=test\n"
    )
    if encrypted:
        gpg_config = request.getfixturevalue("gpg_config")
        settings += f"[gpg]\nkeyring={gpg_config.keyring}\nrecipient={gpg_config.recipient}\n"
    cfg.write_text(settings)
    args = ["--config", str(cfg), "restore", "file", key, "--dst", str(tmp_path / "out")]
    target = {"Bucket": destination.bucket, "Key": key}
    with Stubber(destination.s3_client) as stub:
        stub.add_response("head_object", {"ContentLength": 42, "StorageClass": "DEEP_ARCHIVE"}, target)
        stub.add_client_error("get_object", "InvalidObjectState", http_status_code=403, expected_params=target)
        with patch.object(S3, "setup_s3_client", return_value=destination.s3_client), patch.object(LOG, "handlers"):
            result = CliRunner().invoke(main, args)
        stub.assert_no_pending_responses()

    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)
    assert f"s3://test-bucket/{key}" in result.output
    assert "request a glacier restore" in result.output.lower()
    assert "wait for completion" in result.output.lower()
    assert "retry" in result.output.lower()
    assert "Successfully restored" not in result.output
    backoff.assert_not_called()


def test_retrieved_archive_streams(destination, backoff):
    """The storage class remains DEEP_ARCHIVE even when a temporary copy is available."""
    target = {"Bucket": destination.bucket, "Key": COPY.key}
    metadata = {"ContentLength": 4, "StorageClass": "DEEP_ARCHIVE", "Restore": 'ongoing-request="false"'}
    with Stubber(destination.s3_client) as stub:
        stub.add_response("head_object", metadata, target)
        stub.add_response("get_object", {"Body": BytesIO(b"data")}, target)
        with destination.get_stream(COPY) as read_fd:
            assert os.read(read_fd, 4) == b"data"
        stub.assert_no_pending_responses()
    backoff.assert_not_called()


def test_access_denied(destination, backoff):
    """Preserve ordinary permission failures and their retry behavior."""
    failure = ClientError({"Error": {"Code": "AccessDenied"}}, "GetObject")
    destination.s3_client.download_fileobj = Mock(side_effect=failure)
    with pytest.raises(S3DestinationError) as caught:
        with destination.get_stream(COPY) as read_fd:
            assert os.read(read_fd, 1) == b""
    assert caught.value.__cause__ is failure
    assert "AccessDenied" in str(caught.value)
    assert "Glacier" not in str(caught.value)
    assert backoff.call_count == 9
