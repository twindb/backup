"""S3 restores must stream to a real pipe, including with the default forkserver."""

import fcntl
import gzip
import os
from io import BytesIO
from threading import Thread
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest
from botocore.exceptions import ClientError
from botocore.stub import Stubber
from s3transfer.exceptions import RetriesExceededError

from twindb_backup.destination.exceptions import S3DestinationError
from twindb_backup.restore import restore_from_file

# A leaked writer can block read() forever. A stuck join can also outlive a
# signal-based timeout, so use pytest-timeout's independent watchdog.
pytestmark = pytest.mark.timeout(10, method="thread")

COPY = SimpleNamespace(key="host/daily/files/backup.tar.gz")
PAYLOAD = bytes(range(256)) * 8192


def test_stream_bytes_and_eof(s3):
    def download(bucket, key, output, **kwargs):
        assert (bucket, key) == (s3.bucket, COPY.key)
        output.write(PAYLOAD)

    s3.s3_client.download_fileobj = Mock(side_effect=download)
    stream = s3.get_stream(COPY)
    s3.s3_client.download_fileobj.assert_not_called()

    with stream as fd:
        assert isinstance(fd, int)
        assert len(PAYLOAD) > fcntl.fcntl(fd, fcntl.F_GETPIPE_SZ)
        with os.fdopen(fd, "rb", closefd=False) as reader:
            assert reader.read() == PAYLOAD
            assert reader.read(1) == b""

    s3.s3_client.download_fileobj.assert_called_once()
    assert s3.s3_client.download_fileobj.call_args.args[2].closed
    with pytest.raises(OSError):
        os.fstat(fd)


def test_start_failure_closes_both_descriptors(s3, monkeypatch):
    descriptors = os.pipe()
    monkeypatch.setattr(os, "pipe", lambda: descriptors)
    failure = RuntimeError("cannot start worker")
    with patch.object(Thread, "start", side_effect=failure), patch.object(Thread, "join") as join:
        with pytest.raises(RuntimeError) as caught:
            with s3.get_stream(COPY):
                pytest.fail("stream opened without a worker")

    assert caught.value is failure
    join.assert_not_called()
    for fd in descriptors:
        with pytest.raises(OSError):
            os.fstat(fd)


@pytest.fixture
def backoff():
    with patch("twindb_backup.destination.s3.Event") as event:
        event.return_value.wait.return_value = False
        yield event.return_value.wait


def test_retries_before_output(s3, backoff):
    failure = ClientError({"Error": {"Code": "SlowDown"}}, "GetObject")

    def download(bucket, key, output, **kwargs):
        if download_fileobj.call_count == 1:
            raise failure
        output.write(b"recovered")

    download_fileobj = s3.s3_client.download_fileobj = Mock(side_effect=download)
    with s3.get_stream(COPY) as fd:
        with os.fdopen(fd, "rb", closefd=False) as reader:
            assert reader.read() == b"recovered"

    assert download_fileobj.call_count == 2
    backoff.assert_called_once_with(2)


def test_exhausted_retries_fail_after_eof(s3, backoff, caplog):
    failure = ClientError({"Error": {"Code": "SlowDown"}}, "GetObject")
    s3.s3_client.download_fileobj = Mock(side_effect=failure)
    with pytest.raises(S3DestinationError) as caught:
        with s3.get_stream(COPY) as fd:
            assert os.read(fd, 1) == b""

    assert caught.value.__cause__ is failure
    assert s3.s3_client.download_fileobj.call_count == 10
    assert backoff.call_count == 9
    assert "Successfully streamed" not in caplog.text


def test_never_retries_after_output(s3, backoff):
    failure = ClientError({"Error": {"Code": "SlowDown"}}, "GetObject")

    def download(bucket, key, output, **kwargs):
        output.write(b"prefix")
        raise failure

    s3.s3_client.download_fileobj = Mock(side_effect=download)
    with pytest.raises(S3DestinationError) as caught:
        with s3.get_stream(COPY) as fd:
            with os.fdopen(fd, "rb", closefd=False) as reader:
                assert reader.read() == b"prefix"

    assert caught.value.__cause__ is failure
    s3.s3_client.download_fileobj.assert_called_once()
    backoff.assert_not_called()


def test_boto3_cannot_replay_partial_response(s3):
    # A single-part transfer can retry a streaming read from offset zero
    # inside download_fileobj, before our own retry loop sees the failure.
    failure = TimeoutError("read interrupted")
    body = Mock()
    body.read.side_effect = [b"prefix", failure]
    with Stubber(s3.s3_client) as stub:
        stub.add_response("head_object", {"ContentLength": 12})
        stub.add_response("get_object", {"Body": body})
        stub.add_response("get_object", {"Body": BytesIO(b"prefixsuffix")})
        with pytest.raises(S3DestinationError) as caught:
            with s3.get_stream(COPY) as fd:
                with os.fdopen(fd, "rb", closefd=False) as reader:
                    assert reader.read() == b"prefix"

    assert isinstance(caught.value.__cause__, RetriesExceededError)
    assert caught.value.__cause__.last_exception is failure


@pytest.mark.parametrize("consumer_raises", [False, True])
def test_close_reader_before_joining_blocked_writer(s3, consumer_raises, caplog):
    def download(bucket, key, output, **kwargs):
        output.write(PAYLOAD)

    s3.s3_client.download_fileobj = Mock(side_effect=download)
    failure = ValueError("consumer failed")

    def consume():
        with s3.get_stream(COPY) as fd:
            # The writer started, but the rest cannot fit until we read more.
            assert os.read(fd, 1) == PAYLOAD[:1]
            if consumer_raises:
                raise failure

    if consumer_raises:
        with pytest.raises(ValueError) as caught:
            consume()
        assert caught.value is failure
    else:
        consume()

    assert s3.s3_client.download_fileobj.call_args.args[2].closed
    assert "Successfully streamed" not in caplog.text


def test_restore_does_not_report_success_before_stream_exit(s3, tmp_path, caplog):
    failure = OSError("failed after last chunk")

    def download(bucket, key, output, **kwargs):
        output.write(gzip.compress(bytes(10240)))  # A complete, empty tar archive.
        raise failure

    s3.s3_client.download_fileobj = Mock(side_effect=download)
    config = SimpleNamespace(keep_local_path=None, destination=lambda: s3, gpg=None, exporter=Mock())
    with pytest.raises(S3DestinationError) as caught:
        restore_from_file(config, COPY, str(tmp_path))

    assert caught.value.__cause__ is failure
    assert "Successfully restored" not in caplog.text
    config.exporter.export.assert_not_called()
