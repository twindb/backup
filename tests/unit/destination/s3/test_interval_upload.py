"""Check interval selection and metadata-only validation on streaming S3 uploads."""

import os
from io import BytesIO
from unittest.mock import Mock, patch

import pytest
from botocore.stub import ANY, Stubber

from twindb_backup.configuration import TwinDBBackupConfig
from twindb_backup.configuration.exceptions import ConfigurationError
from twindb_backup.destination.exceptions import S3DestinationError

SETTINGS = (
    "[destination]\nbackup_destination=s3\n"
    "[s3]\nbucket=test-bucket\naws_access_key_id=test\naws_secret_access_key=test\n"
)
OK = {"ResponseMetadata": {"HTTPStatusCode": 200}}


@pytest.fixture(name="destination")
def configured_destination(tmp_path):
    """Read a monthly storage override and isolate the synthetic environment."""
    cfg = tmp_path / "backup.cfg"
    cfg.write_text(SETTINGS + "monthly_storage_class=DEEP_ARCHIVE\n")
    with patch.dict(os.environ):
        yield TwinDBBackupConfig(cfg).destination()


@pytest.mark.parametrize(
    "key, storage_class",
    [
        ("host/monthly/files/data.tar.gz.gpg", "DEEP_ARCHIVE"),
        ("host/monthly/mysql/mysql.xbstream.gz", "DEEP_ARCHIVE"),
        ("host/daily/files/monthly.tar.gz", None),
        ("monthly/weekly/files/data.tar.gz", None),
        ("host/binlog/mysql.0001.gz", None),
    ],
)
def test_stream_upload(destination, key, storage_class):
    """Check the managed transfer options and the resulting PUT and HEAD."""
    client = destination.s3_client
    transfer = destination.get_transfer_config()
    destination.get_transfer_config = Mock(return_value=transfer)
    client.upload_fileobj = Mock(wraps=client.upload_fileobj)
    stream = BytesIO(b"backup")
    target = {"Bucket": destination.bucket, "Key": key}
    params = dict(target, Body=ANY, ChecksumAlgorithm=ANY)
    options = {"Config": transfer}
    if storage_class:
        params["StorageClass"] = storage_class
        options["ExtraArgs"] = {"StorageClass": storage_class}

    with Stubber(client) as stub:
        stub.add_response("put_object", OK, params)
        stub.add_response("head_object", OK, target)
        destination.save(stream, key)
        stub.assert_no_pending_responses()

    client.upload_fileobj.assert_called_once_with(stream, destination.bucket, key, **options)


def test_status_stays_readable(destination):
    """Write status without a storage override and read it back immediately."""
    target = {"Bucket": destination.bucket, "Key": "host/mysql.status"}
    with Stubber(destination.s3_client) as stub:
        stub.add_response("put_object", OK, dict(target, Body=b"status"))
        stub.add_response("get_object", {"Body": BytesIO(b"status")}, target)
        destination.write(b"status", target["Key"])
        assert destination.read(target["Key"]) == b"status"
        stub.assert_no_pending_responses()


@pytest.mark.parametrize("response", [None, {}, {"ResponseMetadata": {"HTTPStatusCode": 500}}])
def test_bad_head_fails_upload(destination, response):
    """Reject failed requests, missing metadata and unsuccessful status codes."""
    client = destination.s3_client
    client.upload_fileobj = Mock()
    with Stubber(client) as stub, pytest.raises(S3DestinationError):
        if response is None:
            stub.add_client_error("head_object", service_error_code="404", http_status_code=404)
        else:
            stub.add_response("head_object", response)
        destination.save(BytesIO(b"backup"), "host/monthly/files/data.tar.gz")


@pytest.mark.parametrize("option", ["montly_storage_class=GLACIER", "daily_storage_class="])
def test_invalid_storage_option(tmp_path, option):
    """Report misspelled interval settings and empty class names."""
    cfg = tmp_path / "backup.cfg"
    cfg.write_text(SETTINGS + option)
    with pytest.raises(ConfigurationError, match=option.split("=")[0]):
        TwinDBBackupConfig(cfg).destination()


@pytest.mark.parametrize("large", [False, True])
def test_managed_copy(destination, large):
    """Exercise boto3's actual request selection without allocating an archive."""
    transfer = destination.get_transfer_config()
    transfer.use_threads = False  # deterministic request order
    destination.get_transfer_config = Mock(return_value=transfer)
    source = {"Bucket": destination.bucket, "Key": "host/daily/files/data-2026-11-02_01_02_03.tar.gz"}
    target = dict(source, Key=source["Key"].replace("/daily/", "/monthly/"))
    size = 6 * 1024**3 if large else 42
    with Stubber(destination.s3_client) as stub:
        stub.add_response("head_object", {"ContentLength": size}, source)
        if large:
            stub.add_response(
                "create_multipart_upload", {"UploadId": "upload"}, dict(target, StorageClass="DEEP_ARCHIVE")
            )
            upload = dict(target, UploadId="upload")
            parts = []
            chunk = transfer.multipart_chunksize
            for number, start in enumerate(range(0, size, chunk), 1):
                part = {"ETag": str(number)}
                parts.append(dict(part, PartNumber=number))
                stub.add_response(
                    "upload_part_copy",
                    {"CopyPartResult": part},
                    dict(
                        upload,
                        CopySource=source,
                        PartNumber=number,
                        CopySourceRange=f"bytes={start}-{min(start + chunk, size) - 1}",
                    ),
                )
            stub.add_response("complete_multipart_upload", OK, dict(upload, MultipartUpload={"Parts": parts}))
        else:
            stub.add_response("copy_object", OK, dict(target, CopySource=source, StorageClass="DEEP_ARCHIVE"))
        assert destination.copy_file(source["Key"], "monthly") == f"{destination.remote_path}/{target['Key']}"
        stub.assert_no_pending_responses()
