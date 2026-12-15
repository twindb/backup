"""Exercise the daily file pipeline with an in-memory S3 bucket."""

import os
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest
from botocore.exceptions import ClientError

from twindb_backup.backup import backup_files
from twindb_backup.configuration import TwinDBBackupConfig
from twindb_backup.exceptions import OperationError

HOST = "test_host-1"
SOURCE = "data_set-a"
MONDAY = "2026-11-02_23_59_59"


def key(interval, stamp=MONDAY, source=SOURCE, suffix="gz"):
    """Build an expected S3 key for one synthetic archive."""
    return f"{HOST}/{interval}/files/{source}-{stamp}.tar.{suffix}"


@pytest.fixture(name="bucket")
def fixture_bucket(tmp_path, monkeypatch):
    """Use real archives and consume each upload exactly once. Never contact S3."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("socket.gethostname", lambda: HOST)
    (tmp_path / SOURCE).mkdir()
    objects = set()
    events = []
    client = Mock(spec=["upload_fileobj", "head_object", "copy"])
    client.head_object.return_value = {"ResponseMetadata": {"HTTPStatusCode": 200}}

    def upload(stream, bucket, name, **kwargs):
        assert bucket == "test-bucket"
        assert stream.read()
        events.append(("upload", name))
        objects.add(name)

    def copy(source, bucket, name, **kwargs):
        assert source["Bucket"] == bucket == "test-bucket"
        assert source["Key"] in objects
        events.append(("copy", source["Key"], name, kwargs.get("ExtraArgs")))
        if name == state.fail:
            raise ClientError({"Error": {"Code": "AccessDenied"}}, "CopyObject")
        objects.add(name)

    def delete(uri):
        name = uri.removeprefix("s3://test-bucket/")
        events.append(("delete", name))
        if name == state.fail:
            raise ClientError({"Error": {"Code": "AccessDenied"}}, "DeleteObject")
        objects.remove(name)

    client.upload_fileobj.side_effect = upload
    client.copy.side_effect = copy

    def run(stamp=MONDAY, settings="", dirs=SOURCE, interval="daily", local=None):
        cfg = tmp_path / "backup.cfg"
        cfg.write_text(
            f"[source]\nbackup_dirs={dirs}\n[destination]\nbackup_destination=s3\n"
            "[s3]\nbucket=test-bucket\naws_access_key_id=test\naws_secret_access_key=test\n"
            "monthly_storage_class=DEEP_ARCHIVE\n" + settings
        )
        if local:
            cfg.write_text(cfg.read_text().replace("[destination]", f"[destination]\nkeep_local_path={local}"))
        config = TwinDBBackupConfig(cfg)
        with patch.dict(os.environ), patch("twindb_backup.destination.s3.S3.setup_s3_client", return_value=client):
            dst = config.destination()
            dst.list_files = Mock(
                side_effect=lambda prefix: sorted(
                    uri for name in objects if (uri := f"{dst.remote_path}/{name}").startswith(prefix)
                )
            )
            dst.delete = delete
            config.destination = lambda: dst
            with patch("twindb_backup.source.base_source.time", strftime=Mock(return_value=stamp)):
                backup_files(interval, config)
            return dst

    state = SimpleNamespace(run=run, client=client, objects=objects, events=events, fail=None)
    return state


def test_missed_sunday_and_first(bucket):
    """November 1 was Sunday. Monday fills both gaps and Tuesday adds only a daily."""
    bucket.run()
    assert bucket.events == [
        ("upload", key("daily")),
        ("copy", key("daily"), key("weekly"), None),
        ("copy", key("daily"), key("monthly"), {"StorageClass": "DEEP_ARCHIVE"}),
    ]
    tuesday = "2026-11-03_00_01_00"
    bucket.events.clear()
    bucket.run(tuesday)
    assert bucket.events == [("upload", key("daily", tuesday))]


def test_week_across_new_year(bucket):
    """Friday belongs to the prior Sunday's week, but a new month."""
    sunday = "2026-12-27_00_00_00"
    friday = "2027-01-01_12_00_00"
    bucket.objects.update([key("weekly", sunday, suffix="bz.gpg"), key("monthly", sunday)])
    bucket.run(friday)
    assert bucket.events == [
        ("upload", key("daily", friday)),
        ("copy", key("daily", friday), key("monthly", friday), {"StorageClass": "DEEP_ARCHIVE"}),
    ]
    bucket.events.clear()
    next_sunday = "2027-01-03_00_00_00"
    bucket.run(next_sunday)
    assert bucket.events == [
        ("upload", key("daily", next_sunday)),
        ("copy", key("daily", next_sunday), key("weekly", next_sunday), None),
    ]


def test_sources_without_monthly(bucket, tmp_path):
    """Match overlapping sources exactly and skip the disabled monthly interval."""
    sibling = SOURCE + "-logs"
    (tmp_path / sibling).mkdir()
    unrelated = {
        key("weekly", source=SOURCE + "-other"),
        key("weekly").replace(HOST, HOST + "-b"),
        key("weekly", "2026-11-31_00_00_00"),
        key("weekly") + ".partial",
        key("daily", source=SOURCE + "_old"),
    }
    bucket.objects.update(unrelated | {key("weekly", source=sibling)})
    dst = bucket.run(
        settings="weekly_storage_class=STANDARD_IA\n[intervals]\nrun_monthly=no\n"
        "[retention]\nweekly_copies=1\ndaily_copies=0\n",
        dirs=f"{SOURCE} {sibling}",
    )
    assert bucket.events == [
        ("upload", key("daily")),
        ("copy", key("daily"), key("weekly"), {"StorageClass": "STANDARD_IA"}),
        ("delete", key("daily")),
        ("upload", key("daily", source=sibling)),
        ("delete", key("daily", source=sibling)),
    ]
    assert bucket.objects == unrelated | {key("weekly"), key("weekly", source=sibling)}
    assert all("/monthly/" not in args[0][0] for args in dst.list_files.call_args_list)


@pytest.mark.parametrize("failed, succeeded", [("monthly", "weekly"), ("weekly", "monthly")])
def test_retry_only_failed_interval(bucket, failed, succeeded):
    """Keep the successful copy and retry only the missing interval."""
    older = "2026-10-31_23_59_59"
    settings = "[retention]\ndaily_copies=0\nweekly_copies=1\nmonthly_copies=1\n"
    bucket.objects.update([key("weekly", older), key("monthly", older)])
    bucket.fail = key(failed)
    with pytest.raises(OperationError, match="AccessDenied"):
        bucket.run(settings=settings)
    assert bucket.objects == {key("daily"), key(succeeded), key(failed, older)}
    assert [e for e in bucket.events if e[0] == "delete"] == [("delete", key(succeeded, older))]
    bucket.events.clear()
    bucket.fail = None
    retry = "2026-11-03_01_02_03"
    bucket.run(retry, settings)
    assert [e[2] for e in bucket.events if e[0] == "copy"] == [key(failed, retry)]
    assert bucket.objects == {key(succeeded), key(failed, retry)}


def test_encrypted_retention(bucket, gpg_config, tmp_path):
    """Apply remote limits without pruning local siblings or local weeklies."""
    old = "2026-10-25_00_00_00"
    local = tmp_path / "local"
    other = local / key("daily", old, source=SOURCE + "-other")
    other.parent.mkdir(parents=True)
    other.touch()
    prior = local / key("daily", old)
    prior.touch()
    weekly = local / key("weekly", old)
    weekly.parent.mkdir(parents=True)
    weekly.touch()
    bucket.objects.update([key("weekly", old), key("monthly", old)])
    bucket.run(
        settings=f"[gpg]\nrecipient={gpg_config.recipient}\nkeyring={gpg_config.keyring}\n"
        "[compression]\nprogram=bzip2\n[retention]\nweekly_copies=0\nmonthly_copies=all\ndaily_copies=0\n"
        "[retention_local]\ndaily_copies=1\nweekly_copies=0\n",
        local=local,
    )
    daily, week, month = [key(interval, suffix="bz.gpg") for interval in ("daily", "weekly", "monthly")]
    assert bucket.events == [
        ("upload", daily),
        ("copy", daily, week, None),
        ("delete", key("weekly", old)),
        ("delete", week),
        ("copy", daily, month, {"StorageClass": "DEEP_ARCHIVE"}),
        ("delete", daily),
    ]
    assert bucket.objects == {key("monthly", old), month}
    assert {p for p in local.rglob("*") if p.is_file()} == {local / daily, other, weekly}


@pytest.mark.parametrize("interval", ["hourly", "weekly", "monthly", "yearly"])
def test_explicit_job_uploads(bucket, interval):
    """Keep explicit jobs available for archives outside the daily pipeline."""
    bucket.run(interval=interval)
    assert bucket.events == [("upload", key(interval))]


def test_failed_upload(bucket):
    """Never use an unverified daily upload as a copy source."""
    bucket.client.head_object.return_value = {}
    with pytest.raises(OperationError):
        bucket.run()
    assert bucket.events == [("upload", key("daily"))]


def test_retry_failed_delete(bucket):
    """A failed weekly prune must not block monthly or force a second copy on retry."""
    settings = "[retention]\ndaily_copies=0\nweekly_copies=1\n"
    older = key("weekly", "2026-10-25_00_00_00")
    bucket.objects.add(older)
    bucket.fail = older
    with pytest.raises(OperationError, match="weekly.*AccessDenied"):
        bucket.run(settings=settings)
    assert bucket.objects == {older, key("daily"), key("weekly"), key("monthly")}
    assert [e for e in bucket.events if e[0] == "delete"] == [("delete", older)]

    bucket.fail = None
    bucket.events.clear()
    retry = "2026-11-03_00_00_00"
    bucket.run(retry, settings)
    assert bucket.events == [
        ("upload", key("daily", retry)),
        ("delete", older),
        ("delete", key("daily")),
        ("delete", key("daily", retry)),
    ]
    assert bucket.objects == {key("weekly"), key("monthly")}
