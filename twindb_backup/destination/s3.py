# -*- coding: utf-8 -*-
"""
Module for S3 destination.
"""

import os
import re
import socket
import time
from contextlib import contextmanager
from io import FileIO
from threading import Event, Thread
from urllib.parse import urlparse

import boto3
from boto3.s3.transfer import TransferConfig
from botocore.client import Config
from botocore.exceptions import BotoCoreError, ClientError
from s3transfer.exceptions import RetriesExceededError

from twindb_backup import LOG
from twindb_backup.destination.base_destination import BaseDestination
from twindb_backup.destination.exceptions import FileNotFound, S3DestinationError
from twindb_backup.exceptions import OperationError
from twindb_backup.modifiers.exceptions import ModifierException

S3_CONNECT_TIMEOUT = 60
S3_READ_TIMEOUT = 600

# The transfer size threshold for which multipart uploads to S3/Ceph RGW will
# automatically be triggered
S3_UPLOAD_CHUNK_SIZE_BYTES = 256 * 1024**2

# The maximum number of threads that will be making requests to perform a
# transfer.
S3_UPLOAD_CONCURRENCY = 4

# The maximum amount of read parts that can be queued in memory to be written
# for a download. The size of each of these read parts is at most the size of
# ``S3_UPLOAD_IO_CHUNKS_SIZE_BYTES``.
S3_UPLOAD_IO_QUEUE_SIZE = 200

# The max size of each chunk in the io queue.
S3_UPLOAD_IO_CHUNKS_SIZE_BYTES = 256 * 1024

AWS_DEFAULT_REGION = "us-east-1"


def _is_archived(error):
    """Check the S3 error code, since other failures also return HTTP 403."""
    return isinstance(error, ClientError) and error.response.get("Error", {}).get("Code") == "InvalidObjectState"


class _ReaderClosed(BrokenPipeError):
    """The restore consumer stopped reading from our pipe."""


class _DownloadPipe(FileIO):
    """Write each boto3 chunk in full and remember when retrying becomes unsafe."""

    started = False

    def write(self, data):
        pending = memoryview(data)
        while pending:
            try:
                written = super().write(pending)
            except BrokenPipeError as err:
                raise _ReaderClosed from err
            self.started = True
            pending = pending[written:]
        return len(data)


class S3FileAccess(object):  # pylint: disable=too-few-public-methods
    """Access modes for S3 files"""

    public_read = "public-read"
    private = "private"


class S3(BaseDestination):
    """
    S3 destination class.

    :param kwargs: Keyword arguments.

    * **bucket** - S3 bucket name.
    * **aws_access_key_id** - AWS key id.
    * **aws_secret_access_key** - AWS secret key.
    * **aws_default_region** - AWS default region.
    * **storage_classes** - optional mapping from interval to S3 storage class.
    * **hostname** - Hostname of a host where a backup is taken from.
    """

    def __init__(self, **kwargs):

        self._bucket = kwargs.get("bucket")
        self._storage_classes = kwargs.get("storage_classes", {})
        self._hostname = kwargs.get("hostname", socket.gethostname())

        self.remote_path = "s3://{bucket}".format(bucket=self._bucket)
        super(S3, self).__init__(self.remote_path)

        os.environ["AWS_ACCESS_KEY_ID"] = kwargs.get("aws_access_key_id")
        os.environ["AWS_SECRET_ACCESS_KEY"] = kwargs.get("aws_secret_access_key")
        os.environ["AWS_DEFAULT_REGION"] = kwargs.get("aws_default_region", AWS_DEFAULT_REGION)

        # Setup an authenticated S3 client that we will use throughout
        self.s3_client = self.setup_s3_client()

    @property
    def bucket(self):
        """S3 bucket name."""
        return self._bucket

    def storage_class_for(self, interval):
        """Return the configured class for an interval, or None for the S3 default."""
        return self._storage_classes.get(interval)

    def create_bucket(self):
        """Creates the bucket in s3 that will store the backups.

        :raise S3DestinationError: if failed to create the bucket.
        """
        bucket_exists = True

        try:
            self.s3_client.head_bucket(Bucket=self._bucket)
        except ClientError as err:
            # We come here meaning we did not find the bucket
            if err.response["ResponseMetadata"]["HTTPStatusCode"] == 404:
                bucket_exists = False
            else:
                raise

        if not bucket_exists:
            LOG.info("Created bucket %s", self._bucket)
            response = self.s3_client.create_bucket(Bucket=self._bucket)
            self.validate_client_response(response)

        return True

    def delete(self, path):
        """Deletes an S3 object.

        :param path: Key of S3 object.
        :type path: str
        :raise S3DestinationError: if failed to delete object.
        """
        key = path.replace("s3://%s/" % self._bucket, "") if path.startswith("s3://") else path

        s3client = boto3.resource("s3")
        bucket = s3client.Bucket(self._bucket)

        s3obj = s3client.Object(bucket.name, key)
        LOG.debug("deleting s3://%s/%s", bucket.name, key)

        return s3obj.delete()

    def delete_all_objects(self):
        """
        Delete all objects from S3 bucket.

        :raise S3DestinationError: if failed to delete objects from the bucket.
        """
        paginator = self.s3_client.get_paginator("list_objects")
        response = paginator.paginate(Bucket=self._bucket)

        for item in response.search("Contents"):
            if not item:
                continue

            self.s3_client.delete_object(Bucket=self._bucket, Key=item["Key"])

        return True

    def delete_bucket(self, force=False):
        """Delete the bucket in s3 that was storing the backups.

        :param force: If the bucket is non-empty then delete the objects
            before deleting the bucket.
        :type force: bool
        :raise S3DestinationError: if failed to delete the bucket.
        """
        bucket_exists = True

        try:
            self.s3_client.head_bucket(Bucket=self._bucket)
        except ClientError as err:
            # We come here meaning we did not find the bucket
            if err.response["ResponseMetadata"]["HTTPStatusCode"] == 404:
                bucket_exists = False
            else:
                raise

        if bucket_exists:
            LOG.info("Deleting bucket %s", self._bucket)

            if force:
                LOG.info("Deleting the objects in the bucket %s", self._bucket)
                self.delete_all_objects()

            response = self.s3_client.delete_bucket(Bucket=self._bucket)
            self.validate_client_response(response)

            LOG.info("Bucket %s successfully deleted", self._bucket)

        return True

    @contextmanager
    def get_stream(self, copy):
        """
        Get a PIPE handler with content of the backup copy streamed from
        the destination.

        :param copy: Backup copy
        :type copy: BaseCopy
        :return: Stream with backup copy
        :rtype: generator
        :raise S3DestinationError: if failed to stream a backup copy.
        """

        path = "%s/%s" % (self.remote_path, copy.key)
        object_key = urlparse(path).path.lstrip("/")

        stopped = Event()
        error = None

        def download():
            nonlocal error
            try:
                with _DownloadPipe(write_fd, "wb", closefd=False) as output:
                    self._download_object(object_key, output, stopped)
            except BaseException as err:  # pylint: disable=broad-exception-caught
                error = err
            finally:
                os.close(write_fd)

        LOG.debug("Fetching object %s from bucket %s", object_key, self._bucket)
        worker = Thread(target=download, name="_download_object")
        read_fd, write_fd = os.pipe()
        try:
            worker.start()
        except BaseException:
            os.close(write_fd)
            os.close(read_fd)
            raise

        try:
            try:
                yield read_fd
            finally:
                # Threads share descriptors. Only the worker closes write_fd after
                # start, and we must release a blocked write before joining it.
                os.close(read_fd)
                stopped.set()
                worker.join()
        except ModifierException:
            # GPG or decompression can fail on EOF after a failed S3 request.
            # Keep the consumer error if the worker only saw a closed pipe.
            if error is None or isinstance(error, _ReaderClosed):
                raise

        if isinstance(error, _ReaderClosed):
            return
        if _is_archived(error):
            raise self._archive_error(object_key) from error
        if error is not None:
            raise S3DestinationError(f"Failed to download {path}: {error}") from error
        LOG.debug("Successfully streamed %s", path)

    def _download_object(self, key, output, stopped):
        """Retry a download only while the pipe is still empty."""
        # s3transfer can restart a streaming response at offset zero even
        # after writing to a non-seekable destination. Retry here instead.
        config = TransferConfig(num_download_attempts=1)
        for attempt in range(10):
            try:
                self.s3_client.download_fileobj(self._bucket, key, output, Config=config)
                return
            except (ClientError, RetriesExceededError) as err:
                if _is_archived(err) or output.started or attempt == 9:
                    raise
                delay = 2 ** (attempt + 1)
                LOG.warning("%s. Will retry in %d seconds.", err, delay)
                if stopped.wait(delay):
                    raise

    def _archive_error(self, key):
        """Identify the exact object that needs retrieval."""
        return S3DestinationError(
            f"{self.remote_path}/{key} is archived. Request a Glacier restore, wait for completion and retry."
        )

    @staticmethod
    def get_transfer_config():
        """
        Build Transfer config

        :return: Transfer config
        :rtype: boto3.s3.transfer.TransferConfig
        """
        transfer_config = TransferConfig(
            multipart_threshold=S3_UPLOAD_CHUNK_SIZE_BYTES,
            max_concurrency=S3_UPLOAD_CONCURRENCY,
            multipart_chunksize=S3_UPLOAD_CHUNK_SIZE_BYTES,
            max_io_queue=S3_UPLOAD_IO_QUEUE_SIZE,
            io_chunksize=S3_UPLOAD_IO_CHUNKS_SIZE_BYTES,
        )

        return transfer_config

    def list_files(self, prefix=None, recursive=False, pattern=None, files_only=False):
        """
        List files in the destination that have common prefix.

        :param prefix: Common prefix. May include the bucket name.
            (e.g. ``s3://my_bucket/foo/``) or simply a prefix in the bucket
            (e.g. ``foo/``).
        :type prefix: str
        :param recursive: Does nothing for this class.
        :return: sorted list of file names.
        :param pattern: files must match with this regexp if specified.
        :type pattern: str
        :param files_only: Does nothing for this class.
        :return: Full S3 url in form ``s3://bucket/path/to/file``.
        :rtype: list(str)
        :raise S3DestinationError: if failed to list files.
        """
        s3client = boto3.resource("s3")
        bucket = s3client.Bucket(self._bucket)

        LOG.debug("Listing bucket %s", self._bucket)
        LOG.debug("prefix = %s", prefix)

        norm_prefix = prefix.replace("s3://%s" % bucket.name, "")
        norm_prefix = norm_prefix.lstrip("/")
        LOG.debug("normal prefix = %s", norm_prefix)

        # Try to list the bucket several times
        # because of intermittent error NoSuchBucket:
        # https://travis-ci.org/twindb/backup/jobs/204053690
        expire = time.time() + S3_READ_TIMEOUT
        retry_interval = 2
        while time.time() < expire:
            try:
                files = []
                all_objects = bucket.objects.filter(Prefix=norm_prefix)
                for file_object in all_objects:
                    if pattern:
                        if re.search(pattern, file_object.key):
                            files.append("s3://{bucket}/{key}".format(bucket=self._bucket, key=file_object.key))
                    else:
                        files.append("s3://{bucket}/{key}".format(bucket=self._bucket, key=file_object.key))

                return sorted(files)
            except ClientError as err:
                LOG.warning("%s. Will retry in %d seconds.", err, retry_interval)
                time.sleep(retry_interval)
                retry_interval *= 2

        raise S3DestinationError("Failed to list files.")

    def read(self, filepath):
        """
        Read content of filepath and return it as a string.

        :param filepath: Path in S3 bucket.
        :return: Content of the file.
        :rtype: str
        :raises FileNotFound: If filepath doesn't exist.
        """
        try:
            response = self.s3_client.get_object(Bucket=self._bucket, Key=filepath)
            return response["Body"].read()

        except self.s3_client.exceptions.NoSuchKey:
            raise FileNotFound("%s does not exist" % filepath)

    def save(self, handler, filepath):
        """
        Read from handler and save it to Amazon S3

        :param filepath: save backup copy in a file with this name
        :param handler: stdout handler from backup source
        """
        with handler as file_obj:
            ret = self._upload_object(file_obj, filepath)
            LOG.debug("Returning code %d", ret)

    @staticmethod
    def setup_s3_client():
        """Creates an authenticated s3 client.

        :return: S3 client instance.
        :rtype: botocore.client.BaseClient
        """
        session = boto3.Session(
            aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
            aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
        )
        s3_config = Config(connect_timeout=S3_CONNECT_TIMEOUT, read_timeout=S3_READ_TIMEOUT)
        client = session.client("s3", region_name=os.environ["AWS_DEFAULT_REGION"], config=s3_config)

        return client

    def share(self, s3_url):
        """
        Share S3 file and return public link

        :param s3_url: S3 url
        :type s3_url: str
        :return: Public url
        :rtype: str
        :raise S3DestinationError: if failed to share object.
        """
        run_type = s3_url.split("/")[4]
        backup_urls = self.list_files(self.remote_path, pattern="/%s/" % run_type)
        if s3_url in backup_urls:
            self._set_file_access(S3FileAccess.public_read, s3_url)
            return self._get_file_url(s3_url)
        else:
            raise OperationError("File not found via url: %s" % s3_url)

    @staticmethod
    def validate_client_response(response):
        """Validates the response returned by the client. Raises an exception
            if the response code is not 200 or 204

        :param response: The response that needs to be validated.
        :type response: dict
        :raise S3DestinationError: if response from S3 is invalid.
        """
        try:
            http_status_code = response["ResponseMetadata"]["HTTPStatusCode"]
        except KeyError as err:
            raise S3DestinationError("S3 client returned invalid response: %s" % err)

        if http_status_code not in [200, 204]:
            raise S3DestinationError("S3 client returned error code: %s" % http_status_code)

    def write(self, content, filepath):
        response = self.s3_client.put_object(Body=content, Bucket=self._bucket, Key=filepath)
        self.validate_client_response(response)

    def _list_files(self, prefix=None, recursive=False, files_only=False):
        raise NotImplementedError

    def _transfer_options(self, object_key):
        """Select the storage class from the destination key for uploads and copies."""
        LOG.debug("Generating S3 transfer config")
        options = {"Config": self.get_transfer_config()}
        # Only periodic backup keys have the form host/interval/media/name.
        parts = object_key.split("/")
        if len(parts) == 4 and parts[2] in ("files", "mysql"):
            storage_class = self.storage_class_for(parts[1])
            if storage_class:
                options["ExtraArgs"] = {"StorageClass": storage_class}
        return options

    def copy_file(self, source, interval):
        """Copy a file backup within this bucket, using multipart copy for large archives."""
        host, _, archive = source.split("/", 2)
        target = f"{host}/{interval}/{archive}"
        LOG.info("Copying %s to %s/%s", source, self.remote_path, target)
        try:
            self.s3_client.copy(
                {"Bucket": self.bucket, "Key": source},
                self.bucket,
                target,
                **self._transfer_options(target),
            )
        except (BotoCoreError, ClientError, RetriesExceededError) as err:
            raise S3DestinationError(f"Failed to copy {source} to {target}: {err}") from err
        return f"{self.remote_path}/{target}"

    def _upload_object(self, file_obj, object_key):
        """Upload objects to S3 in streaming fashion.

        :param file file_obj: A file like object to upload. At a minimum, it
            must implement the read method, and must return bytes.
        :param str object_key: The destination key where to upload the object.
        :raise S3DestinationError: if failed to upload object.
        """
        remote_name = "s3://{bucket}/{name}".format(bucket=self._bucket, name=object_key)

        options = self._transfer_options(object_key)
        LOG.debug("Starting to stream to %s", remote_name)
        try:
            self.s3_client.upload_fileobj(file_obj, self._bucket, object_key, **options)
            LOG.debug("Successfully streamed to %s", remote_name)
        except ClientError as err:
            raise S3DestinationError(err)

        return self._validate_upload(object_key)

    def _validate_upload(self, object_key):
        """
        Validates that upload of an object was successful.
        Raises an exception if the response code is not 200.

        :raise S3DestinationError: if object is not available on
            the destination.
        """
        remote_name = "s3://{bucket}/{name}".format(bucket=self._bucket, name=object_key)

        LOG.debug("Validating upload to %s", remote_name)

        # A newly archived object has readable metadata but no readable body.
        try:
            response = self.s3_client.head_object(Bucket=self._bucket, Key=object_key)
        except ClientError as err:
            raise S3DestinationError(f"Failed to validate {remote_name}: {err}") from err
        self.validate_client_response(response)

        LOG.debug("Upload successfully validated")

        return 0

    def _set_file_access(self, access_mode, url):
        """
        Set file access via S3 url

        :param access_mode: Access mode
        :type access_mode: str
        :param url: S3 url
        :type url: str
        """
        object_key = urlparse(url).path.lstrip("/")
        self.s3_client.put_object_acl(Bucket=self._bucket, ACL=access_mode, Key=object_key)

    def _get_file_url(self, s3_url):
        """
        Generate public url via S3 url
        :param s3_url: S3 url
        :type s3_url: str
        :return: Public url
        :rtype: str
        """
        object_key = urlparse(s3_url).path.lstrip("/")
        return self.s3_client.generate_presigned_url("get_object", Params={"Bucket": self._bucket, "Key": object_key})

    def _get_file_content(self, path):
        attempts = 10  # up to 1024 seconds
        sleep_time = 2
        while sleep_time <= 2**attempts:
            try:
                response = self.s3_client.get_object(Bucket=self._bucket, Key=path)
                self.validate_client_response(response)

                content = response["Body"].read()
                return content
            except ClientError as err:
                if _is_archived(err):
                    raise self._archive_error(path) from err
                LOG.warning("Failed to read s3://%s/%s", self._bucket, path)
                LOG.warning(err)
                LOG.info("Will try again in %d seconds", sleep_time)
                time.sleep(sleep_time)
                sleep_time *= 2
        msg = "Failed to read s3://%s/%s after %d attempts" % (
            self._bucket,
            path,
            attempts,
        )
        raise OperationError(msg)

    def _move_file(self, source, destination):
        s3client = boto3.resource("s3")
        response = s3client.Object(self._bucket, destination).copy_from(
            CopySource={"Bucket": self._bucket, "Key": source}
        )
        self.validate_client_response(response)
