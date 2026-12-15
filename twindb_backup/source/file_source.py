# -*- coding: utf-8 -*-
"""
Module defines File source class for backing up local directories.
"""

import re
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path

from botocore.exceptions import BotoCoreError, ClientError

from twindb_backup import LOG, get_files_to_delete
from twindb_backup.destination.exceptions import S3DestinationError
from twindb_backup.destination.s3 import S3
from twindb_backup.source.base_source import BaseSource
from twindb_backup.util import StreamedProcess

_TIMESTAMP = "%Y-%m-%d_%H_%M_%S"
_ARCHIVE = re.compile(r"(\d{4}-\d\d-\d\d_\d\d_\d\d_\d\d)\.tar\.(?:gz|bz2?)(?:\.gpg)?")


def _archives(paths, prefix):
    """Index only complete file backup names for this exact host, interval and source."""
    archives = {}
    for path in paths:
        if path.startswith(prefix) and (match := _ARCHIVE.fullmatch(path, len(prefix))):
            try:
                archives[path] = datetime.strptime(match[1], _TIMESTAMP).date()
            except ValueError:
                LOG.debug("Ignoring invalid backup timestamp in %s", path)
    return archives


def _period_start(day, interval):
    """Use the host-local date in the key and cron's Sunday start of week."""
    if interval == "weekly":
        return day - timedelta(days=day.isoweekday() % 7)
    return day.replace(day=1)


def _prune(paths, limit, delete):
    """Prune this source only, oldest timestamp first."""
    for path in get_files_to_delete(sorted(paths), limit):
        LOG.debug("Deleting %s", path)
        delete(path)


class FileSource(BaseSource):
    """
    FileSource class describes a local directory or file.
    The get_stream() method will return a compressed content of it.

    :param path: Path to local file or directory.
    :type path: str
    :param run_type: A string "daily", "weekly", etc.
    :type run_type: str
    :param tar_options: Additional options passed to ``tar``.
    :type tar_options: str
    """

    def __init__(self, path, run_type, tar_options: str = None):
        self.path = path
        self._suffix = "tar"
        self._media_type = "files"
        self._tar_options = tar_options
        super(FileSource, self).__init__(run_type)

    @property
    def media_type(self):
        """Get media type. Media type is a general term that describes
        what you back up. For directories media_type is 'file'.

        :return: 'file'
        :rtype: str
        """
        return self._media_type

    @contextmanager
    def get_stream(self):
        """
        Yield the tar archive. GNU tar status 1 warns that files may have
        changed during creation, but the streamed backup is kept.
        """
        cmd = ["tar", "cf", "-"]
        if self._tar_options:
            cmd.extend(self._tar_options.split(" "))
        cmd.append(self.path)
        try:
            LOG.debug("Running %s", " ".join(cmd))
            with StreamedProcess(cmd) as proc:
                yield proc.stdout

            if proc.returncode == 1:
                LOG.warning(
                    "tar exited with status 1 while backing up %s: %s", self.path, proc.stderr or "no diagnostics"
                )
            elif proc.returncode:
                LOG.error("Failed to read from %s: %s", self.path, proc.stderr)
                exit(1)
            else:
                LOG.debug("Successfully streamed %s", self.path)

        except OSError as err:
            LOG.error("Failed to run %s: %s", cmd, err)
            exit(1)

    def get_name(self):
        """
        Generate relative destination file name

        :return: file name
        """
        return self._get_name(self._sanitize_filename())

    def _sanitize_filename(self):
        return self.path.rstrip("/").replace("/", "_")

    def _s3_archives(self, dst, interval):
        prefix = f"{dst.remote_path}/{self.host}/{interval}/files/{self._sanitize_filename()}-"
        return _archives(dst.list_files(prefix), prefix)

    def copy_missing_intervals(self, dst, config):
        """Fill enabled S3 periods independently before daily retention can remove the upload."""
        day = datetime.strptime(self._created_at, _TIMESTAMP).date()
        intervals = config.run_intervals
        failures = []
        for interval in ("weekly", "monthly"):
            if not getattr(intervals, interval):
                continue
            limit = getattr(config.retention, interval)
            try:
                archives = self._s3_archives(dst, interval)
                period = _period_start(day, interval)
                if not any(_period_start(date, interval) == period for date in archives.values()):
                    target = dst.copy_file(self.get_name(), interval)
                    archives[target] = day
                # An earlier run may have finished the copy but failed to prune.
                _prune(archives, limit, dst.delete)
            except (S3DestinationError, BotoCoreError, ClientError) as err:
                failures.append(f"{interval}: {err}")
        if failures:
            raise S3DestinationError("; ".join(failures))

    def apply_retention_policy(self, dst, config, run_type):
        """Apply remote and local retention to the explicitly uploaded interval."""
        limit = getattr(config.retention, run_type)
        filename = self._sanitize_filename()
        if isinstance(dst, S3):
            _prune(self._s3_archives(dst, run_type), limit, dst.delete)
            if config.keep_local_path:
                directory = Path(config.keep_local_path) / self.get_prefix() / "files"
                paths = _archives(map(str, directory.iterdir()), str(directory / f"{filename}-"))
                _prune(paths, getattr(config.retention_local, run_type), lambda path: Path(path).unlink())
        else:
            prefix = f"{dst.remote_path}/{self.get_prefix()}/files/{filename}"
            _prune(dst.list_files(prefix), limit, dst.delete)
            self._delete_local_files(filename, config)
