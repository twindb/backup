# -*- coding: utf-8 -*-
"""
Module defines Local destination.
"""

from contextlib import contextmanager
from os import path as osp
from subprocess import Popen

from twindb_backup import DEFAULT_FILE_ENCODING, LOG
from twindb_backup.destination.base_destination import BaseDestination
from twindb_backup.destination.exceptions import DestinationError
from twindb_backup.modifiers.exceptions import ModifierException
from twindb_backup.util import StreamedProcess, mkdir_private, private_opener, run_command


class Local(BaseDestination):
    """
    Local destination class. Only the owner has access to the files and directories that it creates.
    """

    def __init__(self, path=None):
        super(Local, self).__init__(path)
        self._path = path
        self.remote_path = self.path

    @contextmanager
    def get_stream(self, copy):
        """
        Get a PIPE handler with content of the backup copy streamed from
        the destination

        :param copy: Backup copy
        :type copy: BaseCopy
        :return: Stream with backup copy
        :rtype: generator
        :raise DestinationError: if it can't read the copy.
        """
        path = f"{self.remote_path}/{copy.key}"
        # Without this, gpg would report a copy that can't be opened as one that isn't encrypted.
        try:
            with open(path, "rb"):
                pass
        except OSError as err:
            raise DestinationError(f"Failed to read {path}: {err}") from err

        LOG.debug("Reading %s", path)
        # The exit code of cat tells a read error in the middle from the end of the copy.
        cat = StreamedProcess(["cat", path])
        try:
            with cat:
                yield cat.stdout
        except ModifierException:
            # gpg can fail because cat did, on the part of the copy that it got. Keep its error if cat was fine.
            if not cat.returncode:
                raise
        if cat.returncode:
            raise DestinationError(f"Failed to read {path}: {cat.stderr.decode(errors='replace').strip()}")

    @property
    def path(self):
        """
        Root path on local file system where local backup copies are stored.
        """
        mkdir_private(self._path)
        return self._path

    def read(self, filepath):
        with open(osp.join(self.path, filepath), "r") as fdesc:
            return fdesc.read()

    def save(self, handler, filepath):
        """
        Read from handler and save it on local storage

        :param filepath: store backup copy as this name
        :param handler: Input stream
        """
        path = osp.join(self.path, filepath)
        with handler as in_stream, open(path, "wb", opener=private_opener) as local_copy:
            proc = Popen(
                ["cat", "-"],
                stdin=in_stream,
                stdout=local_copy,
            )
            proc.wait()

    def _list_files(self, prefix=None, recursive=False, files_only=False):
        rec_cond = "" if recursive else " -maxdepth 1"
        fil_cond = " -type f" if files_only else ""

        cmd_str = "bash -c 'if test -d {prefix} ; " "then find {prefix}{recursive}{files_only}; fi'"
        cmd_str = cmd_str.format(prefix=prefix, recursive=rec_cond, files_only=fil_cond)
        cmd = ["bash", "-c", cmd_str]
        with run_command(cmd) as cout:

            if files_only:
                return cout.read().decode("utf-8").split()
            else:
                return cout.read().decode("utf-8").split()[1:]

    def delete(self, path):
        cmd = ["rm", path]
        LOG.debug("Running %s", " ".join(cmd))
        proc = Popen(cmd)
        proc.communicate()

    def write(self, content, filepath):
        path = osp.join(self.path, filepath)
        with open(path, "w", encoding=DEFAULT_FILE_ENCODING, opener=private_opener) as fdesc:
            fdesc.write(content)

    def __str__(self):
        return "Local(%s)" % self.path
