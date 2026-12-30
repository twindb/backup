# -*- coding: utf-8 -*-
"""
Module with helper functions
"""

import errno
import multiprocessing
import os
import select
import shutil
import sys
import tempfile
from contextlib import contextmanager, suppress
from subprocess import PIPE, Popen, TimeoutExpired  # nosec B404 - the commands are lists, never shell strings

import psutil

from twindb_backup import DEFAULT_FILE_ENCODING, LOG
from twindb_backup.exceptions import OperationError

# It lets only the owner access new files and directories.
PRIVATE_UMASK = 0o077


def mkdir_p(path, mode=0o777):
    """
    Emulate mkdir -p.
    Create a directory named path with numeric mode mode.
    The default mode is 0777 (octal)

    :param path: Directory path.
    :type path: str
    :param mode: Directory permissions. The default mode is 0777 (octal)
    :type mode: int
    """
    try:
        os.makedirs(path, mode=mode)
    except OSError as exc:  # Python >2.5
        if exc.errno == errno.EEXIST and os.path.isdir(path):
            pass
        else:
            raise


def mkdir_private(path):
    """
    Emulate mkdir -p. Only the owner has access to the directories that it creates.

    :param path: Directory path.
    :type path: str
    """
    # os.makedirs() gives its mode only to the last directory. The umask covers its parents too.
    umask = os.umask(PRIVATE_UMASK)
    try:
        mkdir_p(path)
    finally:
        os.umask(umask)


def private_opener(path, flags):
    """
    Open a file for ``open(..., opener=private_opener)``. Only the owner has access to a file that this creates.

    :param path: File path.
    :type path: str
    :param flags: Flags of ``os.open()``.
    :type flags: int
    :return: File descriptor.
    :rtype: int
    """
    return os.open(path, flags, 0o600)


def ensure_empty(path):
    """
    Check if a given directory is empty and exit if not.

    :param path: path to directory
    :type path: str
    """
    try:
        if os.listdir(path):
            msg = f'You asked to restore backup copy in directory "{path}". ' "But it is not empty."
            raise OperationError(msg)

    except OSError as err:
        if err.errno == 2:  # OSError: [Errno 2] No such file or directory
            pass
        else:
            raise


def empty_dir(path):
    """Remove all files are directories in path

    :param path: Path to directory to be emptied.
    :type path: str
    """
    for the_file in os.listdir(path):
        file_path = os.path.join(path, the_file)
        if os.path.isfile(file_path):
            os.unlink(file_path)
        elif os.path.isdir(file_path):
            shutil.rmtree(file_path)


class StreamedProcess:
    """
    Run a command whose standard output the caller reads as a stream.

    Use it as a context manager. In the ``with`` block, ``stdout`` is a pipe
    with the command's standard output. On normal exit, discard unread
    output in chunks, wait for the command and set ``returncode`` and
    ``stderr``. If the caller raises, stop and reap the command before
    releasing its input stream. ``returncode`` and ``stderr`` are then set
    only if the command had ended before that by itself, because its failure
    can be the reason of the caller's.

    The command's standard error goes to an anonymous temporary file, not
    to a pipe. A caller usually reads ``stdout`` to its end before it looks
    at stderr. A command that writes more to a stderr pipe than the pipe
    holds (64 KiB on Linux) would block on that write and stop producing
    stdout, and the caller would wait for stdout forever. A file doesn't
    fill up. tar, for one, prints a warning for every file it can't read.

    The file has no name on disk, so nothing is left behind whether the
    command succeeds, fails or is killed. It is closed when the ``with``
    block ends. ``stderr`` holds all of it, as ``Popen.communicate()``
    would have returned it.

    :param command: Command to run.
    :type command: list
    :param stdin: The command's standard input, as ``subprocess.Popen`` takes it.
    :param options: Other options of ``subprocess.Popen``, such as ``umask``.
    :raise OSError: if the command can't be started.

    Example::

        with StreamedProcess(["tar", "cf", "-", path]) as tar:
            save(tar.stdout)
        if tar.returncode:
            LOG.error("tar failed: %s", tar.stderr)
    """

    def __init__(self, command, stdin=None, **options):
        """Prepare to run ``command``; it starts when the ``with`` block is entered."""
        self._command = command
        self._stdin = stdin
        self._options = options
        self._proc = None
        self._stderr_file = None
        self.returncode = None
        self.stderr = None

    @property
    def stdout(self):
        """The command's standard output: a pipe to read in the ``with`` block."""
        return self._proc.stdout

    def _own_returncode(self):
        """Return the exit code of the command, or None if it is still running."""
        if not self._proc.stdout.closed:
            poller = select.poll()
            poller.register(self._proc.stdout, select.POLLHUP)
            if poller.poll(0):
                # The command has closed its output, so it is about to exit.
                with suppress(TimeoutExpired):
                    self._proc.wait(timeout=1)
        return self._proc.poll()

    def __enter__(self):
        """Start the command."""
        self._stderr_file = tempfile.TemporaryFile()
        try:
            # The command comes from the configuration or the code, never from a shell string.
            self._proc = Popen(  # nosec B603
                self._command, stdin=self._stdin, stdout=PIPE, stderr=self._stderr_file, **self._options
            )
        except BaseException:
            self._stderr_file.close()
            raise
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        """Release the command's pipes before upstream cleanup runs."""
        try:
            if exc_type is not None:
                # Before the lines below stop the command or break its pipe.
                self.returncode = self._own_returncode()
                # A failed consumer (e.g. tar) can leave GPG blocked on stdout
                # while it still holds the read end of the upstream S3 pipe.
                self._proc.stdout.close()
                self._proc.kill()
            elif not self._proc.stdout.closed:
                # communicate() would buffer the rest of the archive.
                with self._proc.stdout as output:
                    while output.read(64 * 1024):
                        pass
            self._proc.wait()
            if exc_type is None:
                self.returncode = self._proc.returncode
            if self.returncode is not None:
                self._stderr_file.seek(0)
                self.stderr = self._stderr_file.read()
        finally:
            self._stderr_file.close()


@contextmanager
def run_command(command, ok_non_zero=False):
    """
    Run shell command locally

    :param command: Command to run
    :type command: list
    :param ok_non_zero: Don't consider non-zero exit code as an error.
    :type ok_non_zero: bool
    :return: file object with stdout as generator to use with ``with``
    """
    try:
        LOG.debug("Running %s", " ".join(command))
        with StreamedProcess(command) as proc:
            yield proc.stdout

        if proc.returncode and not ok_non_zero:
            LOG.error(
                "Command %s exited with error code %d",
                " ".join(command),
                proc.returncode,
            )
            LOG.error(proc.stderr)
            sys.exit(1)
        else:
            LOG.debug("Exited with zero code")

    except OSError as err:
        LOG.error("Failed to run %s", " ".join(command))
        LOG.error(err)
        sys.exit(1)


def split_host_port(host_port):
    """
    Splits a string of host and port separated by a semicolon.

    :param host_port: host or host:port. Allowed values are like
        10.20.31.1:3306 or just 10.20.31.1
    :return: a tuple with host and port. If only address is specified it'll
        return (address, None). If host_port is None it will
        return (None, None)
    :rtype: tuple
    """
    try:
        host = host_port.split(":")[0]
        if not host:
            host = None
    except AttributeError:
        host = None
    try:
        port = int(host_port.split(":")[1])
    except (IndexError, AttributeError, ValueError):
        port = None
    return host, port


def kill_children():
    """
    Kill child process
    """
    for proc in multiprocessing.active_children():
        LOG.info("Terminating %r [%d] ...", proc, proc.pid)
        proc.terminate()
    parent = psutil.Process(os.getpid())
    for child in parent.children(recursive=True):
        LOG.info("Terminating process %r", child)
        child.kill()


def my_cnfs(common_paths=None):
    """
    Start reading a root my.cnf file given in common paths and parse included
    files.

    :param common_paths: list of my.cnf files to start parsing from.
    :type common_paths: list
    :return: list of all included my.cnf files
    :rtype: list
    """
    result = []
    for my_cnf in common_paths:
        if os.path.exists(my_cnf):
            result.append(my_cnf)
            with open(my_cnf, encoding=DEFAULT_FILE_ENCODING) as fp_my_cnf:
                for line in fp_my_cnf.read().splitlines():
                    if "!includedir" in line:
                        path = line.split()[1]
                        c_paths = []
                        for included_file in os.listdir(path):
                            if included_file.endswith(".cnf"):
                                c_paths.append(f"{path}{included_file}")
                        result.extend(my_cnfs(common_paths=c_paths))
                    elif "!include" in line:

                        include_file = line.split()[1]
                        result.extend(my_cnfs(common_paths=[include_file]))
    return result


def normalize_b64_data(coding):
    """
    Normalize base64 key. See http://bit.ly/2vxIAnC for details.

    :param coding: Encoded data
    :return: Normalized encoded data
    """
    missing_padding = len(coding) % 4
    if missing_padding != 0:
        coding += b"=" * (4 - missing_padding)
    return coding
