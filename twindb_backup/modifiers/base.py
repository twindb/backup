# -*- coding: utf-8 -*-
"""
Module defines Modifier() base class and its errors.
"""

from contextlib import contextmanager

from twindb_backup import LOG
from twindb_backup.modifiers.exceptions import ModifierException
from twindb_backup.util import StreamedProcess


class Modifier(object):
    """Base Modifier class"""

    # Options of subprocess.Popen for the modifier command.
    _modifier_options = {}

    def __init__(self, input_stream):
        """
        Base Modifier class that takes input stream, modifies it somehow
        and returns output stream.
        After the input stream comes to the end a callback function is called

        :param input_stream: Input stream handle.
            It's like returned by proc.stdout
        """
        self._input = input_stream

    @property
    def input(self):
        """
        :return: Input stream to be modified
        """
        return self._input

    @contextmanager
    def get_stream(self, *, check=False):
        """
        Apply the modifier to the input stream.

        :param check: Raise ModifierException if the modifier exits unsuccessfully.

        :return: output stream handle
        """
        with self._input as input_stream:
            LOG.debug("Running %s", " ".join(self._modifier_cmd))
            with StreamedProcess(self._modifier_cmd, stdin=input_stream, **self._modifier_options) as proc:
                yield proc.stdout

            if check and proc.returncode:
                raise ModifierException(f"{self._modifier_cmd[0]} exited with code {proc.returncode}")

    @contextmanager
    def revert_stream(self):
        """
        Un-Apply modifier and return output stream.
        The Base modifier does nothing, so it will return the input stream
        without modifications

        :return: output stream handle
        """
        with self._input as input_stream:
            LOG.debug("Running %s", " ".join(self._unmodifier_cmd))
            with StreamedProcess(self._unmodifier_cmd, stdin=input_stream) as proc:
                yield proc.stdout

            if proc.returncode:
                msg = "%s exited with non-zero code." % " ".join(self._unmodifier_cmd)
                LOG.error(msg)
                LOG.error(proc.stderr)
                raise ModifierException(self._failure_reason(proc.stderr) or msg)

    def _failure_reason(self, stderr):  # pylint: disable=unused-argument
        """
        Find out why the un-modifier command failed.

        :param stderr: What the command wrote to its standard error.
        :type stderr: bytes
        :return: The reason in words for the user, or None if it isn't known.
        :rtype: str
        """
        return None

    def callback(self, **kwargs):
        """Method that will be called after the stream ends"""
        pass

    @property
    def _modifier_cmd(self):
        """
        Command that accepts a stream as STDIN, modifies it and returns result
        as STDOUT.

        :return: Modifier command
        :rtype: list
        """
        return ["cat", "-"]

    @property
    def _unmodifier_cmd(self):
        """
        Command that accepts a stream as STDIN, reverts the stream
        it and returns result as STDOUT.

        :return: Modifier command
        :rtype: list
        """
        return ["cat", "-"]
