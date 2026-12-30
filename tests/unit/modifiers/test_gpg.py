from subprocess import PIPE

import mock
import pytest

from twindb_backup.modifiers.base import ModifierException
from twindb_backup.modifiers.gpg import Gpg


def test_gpg_init(input_file, keyring_file):

    recipient = "a@a.com"

    with open(str(input_file)) as stream:
        gpg = Gpg(stream, recipient, str(keyring_file))
        assert gpg.keyring == str(keyring_file)
        assert gpg.recipient == recipient
        assert gpg.input == stream


def test_gpg_raises_exception_if_no_keyring(input_file, tmpdir):
    keyring_file = tmpdir.join("does_not_exit")

    with open(str(input_file)) as stream:
        with pytest.raises(ModifierException):
            Gpg(stream, "foo@bar", str(keyring_file))


@mock.patch("twindb_backup.util.Popen")
def test_get_stream(mock_popen, input_file, keyring_file):

    recipient = "a@a.com"

    with open(str(input_file)) as stream:
        gpg = Gpg(stream, recipient, str(keyring_file))
        with gpg.get_stream():
            expected_cmd = [
                "gpg",
                "--no-default-keyring",
                "--trust-model",
                "always",
                "--keyring",
                gpg.keyring,
                "--recipient",
                gpg.recipient,
                "--encrypt",
                "--yes",
                "--batch",
            ]
            mock_popen.assert_called_once_with(expected_cmd, stdin=gpg.input, stdout=PIPE, stderr=mock.ANY)


@mock.patch("twindb_backup.util.Popen")
def test_revert_stream(mock_popen, input_file, keyring_file, secret_keyring_file):

    recipient = "a@a.com"
    mock_proc = mock.Mock()
    mock_proc.communicate.return_value = (None, None)
    mock_proc.returncode = 0

    mock_popen.return_value = mock_proc

    with open(str(input_file)) as stream:
        gpg = Gpg(
            stream,
            recipient,
            str(keyring_file),
            secret_keyring=str(secret_keyring_file),
        )

        with gpg.revert_stream():
            expected_cmd = [
                "gpg",
                "--no-default-keyring",
                "--trust-model",
                "always",
                "--secret-keyring",
                str(secret_keyring_file),
                "--keyring",
                gpg.keyring,
                "--recipient",
                gpg.recipient,
                "--decrypt",
                "--yes",
                "--batch",
                "--status-fd",
                "2",
            ]
            mock_popen.assert_called_once_with(expected_cmd, stdin=gpg.input, stdout=PIPE, stderr=mock.ANY)


@pytest.mark.parametrize("secret_keyring", [None, ""])
@mock.patch("twindb_backup.util.Popen")
def test_no_secret_keyring(mock_popen, input_file, keyring_file, secret_keyring):
    """An absent or blank secret keyring must omit both the option and its value."""
    mock_popen.return_value.returncode = 0
    with open(str(input_file)) as stream:
        gpg = Gpg(stream, "a@a.com", str(keyring_file), secret_keyring=secret_keyring)
        with gpg.revert_stream():
            expected_cmd = [
                "gpg",
                "--no-default-keyring",
                "--trust-model",
                "always",
                "--keyring",
                str(keyring_file),
                "--recipient",
                "a@a.com",
                "--decrypt",
                "--yes",
                "--batch",
                "--status-fd",
                "2",
            ]
            mock_popen.assert_called_once_with(expected_cmd, stdin=gpg.input, stdout=PIPE, stderr=mock.ANY)
