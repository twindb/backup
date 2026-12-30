# -*- coding: utf-8 -*-
"""
Module defines modifier that implements asymmetric encryption with gpg
"""

import os
from subprocess import PIPE, run  # nosec B404 - runs only gpg

from twindb_backup.modifiers.base import Modifier, ModifierException

# "No secret key" of libgpg-error. An error in a status line of gpg has its code in the low 16 bits.
GPG_ERR_NO_SECKEY = 17


class Gpg(Modifier):
    """Asymmetric encryption"""

    def __init__(self, input_stream, recipient, keyring, secret_keyring=None):
        """
        Modifier that encrypts the input_stream with gpg.

        :param input_stream: Input stream. Must be file object
        :type input_stream: file
        :param recipient: A string the identifiers a recipient.
        Can be an email for example.
        :type recipient: str
        :param keyring: Path to public keyring. Must exist.
        :type keyring: str
        :param secret_keyring: Path to secret keyring.
        :type keyring: str
        :raise: ModifierException if keyring doesn't exist.
        """
        if os.path.exists(keyring):
            self.keyring = keyring
        else:
            raise ModifierException(f"Keyring file {keyring} does not exist")

        self.secret_keyring = secret_keyring
        self.recipient = recipient
        super(Gpg, self).__init__(input_stream)

    @property
    def _modifier_cmd(self):
        """get compression program cmd"""
        return [
            "gpg",
            "--no-default-keyring",
            "--trust-model",
            "always",
            "--keyring",
            self.keyring,
            "--recipient",
            self.recipient,
            "--encrypt",
            "--yes",
            "--batch",
        ]

    @property
    def _unmodifier_cmd(self):
        """Build the decrypt command, preserving explicit legacy secret keyrings."""
        secret_args = ["--secret-keyring", self.secret_keyring] if self.secret_keyring else []
        return [
            "gpg",
            "--no-default-keyring",
            "--trust-model",
            "always",
            *secret_args,
            "--keyring",
            self.keyring,
            "--recipient",
            self.recipient,
            "--decrypt",
            "--yes",
            "--batch",
            # _failure_reason() reads the status lines. Unlike gpg's messages, they don't depend on the locale.
            "--status-fd",
            "2",
        ]

    def _failure_reason(self, stderr):
        """Name the secret key, and what else can be wrong, if gpg failed because it doesn't have it or can't use it."""
        recipients = []
        missing = set()
        for line in stderr.decode("utf-8", errors="replace").splitlines():
            match line.split():
                case ["[GNUPG:]", "ENC_TO", key_id, *_]:
                    recipients.append(key_id)
                case ["[GNUPG:]", "NO_SECKEY", key_id, *_]:
                    missing.add(key_id)
                case ["[GNUPG:]", "ERROR", "pkdecrypt_failed", code, *_] if int(code) & 0xFFFF != GPG_ERR_NO_SECKEY:
                    # NO_SECKEY stands for any key that gpg can't use. This one is locked, for example.
                    return None
        # One of the keys is enough to decrypt the backup.
        if not recipients or missing != set(recipients):
            return None

        owners = {key_id: self._owner(key_id) for key_id in recipients}
        names = " or ".join(f"{key_id} ({owner})" if owner else key_id for key_id, owner in owners.items())
        # gpg also reports NO_SECKEY for a key that it didn't look for or couldn't ask for.
        if any(owner and not self._has_agent(key_id) for key_id, owner in owners.items()):
            return f"gpg-agent doesn't run, and gpg needs it for the secret key of this backup: {names}"
        reason = "The secret key for this backup is missing"
        if not all(owners.values()):
            reason += f", or gpg can't use it because its public key isn't in the keyring {self.keyring}"
        return f"{reason}: {names}"

    def _list_key(self, command, key_id):
        """
        Ask gpg about a key.

        :param command: ``--list-keys`` or ``--list-secret-keys``.
        :type command: str
        :param key_id: Key ID in the backup. It is often a subkey's, which key lists don't show by default.
        :type key_id: str
        :return: The finished process, with gpg's messages in English.
        :rtype: CompletedProcess
        """
        # The arguments are the keyring from the configuration and a key ID that gpg printed. There is no shell.
        return run(  # nosec B603 B607
            ["gpg", "--no-default-keyring", "--keyring", self.keyring, "--batch", "--with-colons", command, key_id],
            stdout=PIPE,
            stderr=PIPE,
            env={**os.environ, "LC_ALL": "C"},
            check=False,
        )

    def _owner(self, key_id):
        """Return the fingerprint and the user ID of the primary key, or an empty string if keyring doesn't have it."""
        # The first fingerprint is the primary key's.
        names = {}
        for line in self._list_key("--list-keys", key_id).stdout.decode("utf-8", errors="replace").splitlines():
            record = line.split(":")
            if record[0] in ("fpr", "uid"):
                names.setdefault(record[0], record[9])
        return " ".join(names.values())

    def _has_agent(self, key_id):
        """
        Check that gpg can ask gpg-agent for a key, which has to be in keyring.

        gpgconf and gpg-connect-agent can't tell: they don't read gpg.conf, and may start an agent that gpg doesn't use.
        gpg says it only in its message.
        """
        return b"No agent running" not in self._list_key("--list-secret-keys", key_id).stderr
