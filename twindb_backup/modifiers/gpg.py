# -*- coding: utf-8 -*-
"""
Module defines modifier that implements asymmetric encryption with gpg
"""

import os
from subprocess import DEVNULL, PIPE, run  # nosec B404 - runs only gpg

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
            raise ModifierException("Keyring file %s does not exist" % keyring)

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
        """Name the secret key if gpg failed because it doesn't have it."""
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
        return "The secret key for this backup is missing: " + " or ".join(map(self._describe_key, recipients))

    def _describe_key(self, key_id):
        """
        Say whose key it is, as far as the public keyring knows.

        :param key_id: Key ID in the backup. It is often a subkey's, which key lists don't show by default.
        :type key_id: str
        :return: The key ID, with the fingerprint and the user ID of the primary key.
        :rtype: str
        """
        # The arguments are the keyring from the configuration and a key ID that gpg printed. There is no shell.
        keys = run(  # nosec B603 B607
            [
                "gpg",
                "--no-default-keyring",
                "--keyring",
                self.keyring,
                "--batch",
                "--with-colons",
                "--list-keys",
                key_id,
            ],
            stdout=PIPE,
            stderr=DEVNULL,
            check=False,
        )
        # The first fingerprint is the primary key's.
        names = {}
        for line in keys.stdout.decode("utf-8", errors="replace").splitlines():
            record = line.split(":")
            if record[0] in ("fpr", "uid"):
                names.setdefault(record[0], record[9])
        return f"{key_id} ({' '.join(names.values())})" if names else key_id
