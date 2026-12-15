"""An SSH server on 127.0.0.1 for SshClient tests, so they can check what a remote command really received."""

# paramiko serves the connection and runs each exec request, such as ``cat - > file``, with bash.

import shutil
import socket
import subprocess  # nosec B404 - runs the tests' own commands for a server on 127.0.0.1
import threading

import paramiko
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ed25519

BASH = shutil.which("bash")


def _write_key(path):
    """Write a new Ed25519 private key to path and return it as a paramiko key."""
    path.write_bytes(
        ed25519.Ed25519PrivateKey.generate().private_bytes(
            serialization.Encoding.PEM, serialization.PrivateFormat.OpenSSH, serialization.NoEncryption()
        )
    )
    return paramiko.Ed25519Key.from_private_key_file(str(path))


class _Server(paramiko.ServerInterface):
    """Accept one client key and run exec requests with bash. paramiko fixes the method signatures."""

    def __init__(self, client_key):
        self._client_key = client_key

    def check_channel_request(self, kind, chanid):  # pylint: disable=unused-argument
        """Allow session channels only."""
        if kind == "session":
            return paramiko.OPEN_SUCCEEDED
        return paramiko.OPEN_FAILED_ADMINISTRATIVELY_PROHIBITED

    def get_allowed_auths(self, username):  # pylint: disable=unused-argument
        """Offer public key authentication only."""
        return "publickey"

    def check_auth_publickey(self, username, key):  # pylint: disable=unused-argument
        """Accept the fixture's client key, whatever the user name."""
        return paramiko.AUTH_SUCCESSFUL if key == self._client_key else paramiko.AUTH_FAILED

    def check_channel_exec_request(self, channel, command):
        """Run the command in the background and accept the request."""
        threading.Thread(target=_run, args=(channel, command.decode()), daemon=True).start()
        return True


def _run(channel, command):
    """Run command with the channel as its stdin, stdout and stderr, then send its exit code."""
    exit_code = -1
    try:
        with subprocess.Popen(  # nosec B603 - the tests' own commands, for a server on 127.0.0.1
            [BASH, "-c", command], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE
        ) as proc:

            def feed_stdin():
                try:
                    while True:
                        data = channel.recv(65536)
                        if not data:
                            break
                        proc.stdin.write(data)
                        proc.stdin.flush()
                except (OSError, EOFError, ValueError, paramiko.SSHException):
                    pass
                finally:
                    try:
                        proc.stdin.close()
                    except (OSError, ValueError):
                        pass

            def forward(stream, send):
                try:
                    for chunk in iter(lambda: stream.read1(65536), b""):
                        send(chunk)
                except (OSError, EOFError, paramiko.SSHException):
                    pass

            stdin_thread = threading.Thread(target=feed_stdin, daemon=True)
            stderr_thread = threading.Thread(target=forward, args=(proc.stderr, channel.sendall_stderr), daemon=True)
            stdin_thread.start()
            stderr_thread.start()
            forward(proc.stdout, channel.sendall)
            stderr_thread.join()
            exit_code = proc.wait()
    except (OSError, ValueError):
        # A command that exits without reading its input makes closing its stdin fail.
        pass
    finally:
        try:
            channel.send_exit_status(exit_code)
            channel.close()
        except (OSError, EOFError, paramiko.SSHException):
            pass


@pytest.fixture(name="ssh_server")
def fixture_ssh_server(tmp_path):
    """Start the server and return the SshClient arguments that connect to it."""
    key_path = tmp_path / "id_ed25519"
    client_key = _write_key(key_path)
    host_key = _write_key(tmp_path / "host_ed25519")
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen()
    transports = []

    def serve():
        while True:
            try:
                conn, _ = listener.accept()
            except OSError:
                return
            transport = paramiko.Transport(conn)
            transport.add_server_key(host_key)
            transport.start_server(server=_Server(client_key))
            transports.append(transport)

    threading.Thread(target=serve, daemon=True).start()
    yield {"host": "127.0.0.1", "port": listener.getsockname()[1], "key": str(key_path), "user": "test"}
    listener.close()
    for transport in transports:
        transport.close()
