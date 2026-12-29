"""Check the modes of what the local destination writes. It holds the copies in keep_local_path."""

import os
import stat

from twindb_backup.destination.local import Local


def test_files_are_private(tmp_path, shared_umask):
    """Only the owner can read a saved copy, a status file or the directory that the tool makes."""
    root = tmp_path / "backup" / "local"
    dst = Local(str(root))

    dst.write("status", "status")
    with open(os.devnull, "rb") as handler:
        dst.save(handler, "copy")

    assert dst.read("status") == "status"
    modes = {path.name: stat.S_IMODE(path.stat().st_mode) for path in [root.parent, root, *root.iterdir()]}
    assert modes == {"backup": 0o700, "local": 0o700, "status": 0o600, "copy": 0o600}
    assert os.umask(shared_umask) == shared_umask
