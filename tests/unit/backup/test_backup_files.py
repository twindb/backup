"""Exercise tar's final status through the file backup loop and a consuming destination."""

import gzip
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from twindb_backup.backup import backup_files
from twindb_backup.configuration.compression import CompressionConfig
from twindb_backup.source.file_source import FileSource


@pytest.mark.timeout(15, method="thread")
@pytest.mark.parametrize("exit_code", [1, 2])
def test_tar_status_after_streaming(tmp_path, monkeypatch, exit_code):
    """Only a warning lets the destination finish and the next directory start."""
    # Stand in for tar cf - DIRECTORY. Only the first directory has a problem.
    tar = tmp_path / "tar"
    tar.write_text('#!/bin/sh\nprintf "%s" "$3"\n' f'if [ "$3" = /first ]; then exit {exit_code}; fi\n')
    tar.chmod(0o755)
    monkeypatch.setenv("PATH", str(tmp_path), prepend=":")
    consumed = []
    saved = []

    def save(stream, key):
        with stream as reader:
            consumed.append(gzip.decompress(reader.read()))
        saved.append(key)

    config = SimpleNamespace(
        backup_dirs=["/first", "/second"],
        tar_options=None,
        compression=CompressionConfig(program="gzip"),
        gpg=None,
        keep_local_path=None,
        destination=lambda: SimpleNamespace(save=save),
        exporter=Mock(),
    )
    with patch.object(FileSource, "apply_retention_policy") as retention:
        if exit_code == 1:
            backup_files("daily", config)
            assert consumed == [b"/first", b"/second"]
            assert len(saved) == 2
            assert retention.call_count == 2
            config.exporter.export.assert_called_once()
        else:
            with pytest.raises(SystemExit) as exc_info:
                backup_files("daily", config)
            assert exc_info.value.code == 1
            assert consumed == [b"/first"]
            assert not saved
            retention.assert_not_called()
            config.exporter.export.assert_not_called()
