"""Sealed image reuse must preserve independent later writes."""
import hashlib
import json
import os
from types import SimpleNamespace

import pytest

from lattice import snapshot_capture as capture
from lattice.snapshot_index import SnapshotResourceRefusal
from ops import installer_local_rollback as rollback


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


@pytest.mark.parametrize('ready', [False, True], ids=['existing-staging', 'restore-ready'])
def test_restore_reuse_rejects_sealed_source_hardlink(tmp_path, monkeypatch, ready):
    source = tmp_path / 'lattice.sqlite3'
    source.write_bytes(b'independent sealed input')
    staged = tmp_path / 'restore.sqlite3'
    alias = tmp_path / 'candidate.sqlite3' if ready else staged
    os.link(source, alias)
    expected = digest(source)
    if ready:
        (tmp_path / 'restore-ready.json').write_text(json.dumps(
            {'candidate': alias.name, 'image_sha256': expected}))
    published = []
    monkeypatch.setattr(rollback, '_publish_image', lambda *args: published.append(args))
    installer = SimpleNamespace(MaintenanceRecoveryRefused=RuntimeError,
        exact_sha256=digest, sync_file=lambda _: None, sync_directory=lambda _: None)
    with pytest.raises(RuntimeError, match='independent inode'):
        rollback._stage_restore(installer, tmp_path, staged, expected)
    assert published == []
    assert digest(source) == expected


def test_clone_required_refuses_before_full_copy(tmp_path, monkeypatch):
    source, target = tmp_path / 'sealed', tmp_path / 'working'
    source.write_bytes(b'sealed bytes')
    monkeypatch.setattr(capture, '_try_clone_extent', lambda *_: False)
    with pytest.raises(SnapshotResourceRefusal, match='clone required'):
        capture.copy_extent(source, target, capture._identity(source.stat()),
            lambda: None, expected_sha=digest(source), require_clone=True)
    assert not target.exists()
    assert source.read_bytes() == b'sealed bytes'


def test_ordinary_copy_retains_fallback(tmp_path, monkeypatch):
    source, target = tmp_path / 'sealed', tmp_path / 'working'
    source.write_bytes(b'sealed bytes')
    monkeypatch.setattr(capture, '_try_clone_extent', lambda *_: False)
    expected = digest(source)
    actual, size = capture.copy_extent(source, target, capture._identity(source.stat()),
        lambda: None, expected_sha=expected)
    assert (actual, size) == (expected, len(b'sealed bytes'))
    assert source.stat().st_ino != target.stat().st_ino
    target.write_bytes(b'independent change')
    assert digest(source) == expected
