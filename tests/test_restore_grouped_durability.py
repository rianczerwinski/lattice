"""Planted legacy bytes and durability ordering, without native backup work."""
import gzip
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import sys
from types import SimpleNamespace

import pytest

from lattice import durability, snapshot


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()


def census(root):
    return {p.relative_to(root).as_posix(): (hashlib.sha256(p.read_bytes()).hexdigest(), p.stat().st_mode & 0o777)
            for p in root.rglob('*') if p.is_file()}


def fixture(root, version=4):
    root.mkdir()
    original = root.parent / 'original.sqlite3'
    with sqlite3.connect(original) as db:
        db.execute('CREATE TABLE planted(value TEXT)')
        db.execute("INSERT INTO planted VALUES ('independent bytes')")
    raw = original.read_bytes()
    (root / ('lattice.sqlite3.gz' if version >= 3 else 'lattice.sqlite3')).write_bytes(
        gzip.compress(raw, mtime=0) if version >= 3 else raw)
    for i in range(8):
        target = root / f'blobs/branch{i // 2}/file{i}'
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(f'exact {i}\n'.encode())
        target.chmod(0o640 if i % 2 else 0o600)
    rows = [{'path': p.relative_to(root).as_posix(), 'byte_count': p.stat().st_size,
             'sha256': hashlib.sha256(p.read_bytes()).hexdigest(), 'mode': p.stat().st_mode & 0o777}
            for p in sorted(root.rglob('*')) if p.is_file()]
    envelope = dict(contract_version=1, role='snapshot', kind='lattice-backup',
        schema={'name':'lattice-backup', 'version':version},
        artifact_id='artifact:12345678-1234-1234-1234-123456789abc', generated_at='20261111T110000',
        producer={'name':'lattice', 'version':'0.1.0'}, subject='lattice:canonical-runtime-state',
        sources=[{'ref':'synthetic:restore25', 'revision':'planted', **({'sha256':None} if version >= 2 else {})}])
    manifest = {'contract_version':f'LatticeBackup/{version}.0', 'generated_object':envelope, 'inventory':rows}
    if version >= 3:
        manifest['database'] = {'path':'lattice.sqlite3.gz', 'encoding':'gzip',
            'sha256':hashlib.sha256(raw).hexdigest(), 'byte_count':len(raw)}
    if version == 4:
        inventory = b''.join(encoded(row) + b'\n' for row in rows)
        (root/'inventory.jsonl').write_bytes(inventory)
        manifest['inventory'] = {'path':'inventory.jsonl', 'encoding':'canonical-jsonl-v1',
            'sha256':hashlib.sha256(inventory).hexdigest(), 'byte_count':len(inventory), 'item_count':len(rows)}
    (root/'snapshot.json').write_bytes(encoded(manifest))
    return manifest, rows


@pytest.fixture(autouse=True)
def retained_and_local(monkeypatch):
    # Keep failed private payloads as evidence; never touch a production volume
    # barrier. The helper's real fallback logic is exercised with local fsync.
    monkeypatch.setattr(snapshot.shutil, 'rmtree', lambda *_a, **_k: None)
    monkeypatch.setattr(durability, 'sync_volume', lambda _p: False)
    # Intercepted command sentinel: never a native command on the host kernel.
    monkeypatch.setattr(durability, 'fcntl', SimpleNamespace(F_FULLFSYNC=object(), fcntl=lambda *_a: 0))
    monkeypatch.setattr(durability, 'os', SimpleNamespace(**vars(os)))
    monkeypatch.setattr(snapshot, '_try_clone_regular', lambda *_a: False)


@pytest.mark.parametrize('platform,version,volume,clone', [
    ('darwin',1,False,False),('darwin',2,True,True),('darwin',3,False,True),('darwin',4,True,False),
    ('linux',1,False,False),('linux',2,False,True),('linux',3,False,True),('linux',4,False,False),
])
def test_exact_restore_groups_barriers_before_publication(tmp_path, monkeypatch, platform, version, volume, clone):
    host_platform = sys.platform
    monkeypatch.setattr(durability, 'sys', SimpleNamespace(platform=platform))
    source, destination = tmp_path/'source', tmp_path/'restored'
    manifest, rows = fixture(source, version)
    original = census(source)
    wanted = {r['path']:r for r in rows if not r['path'].endswith('.gz')}
    copied = {k:v for k,v in wanted.items() if version < 3 or k != 'lattice.sqlite3'}
    events, groups, covered = [], [], set()
    # The baseline lacks the new batch helper: leave its per-file behavior
    # running so the independent publication assertion rejects that route.
    if hasattr(snapshot, '_RestoreBatch'):
        monkeypatch.setattr(snapshot._RestoreBatch, 'max_files', 3)
    monkeypatch.setattr(durability, 'sync_volume', lambda p: events.append(('volume', str(p))) or volume)
    if clone:
        def clone_copy(src, dst):
            dst.write_bytes(src.read_bytes())
            return True
        monkeypatch.setattr(snapshot, '_try_clone_regular', clone_copy)
    fullsync, flushed = [], []
    def full_flush(descriptor, command):
        assert command is durability.fcntl.F_FULLFSYNC
        fullsync.append('fullsync')
    monkeypatch.setattr(durability.fcntl, 'fcntl', full_flush)
    def fsync(descriptor):
        item = os.fstat(descriptor)
        flushed.append((item.st_dev, item.st_ino))
        os.fsync(descriptor)
    monkeypatch.setattr(durability.os, 'fsync', fsync)
    checkpoint = durability.sync_checkpoint
    def barrier(root, files, directories):
        assert not destination.exists()
        assert census(source) == original
        paths = [p.relative_to(root).as_posix() for p in files]
        assert 1 <= len(paths) <= 3
        assert root in directories
        for path in files:
            rel = path.relative_to(root).as_posix()
            assert hashlib.sha256(path.read_bytes()).hexdigest() == copied[rel]['sha256']
            assert path.stat().st_mode & 0o777 == copied[rel]['mode']
            assert path.parent in directories
        before, before_flush = len(fullsync), len(flushed)
        checkpoint(root, files, directories)
        assert len(fullsync) - before == (1 if platform == 'darwin' and not volume else 0)
        if not volume:
            required = {(p.stat().st_dev, p.stat().st_ino) for p in [*files, *directories]}
            assert required <= set(flushed[before_flush:]), 'checkpoint omitted a file or directory fsync'
        groups.append(paths)
        covered.update(paths)
        events.append(('barrier', paths))
    monkeypatch.setattr(snapshot, '_sync_checkpoint', barrier, raising=False)
    replace = snapshot.os.replace
    def publish(staging, target):
        if Path(target) == destination:
            assert covered == set(copied), 'publication lacked grouped payload durability'
            assert events[-1][0] == 'directories'
            assert not destination.exists()
            events.append(('publish', str(target)))
        return replace(staging, target)
    monkeypatch.setattr(snapshot.os, 'replace', publish)
    sync_dirs = snapshot._sync_tree_directories
    def directories(root):
        sync_dirs(root)
        events.append(('directories', str(root)))
    monkeypatch.setattr(snapshot, '_sync_tree_directories', directories)
    parent_sync = snapshot._sync_directory
    def parent(path):
        assert destination.exists()
        parent_sync(path)
        events.append(('parent', str(path)))
    monkeypatch.setattr(snapshot, '_sync_directory', parent)
    result = snapshot.restore_snapshot(source, destination)
    assert result['inventory'] == rows
    assert len(groups) == (len(copied) + 2) // 3
    # Compressed verification and decompression retain their own one-file
    # barriers (two total). Per-payload fullsync must not sneak back in.
    expected = (0 if volume else len(groups)) + (2 if version >= 3 else 0)
    assert len(fullsync) == (expected if platform == 'darwin' else 0)
    assert sys.platform == host_platform
    assert events[-2][0] == 'publish' and events[-1][0] == 'parent'
    assert census(source) == original
    for rel,row in copied.items():
        assert hashlib.sha256((destination/rel).read_bytes()).hexdigest() == row['sha256']
    with sqlite3.connect(destination/'lattice.sqlite3') as db:
        assert db.execute('SELECT value FROM planted').fetchall() == [('independent bytes',)]


def test_byte_and_directory_quanta_do_not_reject_large_files(tmp_path, monkeypatch):
    root, source = tmp_path/'out', tmp_path/'input'
    root.mkdir(); source.write_bytes(b'ab')
    monkeypatch.setattr(snapshot._RestoreBatch, 'max_bytes', 5)
    monkeypatch.setattr(snapshot._RestoreBatch, 'max_directories', 3)
    groups = []
    monkeypatch.setattr(snapshot, '_sync_checkpoint', lambda _r, f, d: groups.append((list(f),set(d))))
    batch = snapshot._RestoreBatch(root)
    for i in range(5):
        batch.copy(source, root/f'dir{i}/data', {'byte_count':2,'mode':0o600})
    source.write_bytes(b'oversized')
    batch.copy(source, root/'large', {'byte_count':9,'mode':0o600})
    batch.flush()
    assert [len(f) for f,d in groups] == [2,2,1,1]
    assert all(len(d) <= 3 for f,d in groups)
    assert (root/'large').read_bytes() == b'oversized'
    assert batch.files == [] and batch.byte_count == 0


def test_directory_quantum_flushes_independently_of_bytes(tmp_path, monkeypatch):
    root, source = tmp_path/'out', tmp_path/'input'
    root.mkdir(); source.write_bytes(b'x')
    monkeypatch.setattr(snapshot._RestoreBatch, 'max_directories', 3)
    groups = []
    monkeypatch.setattr(snapshot, '_sync_checkpoint', lambda _r, f, d: groups.append((list(f),set(d))))
    batch = snapshot._RestoreBatch(root)
    for i in range(5):
        batch.copy(source, root/f'dir{i}/data', {'byte_count':1,'mode':0o600})
    batch.flush()
    assert [len(f) for f,d in groups] == [2,2,1]
    assert all(len(d) <= 3 for f,d in groups)


@pytest.mark.parametrize('fault', ['barrier','corrupt-after-copy','missing-after-copy','copy-byte-proof','directories'])
def test_failure_never_publishes_or_changes_source(tmp_path, monkeypatch, fault):
    source, destination = tmp_path/'source', tmp_path/'restored'
    fixture(source)
    original = census(source)
    cleanups = []
    monkeypatch.setattr(snapshot.shutil, 'rmtree',
        lambda p, **_kwargs: cleanups.append(p) if Path(p).name.startswith('.restored.restore-') else None)
    def barrier(_root, files, _directories):
        if fault == 'barrier':
            raise OSError('planted barrier failure')
        if fault == 'corrupt-after-copy':
            files[0].write_bytes(b'changed')
        if fault == 'missing-after-copy':
            # Preserve the omitted bytes as evidence outside the payload.
            files[0].rename(tmp_path/'omitted')
    monkeypatch.setattr(snapshot, '_sync_checkpoint', barrier)
    if fault == 'copy-byte-proof':
        def corrupt_clone(_source, target):
            target.write_bytes(b'wrong copied bytes')
            return True
        monkeypatch.setattr(snapshot, '_try_clone_regular', corrupt_clone)
    if fault == 'directories':
        def fail(_root):
            raise OSError('planted directory failure')
        monkeypatch.setattr(snapshot, '_sync_tree_directories', fail)
    with pytest.raises(OSError) as raised:
        snapshot.restore_snapshot(source, destination)
    assert not destination.exists()
    assert census(source) == original
    assert cleanups == [], 'completed staging work must not be discarded'
    retained = list(tmp_path.glob('.restored.restore-*'))
    assert len(retained) == 1 and retained[0].is_dir()
    assert str(retained[0]) in ' '.join(raised.value.__notes__)


def test_disposable_restore_does_not_gain_durable_batch_work(tmp_path, monkeypatch):
    source, destination = tmp_path/'source', tmp_path/'restored'
    fixture(source, 2)
    def forbidden(*_a):
        raise AssertionError('disposable restore gained durable barrier')
    monkeypatch.setattr(snapshot, '_sync_checkpoint', forbidden)
    snapshot._restore_snapshot(source, destination, durable=False)
    assert (destination/'lattice.sqlite3').exists()


def test_fallback_flushes_every_file_and_directory_before_drive_barrier(tmp_path, monkeypatch):
    root = tmp_path/'batch'; root.mkdir()
    files = [root/'a', root/'b']
    for path in files: path.write_bytes(b'x')
    events = []
    inodes = {p.stat().st_ino:p.name for p in files}
    monkeypatch.setattr(durability.os, 'fsync', lambda fd: events.append(('file', inodes[os.fstat(fd).st_ino])))
    monkeypatch.setattr(durability, 'sync_directory', lambda p: events.append(('directory', p)))
    monkeypatch.setattr(durability, 'sync_file', lambda fd: events.append(('drive', inodes[os.fstat(fd).st_ino])))
    durability.sync_checkpoint(root, files, {root})
    assert events == [('file','a'),('file','b'),('directory',root),('drive','b')]
