"""Synthetic independent oracles for the explicit online capture boundary."""
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import threading
import time

import pytest

from lattice import snapshot
from lattice import snapshot_capture as online
from lattice.canonical import canonical_bytes
from lattice.recovery_references import iter_referenced_blob_digests
from lattice.snapshot_index import InventoryLimits, SnapshotResourceRefusal

UNIT_LIMITS = online.CaptureLimits(checkpoint_files=1)


def source(tmp_path):
    root = tmp_path / 'source'
    root.mkdir()
    with sqlite3.connect(root / 'lattice.sqlite3') as db:
        db.executescript('CREATE TABLE fixture(n INTEGER); INSERT INTO fixture VALUES(0); CREATE TABLE context_blocks(content_sha256 TEXT,transformation_json TEXT);')
    (root / 'model-runs').mkdir()
    (root / 'model-runs' / 'a').write_bytes(b'first diagnostic tail\n')
    (root / 'model-runs' / 'b').write_bytes(b'second diagnostic tail\n')
    (root / 'acceptance' / 'empty').mkdir(parents=True)
    (root / 'durable-runs').mkdir()
    (root / 'operator-token').write_bytes(b'synthetic-token')
    return root


def blob(root, raw, *, required=True):
    digest = hashlib.sha256(raw).hexdigest()
    path = root / 'blobs' / digest[:2] / digest
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(raw)
    if required:
        with sqlite3.connect(root / 'lattice.sqlite3') as db:
            db.execute('INSERT INTO context_blocks VALUES(?,NULL)', (digest,))
    return digest, path


def interrupted(root, monkeypatch):
    real = online.copy_extent
    calls = 0
    def interrupt(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise InterruptedError('planted second-unit interruption')
        return real(*args, **kwargs)
    monkeypatch.setattr(online, 'copy_extent', interrupt)
    with pytest.raises(InterruptedError):
        snapshot.create_online_snapshot(root, reason='synthetic', limits=UNIT_LIMITS)
    monkeypatch.setattr(online, 'copy_extent', real)
    staging = next(p for p in (root / 'backups').iterdir() if p.is_dir() and not p.name.endswith('.work'))
    return staging


def state(staging):
    return sqlite3.connect(staging.with_name(staging.name + '.work') / 'state.sqlite3')


def rewrite_stream(final, name, rows):
    # Independent mutation writer; rebind outer hashes to isolate semantic checks.
    raw = b''.join(json.dumps(row, sort_keys=True, separators=(',', ':')).encode() + b'\n' for row in rows)
    (final / name).write_bytes(raw)
    manifest = json.loads((final / 'snapshot.json').read_bytes())
    descriptor = manifest['streams'][name]
    descriptor.update(sha256=hashlib.sha256(raw).hexdigest(), byte_count=len(raw), item_count=len(rows))
    inventory = [json.loads(line) for line in (final / 'inventory.jsonl').read_bytes().splitlines()]
    for item in inventory:
        if item['path'] == name:
            item.update(sha256=hashlib.sha256(raw).hexdigest(), byte_count=len(raw))
    encoded = b''.join(json.dumps(row, sort_keys=True, separators=(',', ':')).encode() + b'\n' for row in inventory)
    (final / 'inventory.jsonl').write_bytes(encoded)
    manifest['inventory'].update(sha256=hashlib.sha256(encoded).hexdigest(), byte_count=len(encoded))
    manifest['generated_object']['sources'][1]['sha256'] = hashlib.sha256(encoded).hexdigest()
    (final / 'snapshot.json').write_bytes(canonical_bytes(manifest))


@pytest.mark.oracle
def test_sealed_membership_keeps_all_roots_without_accepting_raw_tails(tmp_path):
    root = source(tmp_path)
    digest, _ = blob(root, b'required CAS')
    orphan, _ = blob(root, b'unreferenced CAS', required=False)
    final = snapshot.create_online_snapshot(root, reason='synthetic')
    manifest = snapshot.verify_snapshot(final, materialize_inventory=False)
    assert manifest['contract_version'] == 'LatticeBackup/5.0'
    assert isinstance(manifest['inventory'], dict)
    assert manifest['capture']['raw_history_accepted'] is False
    assert manifest['capture']['concurrent_creations_exhaustive'] is False
    assert (final / 'operator-token').read_bytes() == b'synthetic-token'
    assert (final / 'operator-token').stat().st_mode & 0o777 == 0o600
    assert (final / 'acceptance' / 'empty').is_dir()
    assert (final / 'durable-runs').is_dir()
    assert json.loads((final / 'recovery.jsonl').read_bytes()) == {'sha256': digest}
    assert (final / 'blobs' / orphan[:2] / orphan).read_bytes() == b'unreferenced CAS'
    # This inventory fixture deliberately has no native execution schema.
    with pytest.raises(OSError, match='native Lattice execution tables'):
        snapshot.restore_snapshot(final, tmp_path / 'restore')


@pytest.mark.oracle
@pytest.mark.parametrize('fault', ['omit', 'extra', 'duplicate', 'raw_promotion', 'missing_file', 'corrupt_file', 'retained_omit', 'execution_omit'])
def test_independent_rebound_mutations_rejected(tmp_path, fault):
    root = source(tmp_path)
    digest, _ = blob(root, b'required CAS')
    with sqlite3.connect(root / 'lattice.sqlite3') as db:
        db.execute('CREATE TABLE attempts(attempt_id TEXT,state TEXT,output_sha256 TEXT,runtime_receipt_json TEXT)')
        db.execute("INSERT INTO attempts VALUES('attempt_fixture','failed',NULL,NULL)")
    final = snapshot.create_online_snapshot(root, reason='synthetic')
    if fault in {'omit', 'extra', 'duplicate'}:
        rows = [{'sha256': digest}]
        if fault == 'omit': rows = []
        if fault == 'extra': rows.append({'sha256': '0' * 64})
        if fault == 'duplicate': rows *= 2
        rewrite_stream(final, 'recovery.jsonl', rows)
    elif fault == 'retained_omit':
        rows = [json.loads(line) for line in (final / 'retained.jsonl').read_bytes().splitlines()]
        rewrite_stream(final, 'retained.jsonl', [row for row in rows if row['path'] != 'model-runs/a'])
    elif fault == 'execution_omit':
        rewrite_stream(final, 'executions.jsonl', [])
    elif fault == 'raw_promotion':
        manifest = json.loads((final / 'snapshot.json').read_bytes())
        manifest['capture']['raw_history_accepted'] = True
        (final / 'snapshot.json').write_bytes(canonical_bytes(manifest))
    elif fault == 'missing_file':
        (final / 'blobs' / digest[:2] / digest).rename(tmp_path / 'held-out')
    else:
        (final / 'blobs' / digest[:2] / digest).write_bytes(b'corrupt')
    with pytest.raises(OSError):
        snapshot.verify_snapshot(final, materialize_inventory=False)


@pytest.mark.oracle
def test_exact_resume_retains_seal_and_completed_unit_after_source_disappears(tmp_path, monkeypatch):
    root = source(tmp_path)
    staging = interrupted(root, monkeypatch)
    with state(staging) as db:
        completed = db.execute("SELECT path,sha256 FROM files WHERE completed_at IS NOT NULL").fetchone()
    (root / completed[0]).rename(tmp_path / 'disappeared-completed-original')
    sealed_bytes = (staging / 'lattice.sqlite3').read_bytes()
    with sqlite3.connect(root / 'lattice.sqlite3') as db:
        db.execute('UPDATE fixture SET n=99')
    final = snapshot.create_online_snapshot(root, reason='synthetic', resume=staging, limits=UNIT_LIMITS)
    assert (final / 'lattice.sqlite3').read_bytes() == sealed_bytes
    assert hashlib.sha256((final / completed[0]).read_bytes()).hexdigest() == completed[1]
    with sqlite3.connect(final / 'lattice.sqlite3') as db:
        assert db.execute('SELECT n FROM fixture').fetchone() == (0,)


@pytest.mark.oracle
@pytest.mark.parametrize('fault', ['missing', 'replace', 'truncate', 'rewrite'])
def test_uncopied_version_loss_fails_generation_preserves_completed(tmp_path, monkeypatch, fault):
    root = source(tmp_path)
    staging = interrupted(root, monkeypatch)
    with state(staging) as db:
        pending = db.execute("SELECT path FROM files WHERE kind='file' AND completed_at IS NULL ORDER BY path LIMIT 1").fetchone()[0]
        done = db.execute("SELECT path,sha256 FROM files WHERE completed_at IS NOT NULL").fetchone()
    path = root / pending
    if fault in {'missing', 'replace'}:
        path.rename(tmp_path / 'old-version')
        if fault == 'replace': path.write_bytes(b'replaced')
    elif fault == 'truncate': path.write_bytes(b'')
    else: path.write_bytes(b'X' * path.stat().st_size)
    with pytest.raises(OSError):
        snapshot.create_online_snapshot(root, reason='synthetic', resume=staging, limits=UNIT_LIMITS)
    assert hashlib.sha256((staging / done[0]).read_bytes()).hexdigest() == done[1]
    status = json.loads((staging.with_name(staging.name + '.work') / 'status.json').read_bytes())
    assert status['phase'] == 'failed' and status['failed']


@pytest.mark.oracle
def test_append_extent_is_finite_and_atomic_replacement_uses_open_descriptor(tmp_path):
    source = tmp_path / 'raw'
    source.write_bytes(b'prefix')
    expected = online._identity(source.stat())
    with source.open('ab') as stream: stream.write(b'future suffix')
    calls = 0
    def replace_opened():
        nonlocal calls
        calls += 1
        if calls == 1:
            source.rename(tmp_path / 'original-open-version')
            source.write_bytes(b'replacement')
    output = tmp_path / 'extent'
    digest, count = online.copy_extent(source, output, expected, replace_opened)
    assert output.read_bytes() == b'prefix' and count == 6
    assert digest == hashlib.sha256(b'prefix').hexdigest()


@pytest.mark.oracle
def test_rename_checkpoint_interruption_recognizes_same_publication(tmp_path, monkeypatch):
    root = source(tmp_path)
    real = online.sync_directory
    failed = False
    def fail_after_rename(path):
        nonlocal failed
        if path == root / 'backups' and any(p.name[0].isdigit() for p in path.iterdir()) and not failed:
            failed = True
            raise OSError('planted parent sync interruption')
        return real(path)
    monkeypatch.setattr(online, 'sync_directory', fail_after_rename)
    with pytest.raises(OSError, match='planted'):
        snapshot.create_online_snapshot(root, reason='synthetic')
    monkeypatch.setattr(online, 'sync_directory', real)
    final = next(p for p in (root / 'backups').iterdir() if p.name[0].isdigit())
    work = next((root / 'backups').glob('*.work'))
    staging = work.with_name(work.name[:-5])
    before = (final / 'snapshot.json').read_bytes()
    assert snapshot.create_online_snapshot(root, reason='synthetic', resume=staging) == final
    assert (final / 'snapshot.json').read_bytes() == before


@pytest.mark.oracle
@pytest.mark.parametrize('budget', ['deadline', 'wal', 'disk', 'spool', 'free'])
def test_resource_refusal_preserves_last_valid_and_staging(tmp_path, budget, monkeypatch, request):
    root = source(tmp_path)
    final = snapshot.create_online_snapshot(root, reason='synthetic')
    before = (final / 'snapshot.json').read_bytes()
    backup = root / 'backups'
    previous_work = set(backup.glob('.lattice-online-*.work'))
    previous_work_bytes = {path: path.read_bytes() for work in previous_work
                           for path in work.rglob('*') if path.is_file()}
    allocated = {}
    real_mkdir = Path.mkdir

    def observe_generation_directory(path, *args, **kwargs):
        result = real_mkdir(path, *args, **kwargs)
        if path.parent == backup and path.name.startswith('.lattice-online-'):
            info = path.stat()
            allocated[path] = (info.st_dev, info.st_ino)
        return result

    monkeypatch.setattr(Path, 'mkdir', observe_generation_directory)
    options = {'deadline': {'deadline_seconds': 0.000001}, 'wal': {'max_wal_bytes': 1},
               'disk': {'max_staging_bytes': 1}, 'spool': {'max_spool_bytes': 4096}, 'free': {'min_free_bytes': 2**50}}[budget]
    if budget == 'wal':
        # An actual WAL with a held writer connection, not a fake SQLite sidecar.
        keeper = sqlite3.connect(root / 'lattice.sqlite3')
        keeper.execute('PRAGMA journal_mode=WAL')
        keeper.execute('UPDATE fixture SET n=1'); keeper.commit()
    try:
        with pytest.raises((SnapshotResourceRefusal, sqlite3.DatabaseError)) as refusal:
            snapshot.create_online_snapshot(root, reason='synthetic', limits=online.CaptureLimits(**options))
    finally:
        if budget == 'wal': keeper.close()
    assert (final / 'snapshot.json').read_bytes() == before
    assert snapshot.verify_snapshot(final)['contract_version'] == 'LatticeBackup/5.0'
    request.node.user_properties.extend([
        ('refusal', str(refusal.value)),
        ('refusal_frames', json.dumps([entry.name for entry in refusal.traceback])),
        ('allocated_generation_directories', json.dumps([str(path) for path in allocated])),
    ])
    for path, raw in previous_work_bytes.items():
        assert path.read_bytes() == raw
    # Deadline or process-wide anonymous spool observation can refuse during
    # producer hashing, before allocation. Preserve every directory actually
    # allocated, including a state database refused during schema creation.
    for path, identity in allocated.items():
        assert path.is_dir(), f'allocated generation directory lost: {path}'
        info = path.stat()
        assert (info.st_dev, info.st_ino) == identity
    assert set(backup.glob('.lattice-online-*.work')) == previous_work | {
        path for path in allocated if path.name.endswith('.work')}
    if budget not in {'deadline', 'spool'}:
        assert len(allocated) == 2
    if budget == 'spool' and not allocated:
        assert isinstance(refusal.value, SnapshotResourceRefusal)
        assert 'known/anonymous spool disk budget exceeded' in str(refusal.value)


@pytest.mark.concurrency
def test_sqlite_writer_can_commit_during_backup_and_file_copy(tmp_path, monkeypatch):
    root = source(tmp_path)
    keeper = sqlite3.connect(root / 'lattice.sqlite3')
    keeper.execute('PRAGMA journal_mode=WAL')
    keeper.execute('CREATE TABLE padding(data BLOB)')
    keeper.execute('INSERT INTO padding VALUES(zeroblob(2097152))');keeper.commit()
    gate, committed = threading.Event(), threading.Event()
    errors = []
    def writer():
        gate.wait(10)
        try:
            with sqlite3.connect(root / 'lattice.sqlite3', timeout=0.2) as db:
                db.execute('UPDATE fixture SET n=n+1')
            committed.set()
        except Exception as error: errors.append(repr(error))
    thread = threading.Thread(target=writer)
    thread.start()
    real_check = online.Capture.check
    def observe(self, **kwargs):
        if self.db_progress and not gate.is_set():
            gate.set()
            assert committed.wait(3), errors
        return real_check(self, **kwargs)
    monkeypatch.setattr(online.Capture, 'check', observe)
    try:
        final = snapshot.create_online_snapshot(root, reason='synthetic', limits=online.CaptureLimits(pages=1))
    finally:
        gate.set();thread.join(5);keeper.close()
    assert committed.is_set() and not errors
    snapshot.verify_snapshot(final)


@pytest.mark.oracle
def test_busy_source_deadline_is_explicit(tmp_path):
    root = source(tmp_path)
    blocker = sqlite3.connect(root / 'lattice.sqlite3')
    blocker.execute('BEGIN EXCLUSIVE')
    started = time.monotonic()
    try:
        with pytest.raises(SnapshotResourceRefusal, match='busy|deadline'):
            snapshot.create_online_snapshot(root, reason='synthetic', limits=online.CaptureLimits(deadline_seconds=0.2))
    finally:
        blocker.rollback();blocker.close()
    assert time.monotonic() - started < 2


@pytest.mark.oracle
def test_code_config_legacy_and_seal_mismatch_refuse_resume(tmp_path, monkeypatch):
    root = source(tmp_path)
    staging = interrupted(root, monkeypatch)
    with pytest.raises(OSError, match='binding differs'):
        snapshot.create_online_snapshot(root, reason='changed', resume=staging, limits=UNIT_LIMITS)
    with pytest.raises(OSError, match='legacy attempts'):
        snapshot.create_online_snapshot(root, reason='synthetic', resume=root / 'backups' / '.lattice-snapshot-legacy')
    (staging / 'lattice.sqlite3').write_bytes(b'bad seal')
    with pytest.raises(OSError, match='sealed database changed'):
        snapshot.create_online_snapshot(root, reason='synthetic', resume=staging, limits=UNIT_LIMITS)


@pytest.mark.oracle
def test_missing_required_live_blob_can_use_independently_hashed_history(tmp_path):
    root = source(tmp_path)
    digest, path = blob(root, b'historical required')
    first = snapshot.create_online_snapshot(root, reason='synthetic')
    path.rename(tmp_path / 'original-held-out')
    second = snapshot.create_online_snapshot(root, reason='synthetic')
    copied = second / 'blobs' / digest[:2] / digest
    assert copied.read_bytes() == b'historical required'
    assert copied.stat().st_ino != (first / 'blobs' / digest[:2] / digest).stat().st_ino
    (first / 'blobs' / digest[:2] / digest).write_bytes(b'corrupt historical reuse')
    copied.write_bytes(b'also corrupt reuse')
    with pytest.raises(OSError, match='missing blob'):
        snapshot.create_online_snapshot(root, reason='synthetic')


@pytest.mark.oracle
def test_structured_membership_and_preallocation_admission(tmp_path):
    root = source(tmp_path)
    leaf, _ = blob(root, b'leaf', required=False)
    document, path = blob(root, json.dumps({'ref': 'lattice:blob/' + leaf}).encode(), required=False)
    with sqlite3.connect(root / 'lattice.sqlite3') as db:
        db.execute('CREATE TABLE workflow_commands(command_id TEXT,state TEXT,result_sha256 TEXT,receipt_json TEXT,arguments_json TEXT)')
        db.execute("INSERT INTO workflow_commands VALUES('command','running',?,NULL,NULL)", (document,))
    final = snapshot.create_online_snapshot(root, reason='synthetic')
    assert {json.loads(line)['sha256'] for line in (final / 'recovery.jsonl').read_bytes().splitlines()} == {document, leaf}
    with sqlite3.connect(root / 'lattice.sqlite3') as db:
        db.execute('UPDATE workflow_commands SET receipt_json=?', ('"' + 'x'*1000 + '"',))
    with sqlite3.connect(root / 'lattice.sqlite3') as db:
        with pytest.raises(SnapshotResourceRefusal, match='SQLite document'):
            list(iter_referenced_blob_digests(db, root / 'blobs', limits=InventoryLimits(document_bytes=256)))
        db.execute('UPDATE workflow_commands SET receipt_json=NULL')
        with pytest.raises(SnapshotResourceRefusal, match='document exceeds'):
            list(iter_referenced_blob_digests(db, root / 'blobs', limits=InventoryLimits(document_bytes=32)))


@pytest.mark.oracle
def test_active_legacy_attempts_fail_closed_without_promoting_raw_files(tmp_path):
    root = source(tmp_path)
    with sqlite3.connect(root / 'lattice.sqlite3') as db:
        db.execute('CREATE TABLE attempts(attempt_id TEXT,state TEXT,output_sha256 TEXT,runtime_receipt_json TEXT)')
        db.execute("INSERT INTO attempts VALUES('legacy_active','running',NULL,NULL)")
    with pytest.raises(OSError, match='lack admitted evidence boundaries'):
        snapshot.create_online_snapshot(root, reason='synthetic')
    assert not any(p.name[0].isdigit() for p in (root / 'backups').iterdir())


@pytest.mark.oracle
def test_process_death_resume_preserves_completed_round_of_file_work(tmp_path):
    import subprocess
    import sys
    root = source(tmp_path)
    script = """
import os,sys
from pathlib import Path
from lattice import snapshot_capture as online
real=online.copy_extent
calls=0
def stop(*args,**kwargs):
    global calls
    calls+=1
    if calls==2: os._exit(37)
    return real(*args,**kwargs)
online.copy_extent=stop
online.create_online_snapshot(Path(sys.argv[1]),reason='synthetic',limits=online.CaptureLimits(checkpoint_files=1))
"""
    result = subprocess.run([sys.executable, '-c', script, str(root)], capture_output=True, text=True, timeout=20)
    assert result.returncode == 37, result.stderr
    staging = next(p for p in (root / 'backups').iterdir() if not p.name.endswith('.work'))
    with state(staging) as db:
        completed = db.execute("SELECT path,sha256 FROM files WHERE completed_at IS NOT NULL").fetchall()
    assert len(completed) == 1
    final = snapshot.create_online_snapshot(root, reason='synthetic', resume=staging, limits=UNIT_LIMITS)
    assert hashlib.sha256((final / completed[0][0]).read_bytes()).hexdigest() == completed[0][1]


@pytest.mark.oracle
def test_hash_admission_rejects_fifo_and_symlink_before_reading(tmp_path):
    fifo = tmp_path / 'fifo'
    os.mkfifo(fifo)
    with pytest.raises(OSError, match='not a regular file'):
        online._hash(fifo)
    link = tmp_path / 'link'
    link.symlink_to(fifo)
    with pytest.raises(OSError):
        online._hash(link)


@pytest.mark.oracle
def test_online_subject_binding_is_not_interchangeable(tmp_path):
    root = source(tmp_path)
    final = snapshot.create_online_snapshot(root, reason='synthetic')
    manifest = json.loads((final / 'snapshot.json').read_bytes())
    manifest['generated_object']['subject'] = 'unrelated-subject'
    (final / 'snapshot.json').write_bytes(canonical_bytes(manifest))
    with pytest.raises(OSError, match='contract differs'):
        snapshot.verify_snapshot(final)


@pytest.mark.oracle
def test_manifest_temporary_interruption_resumes_exact_generation(tmp_path, monkeypatch):
    root = source(tmp_path)
    real = online.os.replace
    temporary = None
    def stop(source, destination):
        nonlocal temporary
        if Path(destination).name == 'snapshot.json':
            temporary = Path(source)
            raise InterruptedError('manifest temporary synchronized before replacement')
        return real(source, destination)
    monkeypatch.setattr(online.os, 'replace', stop)
    with pytest.raises(InterruptedError, match='manifest temporary'):
        snapshot.create_online_snapshot(root, reason='synthetic')
    staging = next(p for p in (root / 'backups').iterdir() if not p.name.endswith('.work'))
    with state(staging) as db:
        completed = db.execute('SELECT path,sha256,byte_count,completed_at FROM files WHERE completed_at IS NOT NULL ORDER BY path').fetchall()
        artifact = db.execute("SELECT value FROM meta WHERE key='artifact_id'").fetchone()[0]
    seal = online._hash(staging / 'lattice.sqlite3')
    assert temporary.is_file()
    monkeypatch.setattr(online.os, 'replace', real)
    final = snapshot.create_online_snapshot(root, reason='synthetic', resume=staging)
    assert temporary.is_file() and temporary.parent == staging.with_name(staging.name + '.work')
    assert online._hash(final / 'lattice.sqlite3') == seal
    with state(staging) as db:
        assert db.execute('SELECT path,sha256,byte_count,completed_at FROM files WHERE completed_at IS NOT NULL ORDER BY path').fetchall() == completed
        assert db.execute("SELECT value FROM meta WHERE key='artifact_id'").fetchone()[0] == artifact
    snapshot.verify_snapshot(final)


@pytest.mark.oracle
def test_real_store_import_admission_identity_and_omission(tmp_path):
    from lattice import LatticeConfig, LatticeStore
    from lattice.contracts import ProjectCreate
    root = tmp_path / 'real-store'
    store = LatticeStore(LatticeConfig(data_root=root, axisvi_root=None))
    project = store.create_project(ProjectCreate(title='Synthetic import', purpose='Membership oracle'))
    receipt = store.claim_conversation_import(project_id=project['project_id'], conversation_id='fixture-conversation',
        provider='synthetic', transcript_sha256=hashlib.sha256(b'transcript').hexdigest(),
        refs_sha256=hashlib.sha256(b'refs').hexdigest(), boot_id='fixture-boot')
    # Admission response is retained independently of capture/enumeration.
    admission = tmp_path / 'import-admission.json'
    admission.write_text(json.dumps(receipt, sort_keys=True))
    final = snapshot.create_online_snapshot(root, reason='synthetic')
    rows = [json.loads(line) for line in (final / 'executions.jsonl').read_bytes().splitlines()]
    oracle = json.loads(admission.read_text())
    expected = {'table': 'conversation_imports', 'id': oracle['import_id'], 'state': 'running', 'disposition': 'historical-detached'}
    assert expected in rows
    assert snapshot.verify_snapshot(final)['active_work']['imports'] == 1
    rewrite_stream(final, 'executions.jsonl', [row for row in rows if row != expected])
    with pytest.raises(OSError, match='execution membership omitted'):
        snapshot.verify_snapshot(final)


@pytest.mark.oracle
@pytest.mark.parametrize('boundary', ['before_payload_barrier', 'after_payload_barrier'])
def test_batch_completion_is_not_visible_before_payload_publication(tmp_path, monkeypatch, boundary):
    root = source(tmp_path)
    real = online.sync_checkpoint
    def interrupt(staging, files, directories):
        with state(staging) as db:
            assert db.execute('SELECT count(*) FROM files WHERE completed_at IS NOT NULL').fetchone()[0] == 0
        assert len(files) == 2
        if boundary == 'after_payload_barrier':
            real(staging, files, directories)
        raise InterruptedError(boundary)
    monkeypatch.setattr(online, 'sync_checkpoint', interrupt)
    limits = online.CaptureLimits(checkpoint_files=2)
    with pytest.raises(InterruptedError, match=boundary):
        snapshot.create_online_snapshot(root, reason='synthetic', limits=limits)
    staging = next(p for p in (root / 'backups').iterdir() if not p.name.endswith('.work'))
    with state(staging) as db:
        assert db.execute('SELECT count(*) FROM files WHERE completed_at IS NOT NULL').fetchone()[0] == 0
    monkeypatch.setattr(online, 'sync_checkpoint', real)
    final = snapshot.create_online_snapshot(root, reason='synthetic', limits=limits, resume=staging)
    snapshot.verify_snapshot(final)


@pytest.mark.oracle
def test_completed_batch_survives_death_before_next_batch(tmp_path):
    import subprocess
    import sys
    root = source(tmp_path)
    script = """
import os,sys
from pathlib import Path
from lattice import snapshot_capture as online
real=online.copy_extent
calls=0
def stop(*args,**kwargs):
    global calls
    calls+=1
    if calls==3: os._exit(39)
    return real(*args,**kwargs)
online.copy_extent=stop
online.create_online_snapshot(Path(sys.argv[1]),reason='synthetic',limits=online.CaptureLimits(checkpoint_files=2))
"""
    result = subprocess.run([sys.executable, '-c', script, str(root)], capture_output=True, text=True, timeout=20)
    assert result.returncode == 39, result.stderr
    staging = next(p for p in (root / 'backups').iterdir() if not p.name.endswith('.work'))
    with state(staging) as db:
        completed = db.execute('SELECT path,sha256,byte_count,completed_at FROM files WHERE completed_at IS NOT NULL ORDER BY path').fetchall()
    assert len(completed) == 2
    seal = online._hash(staging / 'lattice.sqlite3')
    for ordinal, row in enumerate(completed):
        (root / row[0]).rename(tmp_path / f'held-completed-{ordinal}')
    final = snapshot.create_online_snapshot(root, reason='synthetic', limits=online.CaptureLimits(checkpoint_files=2), resume=staging)
    assert online._hash(final / 'lattice.sqlite3') == seal
    with state(staging) as db:
        for row in completed:
            assert db.execute('SELECT path,sha256,byte_count,completed_at FROM files WHERE path=?', (row[0],)).fetchone() == row


@pytest.mark.oracle
def test_resumed_status_counts_only_new_durable_work_in_process_rate(tmp_path, monkeypatch):
    root = source(tmp_path)
    staging = interrupted(root, monkeypatch)
    with state(staging) as db:
        retained = db.execute('SELECT path,sha256,byte_count,completed_at FROM files WHERE completed_at IS NOT NULL').fetchall()
    assert len(retained) == 1
    capture = online.Capture(root, root / 'backups', staging, UNIT_LIMITS, InventoryLimits(), 'synthetic', None)
    try:
        checkpoint = capture.get('checkpoint')
        created_at, sealed_at = capture.get('created_at'), capture.get('sealed_at')
        # Inspect immediately after reopening, before any retained-file rehash or copy.
        with monkeypatch.context() as guard:
            def forbid(*args, **kwargs):
                raise AssertionError('resume status must precede retained-file validation/copy')
            guard.setattr(online, '_hash', forbid)
            guard.setattr(online, 'copy_extent', forbid)
            capture.status()
        status = json.loads((capture.work / 'status.json').read_bytes())
        assert status['files_per_second'] == 0
        assert status['newly_completed_files'] == status['newly_completed_bytes'] == 0
        assert status['completed_files'] == 1 and status['remaining_files'] == 2
        assert status['completed_bytes'] == retained[0][2]
        assert status['latest_durable_checkpoint'] == checkpoint
        assert status['eta_seconds'] is None

        capture.copy_files()
        capture.reconcile()
        capture.status()
        status = json.loads((capture.work / 'status.json').read_bytes())
        assert status['completed_files'] == 3 and status['remaining_files'] == 0
        assert status['newly_completed_files'] == 2
        assert status['newly_completed_bytes'] == status['completed_bytes'] - retained[0][2]
        assert status['files_per_second'] == pytest.approx(2 / status['elapsed_seconds'])
        assert capture.get('created_at') == created_at and capture.get('sealed_at') == sealed_at
        assert capture.db.execute('SELECT path,sha256,byte_count,completed_at FROM files WHERE path=?', (retained[0][0],)).fetchone() == retained[0]
    finally:
        capture.db.close()


@pytest.mark.oracle
def test_published_generation_resume_reports_no_new_completions(tmp_path):
    root = source(tmp_path)
    final = snapshot.create_online_snapshot(root, reason='synthetic')
    work = next((root / 'backups').glob('*.work'))
    first = json.loads((work / 'status.json').read_bytes())
    manifest = (final / 'snapshot.json').read_bytes()
    assert first['newly_completed_files'] == first['completed_files'] == 3
    assert first['newly_completed_bytes'] == first['completed_bytes']
    assert first['files_per_second'] == pytest.approx(3 / first['elapsed_seconds'])
    assert snapshot.create_online_snapshot(root, reason='synthetic', resume=work.with_name(work.name[:-5])) == final
    resumed = json.loads((work / 'status.json').read_bytes())
    assert resumed['files_per_second'] == 0
    assert resumed['newly_completed_files'] == resumed['newly_completed_bytes'] == 0
    for key in ('artifact_id', 'completed_files', 'completed_bytes', 'remaining_files', 'latest_durable_checkpoint', 'latest_result'):
        assert resumed[key] == first[key]
    assert resumed['phase'] == 'complete' and resumed['eta_seconds'] is None
    assert (final / 'snapshot.json').read_bytes() == manifest


@pytest.mark.oracle
def test_status_is_incremental_and_reconciliation_ignores_counter_claim(tmp_path, monkeypatch):
    root = source(tmp_path)
    final = snapshot.create_online_snapshot(root, reason='synthetic')
    work = next((root / 'backups').glob('*.work'))
    staging = work.with_name(work.name[:-5])
    capture = online.Capture(root, root / 'backups', staging, online.CaptureLimits(), InventoryLimits(), 'synthetic', None)
    try:
        expected = capture.complete
        capture.complete += 100
        capture.reconcile()
        assert capture.complete == expected == 3
        def forbid(*args, **kwargs):
            raise AssertionError('ordinary status must not walk trees or aggregate files')
        monkeypatch.setattr(online.SnapshotIndex, 'walk', forbid)
        capture.status()
        status = json.loads((work / 'status.json').read_bytes())
        assert status['completed_files'] == 3 and status['remaining_files'] == 0
        assert status['staging_bytes'] >= sum(p.stat().st_size for p in final.rglob('*') if p.is_file())
    finally:
        capture.db.close()


@pytest.mark.oracle
@pytest.mark.parametrize('cloned', [True, False])
def test_clone_and_copy_have_same_finite_extent_and_address_oracle(tmp_path, monkeypatch, cloned):
    path = tmp_path / 'source'
    path.write_bytes(b'prefix')
    expected = online._identity(path.stat())
    with path.open('ab') as output:
        output.write(b'suffix')
    def clone(descriptor, target):
        if not cloned:
            return False
        target.write_bytes(os.pread(descriptor, 100, 0))
        return True
    monkeypatch.setattr(online, '_try_clone_extent', clone)
    target = tmp_path / 'target'
    digest = hashlib.sha256(b'prefix').hexdigest()
    assert online.copy_extent(path, target, expected, lambda: None, expected_sha=digest) == (digest, 6)
    assert target.read_bytes() == b'prefix'
    path.write_bytes(b'future')
    assert target.read_bytes() == b'prefix' and target.stat().st_ino != path.stat().st_ino
    with pytest.raises(OSError, match='content-addressed'):
        online.copy_extent(path, tmp_path / 'bad-address', online._identity(path.stat()), lambda: None, expected_sha=digest)


@pytest.mark.oracle
def test_manifest_temporary_process_death_keeps_exact_seal_and_completed_files(tmp_path):
    import subprocess
    import sys
    root = source(tmp_path)
    script = """
import os,sys
from pathlib import Path
from lattice import snapshot_capture as online
real=online.os.replace
def stop(source,destination):
    if Path(destination).name=='snapshot.json': os._exit(41)
    return real(source,destination)
online.os.replace=stop
online.create_online_snapshot(Path(sys.argv[1]),reason='synthetic')
"""
    result = subprocess.run([sys.executable, '-c', script, str(root)], capture_output=True, text=True, timeout=20)
    assert result.returncode == 41, result.stderr
    work = next((root / 'backups').glob('*.work'))
    staging = work.with_name(work.name[:-5])
    temporaries = list(work.glob('snapshot.json.*.tmp'))
    assert len(temporaries) == 1
    retained_manifest = json.loads(temporaries[0].read_bytes())
    seal = online._hash(staging / 'lattice.sqlite3')
    with state(staging) as db:
        completed = db.execute('SELECT path,sha256,byte_count,completed_at FROM files WHERE completed_at IS NOT NULL ORDER BY path').fetchall()
    final = snapshot.create_online_snapshot(root, reason='synthetic', resume=staging)
    assert json.loads((final / 'snapshot.json').read_bytes())['generated_object']['artifact_id'] == retained_manifest['generated_object']['artifact_id']
    assert temporaries[0].is_file() and online._hash(final / 'lattice.sqlite3') == seal
    with state(staging) as db:
        assert db.execute('SELECT path,sha256,byte_count,completed_at FROM files WHERE completed_at IS NOT NULL ORDER BY path').fetchall() == completed


@pytest.mark.oracle
def test_fallback_batch_barriers_cover_files_and_directories_before_drive_flush(tmp_path, monkeypatch):
    from lattice import durability
    root = tmp_path / 'payload'
    root.mkdir()
    paths = [root / 'a', root / 'b']
    for path in paths:
        path.write_bytes(b'payload')
    events = []
    monkeypatch.setattr(durability, 'sync_volume', lambda root: False)
    def fsync(descriptor):
        events.append(('fsync', os.fstat(descriptor).st_ino))
    monkeypatch.setattr(durability.os, 'fsync', fsync)
    monkeypatch.setattr(durability, 'sync_file', lambda descriptor: events.append(('drive', os.fstat(descriptor).st_ino)))
    durability.sync_checkpoint(root, paths, {root})
    assert events == [('fsync', path.stat().st_ino) for path in paths] + [('fsync', root.stat().st_ino), ('drive', paths[-1].stat().st_ino)]


@pytest.mark.oracle
def test_failed_completion_transaction_is_rolled_back_before_failure_receipt(tmp_path, monkeypatch):
    root = source(tmp_path)
    real = online.Capture.barrier
    failed = False
    def fail(self):
        nonlocal failed
        if not failed and self.db.execute('SELECT count(*) FROM files WHERE completed_at IS NOT NULL').fetchone()[0]:
            failed = True
            raise OSError('planted completion commit refusal')
        return real(self)
    monkeypatch.setattr(online.Capture, 'barrier', fail)
    with pytest.raises(OSError, match='completion commit'):
        snapshot.create_online_snapshot(root, reason='synthetic')
    work = next((root / 'backups').glob('*.work'))
    with sqlite3.connect(work / 'state.sqlite3') as db:
        assert db.execute('SELECT count(*) FROM files WHERE completed_at IS NOT NULL').fetchone()[0] == 0
    monkeypatch.setattr(online.Capture, 'barrier', real)
    snapshot.create_online_snapshot(root, reason='synthetic', resume=work.with_name(work.name[:-5]))


@pytest.mark.oracle
@pytest.mark.parametrize('failure', ['unsupported', 'io', 'partial'])
def test_clone_refusal_falls_back_only_without_partial_output(tmp_path, monkeypatch, failure):
    import errno
    target = tmp_path / 'clone'
    def operation(*args):
        if failure == 'partial':
            target.write_bytes(b'interrupted bytes retained')
        online.ctypes.set_errno(errno.EIO if failure == 'io' else errno.ENOTSUP)
        return -1
    monkeypatch.setattr(online.sys, 'platform', 'darwin')
    monkeypatch.setattr(online, '_clone_operation', lambda: operation)
    if failure == 'unsupported':
        assert online._try_clone_extent(0, target) is False
    else:
        with pytest.raises(OSError):
            online._try_clone_extent(0, target)
        if failure == 'partial':
            assert target.read_bytes() == b'interrupted bytes retained'
