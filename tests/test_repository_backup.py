"""Independent semantic omissions and native source-free baseline recovery."""
import json
import sqlite3

import pytest

from lattice import snapshot
from lattice.repository_backup import RepositoryBackups
from lattice.repository_checkpoint import Checkpoints
from lattice.snapshot_repository import Repository, RepositoryLimits, sha
from ops.source_verification import native_restic
from test_snapshot_independent import rebind


@pytest.fixture
def backend(tmp_path):
    repo = Repository.initialize(tmp_path/'repo',tmp_path/'kit',tmp_path/'control',
        binary=native_restic(),
        limits=RepositoryLimits(batch_bytes=32768,large_file_bytes=32*1024*1024,command_seconds=40,min_free_bytes=1024))
    store = Checkpoints(repo)
    yield store
    store.close()


def test_semantic_baseline_large_database_source_free_detached_recovery(lattice_env,tmp_path,backend):
    from conftest import completed_invocation
    from test_snapshot_restore_boundary import pending
    from test_snapshot_active import provider
    completed_invocation(lattice_env,'Exact completed request','Exact completed answer')
    conversation_id, sent = pending(lattice_env)
    attempt, journal, prefixes, controls = provider(lattice_env)
    root = lattice_env['config'].data_root
    (root/'model-runs/empty').mkdir(parents=True,exist_ok=True)
    raw = b'exact diagnostic prefix\n'
    (root/'model-runs/version').write_bytes(raw)
    (root/'model-runs/version').chmod(0o640)
    saved = snapshot.create_online_snapshot(root,reason='repository-baseline')
    # Backup/5 permits inventory modes; plant one independently of the online
    # producer's restrictive file creation policy.
    (saved/'model-runs/version').chmod(0o640)
    rebind(saved)
    assert (saved/'lattice.sqlite3').stat().st_size > backend.repo.limits.batch_bytes
    api = RepositoryBackups(backend)
    result = api.import_snapshot('baseline',saved)
    assert result['lattice_semantics_verified']
    previous = (backend.repo.control/'selected.json').read_bytes()
    # A rebound omission reaches independent closure semantics, not transport.
    bad = tmp_path/'bad'
    import shutil
    shutil.copytree(saved,bad)
    rows = [json.loads(line) for line in (bad/'retained.jsonl').read_bytes().splitlines()]
    rebind(bad,streams={'retained.jsonl':[row for row in rows if row['path']!='model-runs/version']})
    with pytest.raises(OSError,match='role/projection membership'):
        api.import_snapshot('omitted',bad,baseline=result['snapshot'])
    assert (backend.repo.control/'selected.json').read_bytes() == previous
    # Repository-wide unresolved evidence must survive both recovery consumers.
    from lattice.repository_verification import Scrubber
    admit = backend.repo.admit
    def unavailable(unit, inputs, *, purpose='data', operation_lease=None):
        if purpose == 'scrub':
            raise OSError('planted success resolution unavailable')
        return admit(unit, inputs, purpose=purpose, operation_lease=operation_lease)
    backend.repo.admit = unavailable
    try:
        with pytest.raises(OSError, match='planted success resolution'):
            Scrubber(backend).step(max_bytes=backend.repo.limits.large_file_bytes, max_seconds=120)
    finally:
        backend.repo.admit = admit
    saved.rename(tmp_path/'original-backup-unavailable')
    root.rename(tmp_path/'original-source-unavailable')
    recovered_repo = Repository(backend.repo.path,backend.repo.kit,tmp_path/'fresh-control',limits=backend.repo.limits)
    fresh = Checkpoints(recovered_repo)
    try:
        def stop_after_unit(phase, unit):
            if phase == 'restore-unit':
                raise InterruptedError('durable raw unit completed')
        fresh.repo.fault = stop_after_unit
        with pytest.raises(InterruptedError, match='durable raw unit'):
            RepositoryBackups(fresh).materialize(result['snapshot'],tmp_path/'raw')
        operation = tmp_path/'.raw.repository-restore'
        status = json.loads((operation/'status.json').read_bytes())
        assert status['complete_units'] == 1
        first = status['total_units']
        assert first > 1
        fresh.close()
        recovered_repo = Repository(backend.repo.path,backend.repo.kit,tmp_path/'second-fresh-control',limits=backend.repo.limits)
        fresh = Checkpoints(recovered_repo)
        original_dump = recovered_repo.dump
        first_name, raw_receipt = sqlite3.connect(operation/'state.sqlite3').execute('SELECT path,raw FROM completed').fetchone()
        forbidden_member = json.loads(raw_receipt)[2]
        def no_repeat(native, member, **kwargs):
            # Semantic layout metadata was retained before dispatch; the first
            # materialized payload must not be read again either.
            assert member != forbidden_member, 'completed Backup/5 unit downloaded again'
            return original_dump(native, member, **kwargs)
        recovered_repo.dump = no_repeat
        recovery = RepositoryBackups(fresh).restore(result['snapshot'],tmp_path/'raw',tmp_path/'detached')
        assert recovery['repository_integrity']['state'] == 'unavailable'
        assert recovery['lattice_detachment_verified']
        assert (tmp_path/'raw/model-runs/empty').is_dir()
        assert (tmp_path/'raw/model-runs/version').read_bytes() == raw
        assert (tmp_path/'raw/model-runs/version').stat().st_mode & 0o777 == 0o640
        assert recovery['conclusion']['restore_verified']
        with sqlite3.connect(tmp_path/'raw/lattice.sqlite3') as db:
            assert db.execute('SELECT count(*) FROM conversations WHERE conversation_id=?',(conversation_id,)).fetchone() == (1,)
            assert db.execute('SELECT state FROM attempts WHERE attempt_id=?',(attempt['attempt_id'],)).fetchone() == ('running',)
        with sqlite3.connect(tmp_path/'detached/lattice.sqlite3') as db:
            assert db.execute('SELECT state FROM attempts WHERE attempt_id=?',(attempt['attempt_id'],)).fetchone()[0] != 'running'
        admission_rows = [json.loads(line) for line in (tmp_path/'raw/admissions.jsonl').read_bytes().splitlines()]
        projected = [row['projection']['path'] for row in admission_rows if row.get('id') == attempt['attempt_id'] and row.get('kind') == 'channel' and row.get('channel') == 'stdout']
        assert projected, 'fixture must reach accepted provider projection'
        assert (tmp_path/'raw'/projected[0]).read_bytes() == prefixes['stdout']
    finally:
        fresh.close()


def test_large_file_streaming_bound_and_pre_root_qualification(backend,tmp_path):
    source = tmp_path/'large'; source.write_bytes(b'large fixture'*4000)
    data = source.read_bytes()
    assert len(data) > backend.repo.limits.batch_bytes
    selected = backend.selected()
    def refuse(body):
        raise OSError('planted semantic qualification refusal')
    with pytest.raises(OSError,match='planted semantic'):
        backend.publish('refused',[('large',source,sha(data),len(data))],qualify=refuse)
    assert backend.selected() == selected
    assert (backend.repo.control/'batch-refused-objects-0/receipt.json').is_file()
    assert not (backend.repo.control/'batch-refused-root/receipt.json').exists()


@pytest.mark.parametrize('boundary', ['root-intent', 'root-native-ack'])
def test_semantic_root_exact_retry(lattice_env, tmp_path, backend, monkeypatch, boundary):
    from types import SimpleNamespace
    import time
    from lattice import repository_backup, snapshot_repository
    from lattice.canonical import canonical_bytes
    from lattice.snapshot_repository import document
    saved = snapshot.create_online_snapshot(lattice_env['config'].data_root, reason='exact-root-retry')
    prior = backend.publish('prior', [])['snapshot']
    selected = (backend.repo.control/'selected.json').read_bytes()
    api = RepositoryBackups(backend)
    original_atomic = snapshot_repository.atomic
    def interrupt_intent(path, value):
        original_atomic(path, value)
        if path == backend.repo.control/'batch-retry-root/intent.json':
            raise InterruptedError('root intent synchronized')
    def interrupt_ack(phase, unit):
        if phase == 'native-ack' and unit == 'retry-root':
            raise InterruptedError('root native acknowledgment lost')
    if boundary == 'root-intent':
        monkeypatch.setattr(snapshot_repository, 'atomic', interrupt_intent)
    else:
        backend.repo.fault = interrupt_ack
    with pytest.raises(InterruptedError, match='root'):
        api.import_snapshot('retry', saved, baseline=prior)
    home = backend.repo.control/'checkpoint-retry'
    root_bytes = (home/'checkpoint.json').read_bytes()
    root = json.loads(root_bytes)
    intent_bytes = (backend.repo.control/'batch-retry-root/intent.json').read_bytes()
    batches = {p: p.read_bytes() for p in backend.repo.control.glob('batch-retry-*/receipt.json')}
    assert batches and all(p.parent.name != 'batch-retry-root' for p in batches)
    assert (backend.repo.control/'selected.json').read_bytes() == selected
    native = backend.repo.snapshots('lattice-unit:'+sha(intent_bytes))
    assert len(native) == (1 if boundary == 'root-native-ack' else 0)
    monkeypatch.setattr(snapshot_repository, 'atomic', original_atomic)
    backend.repo.fault = None
    # Advance only incidental qualification observation time; no slow sleep.
    monkeypatch.setattr(repository_backup, 'time', SimpleNamespace(monotonic=time.monotonic, time=lambda: time.time()+1000))
    calls = []
    original_run = backend.repo.run
    def observe(arguments, **kwargs):
        if arguments[0] == 'backup':
            calls.append(arguments)
        return original_run(arguments, **kwargs)
    monkeypatch.setattr(backend.repo, 'run', observe)
    result = api.import_snapshot('retry', saved, baseline=prior)
    assert (home/'checkpoint.json').read_bytes() == root_bytes
    assert backend.load(result['snapshot'])['semantic_qualification'] == root['semantic_qualification']
    assert (backend.repo.control/'batch-retry-root/intent.json').read_bytes() == intent_bytes
    assert all(p.read_bytes() == raw for p, raw in batches.items())
    assert len(calls) == (0 if native else 1), 'completed native units must reconcile, never replay'
    if native:
        assert result['snapshot'] == native[0]['id']
    # A meaningful changed conclusion cannot inherit the retained qualification.
    original_verify = repository_backup.verify_snapshot_v5
    def changed_conclusion(*args, **kwargs):
        value = original_verify(*args, **kwargs)
        return {**value, 'through_seq': value['through_seq']+1}
    monkeypatch.setattr(repository_backup, 'verify_snapshot_v5', changed_conclusion)
    # Return selection to the independent earlier pointer only in isolated controls,
    # so the retry reaches qualification instead of the completed-job fast path.
    original_atomic(backend.repo.control/'selected.json', {'snapshot':prior})
    with pytest.raises(OSError, match='qualification.*binding'):
        api.import_snapshot('retry', saved, baseline=prior)
    assert (home/'checkpoint.json').read_bytes() == root_bytes
    assert backend.selected() == prior


def test_detached_restore_selected_document_ceiling(lattice_env, tmp_path, backend):
    from lattice.canonical import canonical_bytes
    from lattice.snapshot_index import DEFAULT_LIMITS
    from lattice.snapshot_verification import ValidationLimits
    saved = snapshot.create_online_snapshot(lattice_env['config'].data_root, reason='large-structural-document')
    manifest = json.loads((saved/'snapshot.json').read_bytes())
    manifest['diagnostic_extension'] = 'x'*(DEFAULT_LIMITS.document_bytes+1024)
    (saved/'snapshot.json').write_bytes(canonical_bytes(manifest))
    assert DEFAULT_LIMITS.document_bytes < (saved/'snapshot.json').stat().st_size < 20*1024*1024
    limits = ValidationLimits(document_bytes=20*1024*1024)
    api = RepositoryBackups(backend, validation_limits=limits)
    result = api.import_snapshot('largeDocument', saved)
    # The default/lower ceiling really refuses this otherwise valid generation.
    with pytest.raises(OSError, match='document|resource|limit'):
        RepositoryBackups(backend).restore(result['snapshot'], tmp_path/'low-raw', tmp_path/'low-detached')
    assert not (tmp_path/'low-detached').exists()
    restored = api.restore(result['snapshot'], tmp_path/'selected-raw', tmp_path/'selected-detached')
    assert restored['lattice_detachment_verified']
    assert restored['conclusion']['restore_verified']
