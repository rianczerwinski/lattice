"""Finite pre-orphan pinning: bytes, barrier, fairness and cancellation."""
import asyncio
import hashlib
import os
import threading

import pytest

from lattice import observations as module
from lattice.canonical import sha256_json
from lattice.contracts import AttemptState
from lattice.observations import ObservationStore
from lattice.store import LatticeConflict
from lattice.supervisor import ExecutionSupervisor
from test_provider_evidence import prepared, event_payloads


def fixture(env, tmp_path, *, key='pin-old-A', raw=b'{"type":"turn.started"}\n' * 8):
    _, attempt, root, membership = prepared(env, tmp_path, legacy=True,
        runs_dir=env['config'].runs, conversation_key=key)
    (root/'stdout.log').write_bytes(raw)
    (root/'stderr.log').write_bytes(b'')
    membership = event_payloads(env['store'], attempt, 'attempt.journal')[-1]
    return attempt, root, membership, raw


def expected_receipt(root, membership, raw):
    sources = {}
    for channel, content in [('stdout', raw), ('stderr', b'')]:
        identity = (root/(channel+'.log')).stat()
        digest = hashlib.sha256(content).hexdigest()
        sources[channel] = {'content_ref':'lattice:blob/'+digest, 'sha256':digest,
            'byte_count':len(content), 'device':identity.st_dev, 'inode':identity.st_ino}
    return {'state':'pending', 'contract':'legacy-raw-recovery-v1',
        'membership_sha256':sha256_json(membership), 'request_ref':membership['request_ref'], 'sources':sources}


@pytest.mark.oracle
@pytest.mark.parametrize('existing', [False, True])
def test_pin_read_quantum_and_exact_receipt_after_barrier(lattice_env, tmp_path, monkeypatch, existing):
    store = lattice_env['store']
    attempt, root, membership, raw = fixture(lattice_env, tmp_path)
    expected = expected_receipt(root, membership, raw)
    if existing:
        store.blobs.put(raw)
        store.blobs.put(b'')
    monkeypatch.setattr(module, 'LEGACY_PIN_QUANTUM_BYTES', 32)
    opened = []; reads = []; barriers = []
    original_open, original_barrier, original_event = os.fdopen, module.sync_checkpoint, store._event

    class Tracked:
        def __init__(self, stream):
            self.stream = stream
        def __getattr__(self, name):
            return getattr(self.stream, name)
        def __enter__(self):
            return self
        def __exit__(self, *args):
            return self.stream.__exit__(*args)
        def read(self, size=-1):
            assert 0 <= size <= 32, 'unbounded source read'
            result = self.stream.read(size)
            reads.append(len(result))
            return result

    def tracked(*args, **kwargs):
        stream = Tracked(original_open(*args, **kwargs))
        opened.append(stream)
        return stream
    def barrier(*args):
        assert not event_payloads(store, attempt, 'attempt.legacy-recovery')
        assert store.get_attempt(attempt)['state'] == 'running'
        with store._connect() as conn:
            conn.execute('PRAGMA busy_timeout=0')
            conn.execute('BEGIN IMMEDIATE')
            conn.rollback()
        result = original_barrier(*args)
        barriers.append(True)
        return result
    def event(conn, **kwargs):
        if kwargs['event_type'] in ('attempt.legacy-recovery', 'attempt.orphaned'):
            assert len(barriers) == 2, 'authority preceded both durable source barriers'
        return original_event(conn, **kwargs)
    monkeypatch.setattr(os, 'fdopen', tracked)
    monkeypatch.setattr(module, 'sync_checkpoint', barrier)
    monkeypatch.setattr(store, '_event', event)
    steps = store._reconcile_orphan_steps(attempt, 'new-boot')
    phases = []
    while True:
        reads.clear()
        try:
            progress = next(steps)
        except StopIteration as result:
            assert result.value is True
            break
        assert sum(reads) <= 32, 'whole source processed before yielding'
        assert progress['bytes'] <= 32
        phases.append(progress['phase'])
        assert store.get_attempt(attempt)['state'] == 'running'
        assert not event_payloads(store, attempt, 'attempt.legacy-recovery')
    assert 'pin-hash' in phases and 'pin-copy' in phases
    assert ('pin-existing' in phases) == existing
    assert all(stream.closed for stream in opened)
    assert event_payloads(store, attempt, 'attempt.legacy-recovery') == [expected]
    assert store.blobs.get(expected['sources']['stdout']['sha256']) == raw
    assert store.get_attempt(attempt)['state'] == 'orphaned'
    assert not list(store.blobs.root.glob('.legacy-pin.*.pending'))


@pytest.mark.oracle
@pytest.mark.parametrize('change', ['replace', 'truncate', 'grow', 'rewrite', 'symlink'])
def test_source_change_never_grants_authority(lattice_env, tmp_path, monkeypatch, change):
    store = lattice_env['store']
    attempt, root, _, raw = fixture(lattice_env, tmp_path)
    monkeypatch.setattr(module, 'LEGACY_PIN_QUANTUM_BYTES', 32)
    steps = store._reconcile_orphan_steps(attempt, 'new-boot')
    assert next(steps)['phase'] == 'pin-hash'
    source = root/'stdout.log'
    if change in ('replace', 'symlink'):
        replacement = root/'replacement.log'
        replacement.write_bytes(raw)
        if change == 'replace':
            replacement.replace(source)
        else:
            source.rename(root/'original.log')
            source.symlink_to(replacement)
    elif change == 'truncate':
        source.write_bytes(raw[:3])
    elif change == 'grow':
        with source.open('ab') as output:
            output.write(b'later tail')
    else:
        source.write_bytes(b'X' * len(raw))
    list(steps)  # Failure settles without yielding further authority.
    assert store.get_attempt(attempt)['state'] == 'running'
    assert not event_payloads(store, attempt, 'attempt.legacy-recovery')
    failure = ObservationStore(store).legacy_recovery_status(attempt)
    assert failure['state'] == 'failed' and failure['stage'] == 'before-orphan'
    assert 'changed' in failure['error'] or 'truncated' in failure['error']
    assert not list(store.blobs.root.glob('.legacy-pin.*.pending'))


@pytest.mark.oracle
@pytest.mark.parametrize('failure', ['barrier', 'copy'])
def test_pin_failure_visible_without_partial_authority(lattice_env, tmp_path, monkeypatch, failure):
    store = lattice_env['store']
    attempt, _, _, _ = fixture(lattice_env, tmp_path)
    monkeypatch.setattr(module, 'LEGACY_PIN_QUANTUM_BYTES', 32)
    if failure == 'barrier':
        def fail(*args):
            raise OSError('planted durability failure')
        monkeypatch.setattr(module, 'sync_checkpoint', fail)
    else:
        def fail(*args, **kwargs):
            raise OSError('planted copy failure')
        monkeypatch.setattr(module.tempfile, 'mkstemp', fail)
    assert store.reconcile_orphan(attempt, 'new-boot') is False
    assert store.get_attempt(attempt)['state'] == 'running'
    assert not event_payloads(store, attempt, 'attempt.legacy-recovery')
    assert 'planted' in ObservationStore(store).legacy_recovery_status(attempt)['error']
    assert not list(store.blobs.root.glob('.legacy-pin.*.pending'))


@pytest.mark.oracle
def test_prior_channel_change_before_final_receipt_refuses(lattice_env, tmp_path, monkeypatch):
    store = lattice_env['store']
    attempt, root, _, raw = fixture(lattice_env, tmp_path)
    (root/'stderr.log').write_bytes(b'diagnostic stderr' * 5)
    monkeypatch.setattr(module, 'LEGACY_PIN_QUANTUM_BYTES', 32)
    steps = store._reconcile_orphan_steps(attempt, 'new-boot')
    while next(steps)['channel'] != 'stderr':
        pass
    # Stdout is already durable, but no multi-channel authority may commit
    # after its mutable source identity changed during stderr preparation.
    (root/'stdout.log').write_bytes(raw+b'late growth')
    list(steps)
    assert store.get_attempt(attempt)['state'] == 'running'
    assert not event_payloads(store, attempt, 'attempt.legacy-recovery')
    assert 'changed' in ObservationStore(store).legacy_recovery_status(attempt)['error']


@pytest.mark.oracle
def test_cancel_copy_closes_resources_and_repeat_does_not_repin_authority(lattice_env, tmp_path, monkeypatch):
    store = lattice_env['store']
    attempt, root, membership, raw = fixture(lattice_env, tmp_path)
    monkeypatch.setattr(module, 'LEGACY_PIN_QUANTUM_BYTES', 32)
    opened = []
    original_open = os.fdopen
    def tracked(*args, **kwargs):
        stream = original_open(*args, **kwargs)
        opened.append(stream)
        return stream
    monkeypatch.setattr(os, 'fdopen', tracked)
    steps = store._reconcile_orphan_steps(attempt, 'new-boot')
    while next(steps)['phase'] != 'pin-copy':
        pass
    assert list(store.blobs.root.glob('.legacy-pin.*.pending'))
    steps.close()
    assert all(stream.closed for stream in opened), 'cancelled pin leaked an owned descriptor'
    assert not list(store.blobs.root.glob('.legacy-pin.*.pending'))
    assert store.get_attempt(attempt)['state'] == 'running'
    assert not event_payloads(store, attempt, 'attempt.legacy-recovery')
    expected = expected_receipt(root, membership, raw)
    # A replacement operator repeats only uncommitted preparation.
    assert store.reconcile_orphan(attempt, 'replacement-boot') is True
    (root/'stdout.log').write_bytes(raw+b'new mutable tail')
    assert store.reconcile_orphan(attempt, 'third-boot') is False
    with pytest.raises(LatticeConflict, match='immutable pinned authority'):
        ObservationStore(store).prepare_legacy_recovery(attempt)
    assert event_payloads(store, attempt, 'attempt.legacy-recovery') == [expected]
    ObservationStore(store).recover_legacy(attempt)
    assert ObservationStore(store).bytes(attempt, 'stdout') == raw


async def eventually(predicate):
    async with asyncio.timeout(8):
        while not predicate():
            await asyncio.sleep(.01)


@pytest.mark.concurrency
@pytest.mark.asyncio
@pytest.mark.parametrize('cancel', [False, True])
async def test_shared_worker_yields_pin_to_other_index_and_writer(lattice_env, tmp_path, monkeypatch, cancel):
    store = lattice_env['store']
    attempt, root, membership, raw = fixture(lattice_env, tmp_path, key='pin-old-A')
    expected = expected_receipt(root, membership, raw)
    _, peer, _, _ = prepared(lattice_env, tmp_path/'peer', conversation_key='current-B')
    observations = ObservationStore(store)
    peer_raw = b'{"type":"thread.started","thread_id":"peer-progress"}\n'
    observations.append(peer, 'stdout', peer_raw, index=False)
    store.finish_attempt(peer, state=AttemptState.interrupted, failure_kind='operator_interruption')
    monkeypatch.setattr(module, 'LEGACY_PIN_QUANTUM_BYTES', 32)
    entered, release = threading.Event(), threading.Event()
    original = ObservationStore._pin_legacy_source_steps

    def parked(self, path, channel, identities):
        steps = original(self, path, channel, identities)
        try:
            while True:
                try:
                    progress = next(steps)
                except StopIteration as completed:
                    return completed.value
                yield progress
                if path == root/'stdout.log' and progress['phase'] == 'pin-copy':
                    entered.set()
                    while not release.is_set():
                        yield {'phase':'fixture-parked','channel':channel,'bytes':0}
        finally:
            steps.close()
    monkeypatch.setattr(ObservationStore, '_pin_legacy_source_steps', parked)
    supervisor = ExecutionSupervisor(store)
    try:
        assert await supervisor.start() == 0
        await eventually(entered.is_set)
        await eventually(lambda: observations.index_status(peer)['state'] == 'complete')
        # The actual singleton worker indexed B while A's copy was parked.
        assert observations.bytes(peer, 'stdout') == peer_raw
        await asyncio.wait_for(asyncio.to_thread(store.record_event,
            project_id=lattice_env['project']['project_id'], event_type='fixture.unrelated-writer',
            subject_type='project', subject_id=lattice_env['project']['project_id'], payload={'progress':True}), 3)
        assert not event_payloads(store, attempt, 'attempt.legacy-recovery')
        assert store.get_attempt(attempt)['state'] == 'running'
        assert supervisor.observation_work_status()['legacy_pins'] == 1
        if cancel:
            await asyncio.wait_for(supervisor.stop(), 8)
            assert supervisor.observation_work_status()['legacy_pins'] == 0
            assert not list(store.blobs.root.glob('.legacy-pin.*.pending'))
            assert not event_payloads(store, attempt, 'attempt.legacy-recovery')
            assert store.get_attempt(attempt)['state'] == 'running'
            assert supervisor.startup_recovery_status['observations']['state'] == 'pending'
        else:
            release.set()
            await asyncio.wait_for(supervisor.wait_observation_idle(), 8)
            assert event_payloads(store, attempt, 'attempt.legacy-recovery')[0] == expected
            assert observations.legacy_recovery_status(attempt)['state'] == 'completed'
            assert observations.bytes(attempt, 'stdout') == raw
            assert supervisor.observation_work_status()['legacy_pins'] == 0
    finally:
        release.set()
        await asyncio.wait_for(supervisor.stop(), 8)
