"""Cross-feature authority, fairness and joined iterator cleanup oracles."""
import asyncio
import hashlib
import inspect
import threading

import pytest

from lattice import observations as observation_module
from lattice import supervisor as supervisor_module
from lattice.contracts import AttemptState
from lattice.observations import ObservationStore
from lattice.supervisor import ExecutionSupervisor
from test_legacy_pinning85 import fixture, expected_receipt, eventually
from test_provider_evidence import prepared, event_payloads


@pytest.mark.oracle
@pytest.mark.concurrency
@pytest.mark.asyncio
@pytest.mark.parametrize('cancel', [False, True])
async def test_pin_import_scanner_share_worker_and_join_before_close(lattice_env, tmp_path, monkeypatch, cancel):
    store = lattice_env['store']; obs = ObservationStore(store)
    pin, root, membership, raw = fixture(lattice_env, tmp_path/'pin', key='combined-pin')
    expected = expected_receipt(root, membership, raw)
    imported, _, _, imported_raw = fixture(lattice_env, tmp_path/'import', key='combined-import')
    assert store.reconcile_orphan(imported, 'prior-boot')
    _, scanner, _, _ = prepared(lattice_env, tmp_path/'scanner', conversation_key='combined-scanner')
    prefix = b'{"type":"thread.started","thread_id":"'+b'x'*96+b'"}'
    obs.append(scanner, 'stdout', prefix, index=False)
    store.finish_attempt(scanner, state=AttemptState.interrupted, failure_kind='fixture')
    monkeypatch.setattr(observation_module, 'LEGACY_PIN_QUANTUM_BYTES', 16)
    monkeypatch.setattr(supervisor_module, 'INDEX_QUANTUM_BYTES', 7)
    ready = {kind:threading.Event() for kind in ('pin','import','scan')}
    release = threading.Event(); joined = threading.Event(); scans = []
    supervisor = ExecutionSupervisor(store)
    original_worker = supervisor._reconcile_observations
    def worker():
        try:
            return original_worker()
        finally:
            joined.set()
    monkeypatch.setattr(supervisor, '_reconcile_observations', worker)
    original_pin = ObservationStore._pin_legacy_source_steps
    original_import = ObservationStore.legacy_recovery_steps
    original_scan = ObservationStore.reindex_steps
    def parked(steps, kind, matches):
        try:
            while True:
                try:
                    progress = next(steps)
                except StopIteration as done:
                    return done.value
                yield progress
                if matches and (kind != 'pin' or progress['phase'] == 'pin-copy'):
                    ready[kind].set()
                    while not release.is_set():
                        yield {'phase':'fixture-parked','channel':'stdout','bytes':0,'work_remaining':True}
        finally:
            if matches and supervisor._recovery_stop.is_set():
                assert joined.is_set(), 'iterator closed before worker join'
            steps.close()
    def pin_steps(self, path, channel, identities):
        return (yield from parked(original_pin(self,path,channel,identities), 'pin', path==root/'stdout.log'))
    def import_steps(self, attempt):
        return (yield from parked(original_import(self,attempt), 'import', attempt==imported))
    def scan_steps(self, attempt, *args, **kwargs):
        steps = original_scan(self,attempt,*args,**kwargs)
        def measured():
            try:
                while True:
                    try: progress = next(steps)
                    except StopIteration as done: return done.value
                    scans.append((attempt, progress.copy()))
                    yield progress
            finally:
                steps.close()
        return (yield from parked(measured(), 'scan', attempt==scanner))
    monkeypatch.setattr(ObservationStore,'_pin_legacy_source_steps',pin_steps)
    monkeypatch.setattr(ObservationStore,'legacy_recovery_steps',import_steps)
    monkeypatch.setattr(ObservationStore,'reindex_steps',scan_steps)
    try:
        assert await supervisor.start() == 0
        await eventually(lambda: all(event.is_set() for event in ready.values()))
        assert set(supervisor._legacy_pin_steps)=={pin}
        assert set(supervisor._legacy_steps)=={imported}
        assert set(supervisor._index_steps)=={scanner}
        retained = [*supervisor._legacy_pin_steps.values(), *supervisor._legacy_steps.values(), *supervisor._index_steps.values()]
        assert all(inspect.getgeneratorstate(g)=='GEN_SUSPENDED' for g in retained)
        assert not event_payloads(store,pin,'attempt.legacy-recovery')
        assert not event_payloads(store,scanner,'attempt.observation')
        await asyncio.wait_for(asyncio.to_thread(store.record_event,
            project_id=lattice_env['project']['project_id'],event_type='fixture.combined-writer',
            subject_type='project',subject_id=lattice_env['project']['project_id'],payload={'progress':True}),3)
        if cancel:
            await asyncio.wait_for(supervisor.stop(),8)
            assert joined.is_set()
            assert all(inspect.getgeneratorstate(g)=='GEN_CLOSED' for g in retained)
            assert not supervisor._legacy_pin_steps and not supervisor._legacy_steps and not supervisor._index_steps
            assert not event_payloads(store,pin,'attempt.legacy-recovery')
            assert store.get_attempt(pin)['state']=='running'
            assert not list(store.blobs.root.glob('.legacy-pin.*.pending'))
            assert obs.bytes(scanner,'stdout')==prefix
        else:
            release.set()
            await asyncio.wait_for(supervisor.wait_observation_idle(),20)
            assert event_payloads(store,pin,'attempt.legacy-recovery')[0]==expected
            for attempt, content in ((pin,raw),(imported,imported_raw)):
                assert obs.legacy_recovery_status(attempt)['state']=='completed'
                assert obs.bytes(attempt,'stdout')==content
                records=event_payloads(store,attempt,'attempt.observation')
                assert b''.join(store.blobs.get(x['sha256']) for x in records)==content
                assert len(records)==8
            pin_scans=[step for attempt,step in scans if attempt==pin]
            assert len(pin_scans)>2 and all(step['bytes']<=7 for step in pin_scans)
            assert obs.index_status(scanner)['indexed_bytes']==0
            assert not supervisor._index_steps
            quanta=supervisor.observation_work_status()['quanta']
            await asyncio.sleep(.03)
            assert supervisor.observation_work_status()['quanta']==quanta
            obs.append(scanner,'stdout',b'\n',index=False)
            supervisor._schedule_observation(scanner); supervisor._ensure_recovery_worker()
            await asyncio.wait_for(supervisor.wait_observation_idle(),20)
            records=event_payloads(store,scanner,'attempt.observation')
            assert len(records)==1 and records[0]['sha256']==hashlib.sha256(prefix+b'\n').hexdigest()
            assert obs.index_status(scanner)['state']=='complete'
            assert not supervisor._legacy_pin_steps and not supervisor._legacy_steps and not supervisor._index_steps
    finally:
        release.set()
        await asyncio.wait_for(supervisor.stop(),8)


@pytest.mark.oracle
@pytest.mark.asyncio
@pytest.mark.parametrize('failed_worker', [False, True])
async def test_direct_or_failed_worker_stop_closes_all_iterator_families(lattice_env, tmp_path, monkeypatch, failed_worker):
    store=lattice_env['store'];obs=ObservationStore(store)
    pin,_,_,_=fixture(lattice_env,tmp_path/'pin',key='direct-pin')
    imported,_,_,_=fixture(lattice_env,tmp_path/'import',key='direct-import')
    assert store.reconcile_orphan(imported,'prior-boot')
    _,scanner,_,_=prepared(lattice_env,tmp_path/'scan',conversation_key='direct-scanner')
    obs.append(scanner,'stdout',b'{"type":"turn.started"}\n',index=False)
    store.finish_attempt(scanner,state=AttemptState.interrupted,failure_kind='fixture')
    monkeypatch.setattr(observation_module,'LEGACY_PIN_QUANTUM_BYTES',16)
    monkeypatch.setattr(supervisor_module,'INDEX_QUANTUM_BYTES',7)
    supervisor=ExecutionSupervisor(store)
    for attempt in (pin,imported,scanner):
        assert supervisor._index_terminal_attempt(attempt)
    retained=[*supervisor._legacy_pin_steps.values(),*supervisor._legacy_steps.values(),*supervisor._index_steps.values()]
    assert len(retained)==3
    if failed_worker:
        supervisor._recovery_work=asyncio.get_running_loop().create_future()
        supervisor._recovery_work.set_exception(RuntimeError('planted completed worker failure'))
        with pytest.raises(RuntimeError,match='planted completed worker failure'):
            await supervisor.stop()
    else:
        await supervisor.stop()
    assert all(inspect.getgeneratorstate(g)=='GEN_CLOSED' for g in retained)
    assert not supervisor._legacy_pin_steps and not supervisor._legacy_steps and not supervisor._index_steps
    assert not event_payloads(store,pin,'attempt.legacy-recovery')
    assert obs.bytes(scanner,'stdout')==b'{"type":"turn.started"}\n'
