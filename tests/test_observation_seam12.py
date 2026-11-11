"""Faults on retained iterator advances preserve provider truth and retry."""
import asyncio
import threading

import pytest

from lattice.contracts import DraftCreate, ExecuteRequest
from lattice.execution.checkpoint import bind_request
from lattice.execution.journal import create_run_journal
from lattice.execution.provider_evidence import channel_declarations
from lattice.observations import ObservationStore
from lattice.supervisor import ExecutionSupervisor
from test_provider_evidence import event_payloads


@pytest.mark.asyncio
@pytest.mark.regression
@pytest.mark.parametrize('phase', ['construction', 'first-advance', 'after-yield'])
async def test_iterator_fault_is_visible_and_retry_retains_exact_bytes(lattice_env, monkeypatch, phase):
    store = lattice_env['store']
    raw = b'{"type":"thread.started","thread_id":"retained-on-retry"}\n'
    reached = threading.Event()
    closed = threading.Event()
    visits = []
    original = ObservationStore.reindex_steps

    def advances():
        try:
            if phase == 'after-yield':
                visits.append('yielded')
                yield {'phase':'verifying', 'bytes':1, 'work_remaining':True}
            reached.set()
            raise OSError('planted ' + phase)
        finally:
            closed.set()

    def steps(*args, **kwargs):
        if phase == 'construction':
            reached.set()
            raise OSError('planted construction')
        return advances()

    def invoke(adapter, **kwargs):
        journal = create_run_journal('codex', subject='synthetic', model='fixture', effort='high', timeout=5, runs_dir=store.config.runs)
        bind_request(journal, prompt=kwargs['prompt'], response_format='json-schema', resume_strategy='codex',
                     metadata={'evidence_channels':channel_declarations(journal.root,'openai',{},has_input=False)})
        kwargs['on_journal'](journal.root)
        kwargs['on_chunk']('stdout', raw)
        assert reached.wait(3), 'planted execution seam was never advanced'
        return {'response':'provider success survives derived failure','artifacts':[]}, journal.root

    monkeypatch.setattr(ObservationStore, 'reindex_steps', steps)
    monkeypatch.setattr('lattice.supervisor.invoke_subscription', invoke)
    draft = store.create_draft(DraftCreate(project_id=lattice_env['project']['project_id'], actor_binding={'kind':'direct'}, prompt='iterator fault', route=lattice_env['route']))
    invocation = lattice_env['lattice'].seal(draft['draft_id'])
    supervisor = ExecutionSupervisor(store)
    receipt = await supervisor.execute(invocation['invocation_id'], ExecuteRequest(idempotency_key='iterator-'+phase))
    attempt = receipt['attempt_id']
    try:
        await asyncio.wait_for(supervisor._tasks[attempt], 5)
        await asyncio.wait_for(supervisor.wait_observation_idle(), 5)
        assert store.get_attempt(attempt)['state'] == 'succeeded'
        assert store.get_invocation(invocation['invocation_id'])['output_block']['content'] == 'provider success survives derived failure'
        assert ObservationStore(store).bytes(attempt, 'stdout') == raw
        assert ObservationStore(store).index_status(attempt)['state'] == 'failed'
        assert len(event_payloads(store, attempt, 'attempt.index-state')) == 1
        assert not event_payloads(store, attempt, 'attempt.observation')
        if phase != 'construction':
            assert closed.is_set()
        if phase == 'after-yield':
            assert visits, 'fault did not cross a scheduling yield'
    finally:
        await supervisor.stop()

    # A replacement owner uses admitted bytes, not the failed private iterator.
    monkeypatch.setattr(ObservationStore, 'reindex_steps', original)
    for _ in range(2):
        replacement = ExecutionSupervisor(store)
        try:
            await replacement.start()
            await asyncio.wait_for(replacement.wait_observation_idle(), 5)
            assert ObservationStore(store).index_status(attempt)['state'] == 'complete'
            assert ObservationStore(store).bytes(attempt, 'stdout') == raw
            rows = event_payloads(store, attempt, 'attempt.observation')
            assert len(rows) == 1 and rows[0]['records'][0]['session_id'] == 'retained-on-retry'
        finally:
            await replacement.stop()
