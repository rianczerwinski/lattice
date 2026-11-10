"""Synthetic admission races: base rows and acknowledged identities are the oracle."""
import json
import subprocess
import threading
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient

from lattice import LatticeStore
from lattice.canonical import canonical_bytes, sha256_bytes
from lattice.contracts import AttemptState, ContextBlockCreate, DraftCreate, MaintenanceTransitionV1, ProjectCreate
from lattice.conversation_contracts import ConversationCreate, ConversationSend
from lattice.conversations import ConversationStore
from lattice.conversation_service import ConversationService
from lattice.maintenance import Maintenance, MaintenanceDeferred
from lattice.server import create_app
from lattice.security import ensure_cli_token
from lattice.store import LatticeConflict
from lattice.supervisor import ExecutionSupervisor
from lattice.run_supervisor import DurableRunSupervisor


def request(store, action='drain', **changes):
    current = Maintenance(store).status()
    value = dict(action=action, maintenance_id=current['maintenance_id'] or 'maintenance-fixture',
                 owner='operator-fixture', reason='synthetic controlled cutover',
                 expected_event_id=current['event_id'], identity=current['identity'])
    value.update(changes)
    return MaintenanceTransitionV1(**value)


def hold(store):
    return Maintenance(store).transition(request(store))


def reconcile_release(env, command):
    """Resume a standalone release through the controller's real reconciliation."""
    token = ensure_cli_token(env['config'].operator_token)
    app = create_app(env['config'])
    with TestClient(app, base_url='http://127.0.0.1:9010', headers={'authorization': 'Bearer ' + token}) as client:
        status = client.get('/api/v1/maintenance').json()
        assert status['phase'] == 'recovering'
        assert status['startup_recovery']['state'] == 'held'
        response = client.post('/api/v1/maintenance', json=command.model_dump(mode='json'))
        assert response.status_code == 200, response.text
        assert response.json()['phase'] == 'serving'
        assert client.get('/api/v1/maintenance').json()['startup_recovery']['state'] == 'ready'


def invocation(env):
    draft = env['store'].create_draft(DraftCreate(project_id=env['project']['project_id'],
        role_session_id=env['session']['role_session_id'], prompt='Retained pending request', route=env['route']))
    return env['lattice'].seal(draft['draft_id'])


def conversation(env):
    return ConversationStore(env['store']).create(ConversationCreate(project_id=env['project']['project_id'],
        title='Pending work', owning_task_ref='task:maintenance', route=env['route'], idempotency_key='create-conversation'))


def counts(store):
    with store._connect() as conn:
        return {table: conn.execute('SELECT COUNT(*) FROM ' + table).fetchone()[0] for table in
                ('attempts', 'leases', 'conversation_rounds', 'conversation_mutations', 'external_operations', 'projects')}


def test_drain_defers_actual_admission_and_existing_completion_publishes(lattice_env):
    store = lattice_env['store']
    first, pending = invocation(lattice_env), invocation(lattice_env)
    admitted = store.create_attempt(first['invocation_id'], 'active-before-drain', 'boot', 9999999999)
    state = hold(store)
    before = counts(store)
    with pytest.raises(MaintenanceDeferred):
        store.create_attempt(pending['invocation_id'], 'blocked-after-drain', 'boot', 9999999999)
    assert counts(store) == before
    with pytest.raises(LatticeConflict, match='blocked'):
        Maintenance(store).transition(request(store, 'freeze'))
    assert store.get_attempt(admitted['attempt_id'])['state'] == 'leased'
    output = store.create_context_block(ContextBlockCreate(project_id=lattice_env['project']['project_id'],
        semantic_type='model-response', content='Exact completed result'))
    store.finish_attempt(admitted['attempt_id'], state=AttemptState.succeeded, output_block_id=output['block_id'])
    assert store.get_invocation(first['invocation_id'])['state'] == 'succeeded'
    assert Maintenance(store).transition(request(store, 'freeze'))['phase'] == 'frozen'
    assert state['maintenance_id'] == Maintenance(store).status()['maintenance_id']


def test_frozen_refuses_before_acceptance_and_preserves_reads(lattice_env):
    store = lattice_env['store']
    item = conversation(lattice_env)
    hold(store)
    Maintenance(store).transition(request(store, 'freeze'))
    before = counts(store)
    with pytest.raises(MaintenanceDeferred):
        ConversationStore(store).send(item['conversation_id'], ConversationSend(expected_revision=1,
            idempotency_key='frozen-send', prompt='Must not be accepted'))
    reservation = {'external_project_key': 'frozen', 'operation_key': 'frozen', 'idempotency_key': 'frozen-key'}
    with pytest.raises(MaintenanceDeferred):
        store.reserve_external_submission(reservation, sha256_bytes(canonical_bytes(reservation)))
    with pytest.raises(MaintenanceDeferred):
        store.create_project(ProjectCreate(title='Must not be accepted'))
    assert counts(store) == before
    assert ConversationStore(store).get(item['conversation_id'])['pending'] is None
    assert store.get_project(lattice_env['project']['project_id'])['project_id'] == lattice_env['project']['project_id']


def test_identity_revision_idempotency_and_deadline_never_reopen(lattice_env):
    store = lattice_env['store']
    pending = invocation(lattice_env)
    historical = store.create_attempt(invocation(lattice_env)['invocation_id'], 'release-history', 'old-boot', 1)
    command = request(store, deadline_epoch=1)
    first = Maintenance(store).transition(command)
    assert Maintenance(store).transition(command) == first
    assert Maintenance(store).status()['overdue'] is True
    with pytest.raises(LatticeConflict, match='identity'):
        Maintenance(store).transition(request(store, 'release', identity={**command.identity, 'database_inode': -1}))
    with pytest.raises(LatticeConflict, match='revision'):
        Maintenance(store).transition(request(store, 'release', expected_event_id=None))
    with pytest.raises(LatticeConflict, match='owner'):
        Maintenance(store).transition(request(store, 'release', owner='another-owner'))
    fresh = LatticeStore(lattice_env['config'])
    assert Maintenance(fresh).status()['event_id'] == first['event_id']
    with pytest.raises(MaintenanceDeferred):
        fresh.create_attempt('absent-invocation', 'absent-key', 'new-boot', 1)
    release = request(fresh, 'release')
    recovering = Maintenance(fresh).transition(release)
    assert recovering['phase'] == 'recovering'
    assert Maintenance(fresh).transition(release) == recovering
    assert Maintenance(fresh).status()['overdue'] is True
    before = counts(fresh)
    with pytest.raises(MaintenanceDeferred):
        fresh.create_attempt(pending['invocation_id'], 'after-release', 'new-boot', 9999999999)
    with pytest.raises(MaintenanceDeferred):
        fresh.create_project(ProjectCreate(title='Unreconciled release'))
    assert counts(fresh) == before
    assert fresh.get_attempt(historical['attempt_id'])['state'] == 'leased'
    reconcile_release(lattice_env, release)
    assert fresh.get_attempt(historical['attempt_id'])['state'] == 'orphaned'
    assert fresh.create_attempt(pending['invocation_id'], 'after-release', 'new-boot', 9999999999)['state'] == 'leased'


@pytest.mark.parametrize('winner', ['admission', 'drain'])
def test_cross_connection_drain_serializes_with_attempt(lattice_env, monkeypatch, winner):
    from lattice import maintenance
    store = lattice_env['store']
    pending = invocation(lattice_env)
    other = LatticeStore(lattice_env['config'])
    command = request(other)
    entered, release = threading.Event(), threading.Event()
    original_gate, original_event = Mock(wraps=maintenance.gate), other._event

    def gate(conn, *, execution=False, store=None):
        original_gate(conn, execution=execution, store=store)
        if execution and winner == 'admission':
            entered.set()
            assert release.wait(10)

    def event(conn, **kwargs):
        result = original_event(conn, **kwargs)
        if kwargs['event_type'] == maintenance.EVENT and winner == 'drain':
            entered.set()
            assert release.wait(10)
        return result

    monkeypatch.setattr(maintenance, 'gate', gate)
    monkeypatch.setattr(other, '_event', event)
    with ThreadPoolExecutor(max_workers=2) as pool:
        admit = lambda: store.create_attempt(pending['invocation_id'], 'raced-attempt', 'boot', 9999999999)
        control = lambda: Maintenance(other).transition(command)
        first = pool.submit(admit if winner == 'admission' else control)
        try:
            assert entered.wait(10)
            second = pool.submit(control if winner == 'admission' else admit)
        finally:
            release.set()
        first_result = first.result(timeout=10)
        if winner == 'drain':
            with pytest.raises(MaintenanceDeferred):
                second.result(timeout=10)
            assert counts(store)['attempts'] == 0
        else:
            assert second.result(timeout=10)['phase'] == 'draining'
            assert store.get_attempt(first_result['attempt_id'])['state'] == 'leased'
            assert counts(store)['leases'] == 1
    assert original_gate.call_args_list
    assert all(call.kwargs.get('store') is (None if call.kwargs['execution'] else store)
               for call in original_gate.call_args_list)


@pytest.mark.parametrize('winner', ['mutation', 'freeze'])
def test_cross_connection_frozen_acceptance_boundary(lattice_env, monkeypatch, winner):
    from lattice import maintenance
    store = lattice_env['store']
    hold(store)
    other = LatticeStore(lattice_env['config'])
    command = request(other, 'freeze')
    entered, release = threading.Event(), threading.Event()
    original_gate, original_event = Mock(wraps=maintenance.gate), other._event

    def gate(conn, *, execution=False, store=None):
        original_gate(conn, execution=execution, store=store)
        if winner == 'mutation' and conn.in_transaction:
            entered.set()
            assert release.wait(10)

    def event(conn, **kwargs):
        result = original_event(conn, **kwargs)
        if kwargs['event_type'] == maintenance.EVENT and winner == 'freeze':
            entered.set()
            assert release.wait(10)
        return result

    monkeypatch.setattr(maintenance, 'gate', gate)
    monkeypatch.setattr(other, '_event', event)
    before = counts(store)
    with ThreadPoolExecutor(max_workers=2) as pool:
        mutate = lambda: store.create_project(ProjectCreate(title='Raced accepted project'))
        freeze = lambda: Maintenance(other).transition(command)
        first = pool.submit(mutate if winner == 'mutation' else freeze)
        try:
            assert entered.wait(10)
            second = pool.submit(freeze if winner == 'mutation' else mutate)
        finally:
            release.set()
        accepted = first.result(timeout=10)
        if winner == 'freeze':
            with pytest.raises(MaintenanceDeferred):
                second.result(timeout=10)
            assert counts(store) == before
        else:
            assert second.result(timeout=10)['phase'] == 'frozen'
            assert store.get_project(accepted['project_id'])['title'] == 'Raced accepted project'
    assert original_gate.call_args_list
    assert all(call.kwargs.get('store') is store for call in original_gate.call_args_list)


@pytest.mark.asyncio
async def test_seal_dispatch_race_retains_request_instead_of_failure(lattice_env, monkeypatch):
    store = lattice_env['store']
    item = conversation(lattice_env)
    sent = ConversationStore(store).send(item['conversation_id'], ConversationSend(expected_revision=1,
        idempotency_key='seal-raced-send', prompt='Exact pending content'))
    supervisor = ExecutionSupervisor(store)
    service = ConversationService(store, supervisor)
    original = service.seal

    def seal(*args, **kwargs):
        result = original(*args, **kwargs)
        hold(store)
        return result

    monkeypatch.setattr(service, 'seal', seal)
    with pytest.raises(MaintenanceDeferred):
        await service.dispatch(item['conversation_id'])
    retained = ConversationStore(store).get(item['conversation_id'])
    assert retained['pending']['state'] == 'active'
    assert retained['pending']['round_id'] == sent['round_id']
    assert retained['rounds'][0]['request']['prompt'] == 'Exact pending content'
    assert counts(store)['attempts'] == 0
    with store._connect() as conn:
        assert conn.execute("SELECT COUNT(*) FROM invocations WHERE state IN ('failed','interrupted')").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM events WHERE event_type LIKE '%dispatch-failed%'").fetchone()[0] == 0
    await supervisor._dispatch_queued_conversations()
    assert not supervisor.startup_recovery_failures


@pytest.mark.asyncio
async def test_held_startup_never_reconciles_or_signals_historical_work(lattice_env, monkeypatch):
    store = lattice_env['store']
    admitted = store.create_attempt(invocation(lattice_env)['invocation_id'], 'historical-active', 'old-boot', 1)
    hold(store)
    def forbidden(*args, **kwargs):
        pytest.fail('held startup entered historical recovery')
    monkeypatch.setattr(store, 'reconcile_orphans', forbidden)
    monkeypatch.setattr(store, 'active_run_attempts', forbidden)
    assert await ExecutionSupervisor(store).start() == 0
    assert 'maintenance_held' in await DurableRunSupervisor(store).start()
    assert store.get_attempt(admitted['attempt_id'])['state'] == 'leased'


def test_real_public_pending_release_restart_and_frozen_status(lattice_env, monkeypatch):
    store = lattice_env['store']
    item = conversation(lattice_env)
    hold(store)
    calls = []

    async def complete(supervisor, attempt_id, cancel):
        calls.append(attempt_id)
        output = supervisor.store.create_context_block(ContextBlockCreate(project_id=lattice_env['project']['project_id'],
            semantic_type='model-response', content='Retained answer'))
        supervisor.store.finish_attempt(attempt_id, state=AttemptState.succeeded, output_block_id=output['block_id'])

    monkeypatch.setattr(ExecutionSupervisor, '_run', complete)
    monkeypatch.setattr('lattice.supervisor.invoke_subscription', lambda *a, **kw: pytest.fail('provider dispatch forbidden'))
    token = ensure_cli_token(lattice_env['config'].operator_token)
    headers = {'authorization': 'Bearer ' + token}
    app = create_app(lattice_env['config'])
    with TestClient(app, base_url='http://127.0.0.1:9010', headers=headers) as client:
        assert client.get('/api/v1/maintenance', headers={'authorization': ''}).status_code == 403
        response = client.post('/api/v1/conversations/' + item['conversation_id'] + '/send', json={
            'expected_revision': 1, 'idempotency_key': 'public-held-send', 'prompt': 'Accepted while draining'})
        assert response.status_code == 200, response.text
        accepted_id = response.json()['round_id']
        assert client.get('/api/v1/conversations/' + item['conversation_id']).json()['pending']['state'] == 'queued'
        assert not calls
        freeze = request(store, 'freeze')
        assert client.post('/api/v1/maintenance', json=freeze.model_dump(mode='json')).status_code == 200
    # A fresh Store and app controller reconstruct the hold from SQLite alone.
    reopened = LatticeStore(lattice_env['config'])
    fresh = create_app(lattice_env['config'])
    with TestClient(fresh, base_url='http://127.0.0.1:9010', headers=headers) as client:
        assert client.get('/api/health').status_code == 200
        status = client.get('/api/v1/maintenance').json()
        assert status['phase'] == 'frozen'
        assert not calls
        before = counts(reopened)
        response = client.post('/api/v1/projects', json={'title': 'Frozen request'})
        assert response.status_code == 503, response.text
        assert response.json()['code'] == 'maintenance_deferred'
        assert counts(reopened) == before
        release = request(reopened, 'release')
        response = client.post('/api/v1/maintenance', json=release.model_dump(mode='json'))
        assert response.status_code == 200, response.text
        # Public requests yield to the owned task; no provider is involved.
        result = client.get('/api/v1/conversations/' + item['conversation_id']).json()
        assert result['rounds'][0]['round_id'] == accepted_id
        assert result['rounds'][0]['state'] == 'completed'
        assert result['rounds'][0]['response'] == 'Retained answer'
        assert len(calls) == 1
        assert client.post('/api/v1/maintenance', json=release.model_dump(mode='json')).status_code == 200
        assert len(calls) == 1


def test_fresh_process_recovers_hold_without_automatic_expiry(lattice_env):
    import sys
    store = lattice_env['store']
    held = Maintenance(store).transition(request(store, deadline_epoch=1))
    command = "from lattice import LatticeStore,LatticeConfig; from lattice.maintenance import Maintenance; from pathlib import Path; import json,sys; print(json.dumps(Maintenance(LatticeStore(LatticeConfig(data_root=Path(sys.argv[1]),axisvi_root=None))).status()))"
    result = subprocess.run([sys.executable, '-c', command, str(store.config.data_root)], check=True, capture_output=True, text=True, timeout=20)
    state = json.loads(result.stdout)
    assert state['event_id'] == held['event_id']
    assert state['phase'] == 'draining'
    assert state['overdue'] is True


def test_drain_gates_real_workflow_import_and_durable_claims(lattice_env):
    from test_workflows import _command_project, _command_review
    from test_durable_runs import _declaration, _start
    store = lattice_env['store']
    project, pack_sha = _command_project(store)
    args = dict(project_id=project['project_id'], pack_id='quaternary', expected_workflow_revision=1,
                pack_canonical_sha256=pack_sha, operation='language-status', arguments={'language': 'de'},
                review=_command_review(project['project_id'], pack_sha, 'language-status', {'language': 'de'}),
                idempotency_key='maintenance-command', boot_id='boot')
    run = store.declare_run(_declaration(lattice_env))
    store.admit_run(run['run_id'])
    import_args = dict(project_id=lattice_env['project']['project_id'], conversation_id='synthetic-source',
        provider='openai', transcript_sha256='1' * 64, refs_sha256='2' * 64, boot_id='boot')
    hold(store)
    with pytest.raises(MaintenanceDeferred):
        store.claim_workflow_command(**args)
    with pytest.raises(MaintenanceDeferred):
        store.claim_conversation_import(**import_args)
    with pytest.raises(MaintenanceDeferred):
        store.start_run_attempt(run['run_id'], _start('maintenance-run-start'))
    with store._connect() as conn:
        for table in ('workflow_commands', 'conversation_imports', 'run_attempts'):
            assert conn.execute('SELECT COUNT(*) FROM ' + table).fetchone()[0] == 0
    release = request(store, 'release')
    assert Maintenance(store).transition(release)['phase'] == 'recovering'
    with pytest.raises(MaintenanceDeferred):
        store.claim_workflow_command(**args)
    with pytest.raises(MaintenanceDeferred):
        store.claim_conversation_import(**import_args)
    with pytest.raises(MaintenanceDeferred):
        store.start_run_attempt(run['run_id'], _start('maintenance-run-start'))
    with store._connect() as conn:
        for table in ('workflow_commands', 'conversation_imports', 'run_attempts'):
            assert conn.execute('SELECT COUNT(*) FROM ' + table).fetchone()[0] == 0
    reconcile_release(lattice_env, release)
    # These identical inputs reach genuine valid claims after release, proving
    # deferral was neither validation failure nor an incomplete test fixture.
    assert store.claim_workflow_command(**args)['state'] == 'running'
    assert store.claim_conversation_import(**import_args)['claimed'] is True
    assert store.start_run_attempt(run['run_id'], _start('maintenance-run-start'))['state'] == 'running'


def test_batch_idempotent_return_paths_do_not_dispatch_through_hold(lattice_env, monkeypatch):
    from lattice.contracts import ExecutionSubmissionV1
    store = lattice_env['store']
    captured = {}
    original = store.insert_invocation_batch

    def insert(**kwargs):
        captured.update(kwargs)
        return original(**kwargs)

    monkeypatch.setattr(store, 'insert_invocation_batch', insert)
    value = ExecutionSubmissionV1(external_project_key='maintenance.fixture', operation_key='pending-batch',
        idempotency_key='maintenance-batch', actor='test', prompt='Do not dispatch during hold', route=lattice_env['route'])
    sealed = lattice_env['lattice'].seal_execution_submission(value)
    hold(store)
    before = store.latest_event_seq()
    with pytest.raises(MaintenanceDeferred):
        original(**captured)
    with pytest.raises(MaintenanceDeferred):
        store.admit_existing_invocation_batch(batch_id=captured['receipt']['batch_id'],
            idempotency_key=captured['idempotency_key'], create_request_sha256=captured['create_request_sha256'])
    assert store.latest_event_seq() == before
    assert counts(store)['attempts'] == 0
    assert store.get_external_submission(value.external_project_key, value.operation_key)['invocation_id'] == sealed['invocation_id']
    release = request(store, 'release')
    assert Maintenance(store).transition(release)['phase'] == 'recovering'
    before = store.latest_event_seq()
    with pytest.raises(MaintenanceDeferred):
        original(**captured)
    with pytest.raises(MaintenanceDeferred):
        store.admit_existing_invocation_batch(batch_id=captured['receipt']['batch_id'],
            idempotency_key=captured['idempotency_key'], create_request_sha256=captured['create_request_sha256'])
    assert store.latest_event_seq() == before
    assert counts(store)['attempts'] == 0

    async def complete(supervisor, attempt_id, cancel):
        output = supervisor.store.create_context_block(ContextBlockCreate(project_id=lattice_env['project']['project_id'],
            semantic_type='model-response', content='Synthetic release result'))
        supervisor.store.finish_attempt(attempt_id, state=AttemptState.succeeded, output_block_id=output['block_id'])

    monkeypatch.setattr(ExecutionSupervisor, '_run', complete)
    monkeypatch.setattr('lattice.supervisor.invoke_subscription', lambda *a, **kw: pytest.fail('provider dispatch forbidden'))
    reconcile_release(lattice_env, release)
    before = counts(store)
    assert original(**captured)['batch_id'] == captured['receipt']['batch_id']
    assert store.admit_existing_invocation_batch(batch_id=captured['receipt']['batch_id'],
        idempotency_key=captured['idempotency_key'], create_request_sha256=captured['create_request_sha256'])['batch_id'] == captured['receipt']['batch_id']
    assert counts(store) == before


def test_freeze_refuses_post_terminal_mutation_task_until_publication(lattice_env):
    import asyncio
    from fastapi import Response
    entered, complete = threading.Event(), threading.Event()
    token = ensure_cli_token(lattice_env['config'].operator_token)
    app = create_app(lattice_env['config'])

    @app.post('/api/v1/test-post-terminal')
    async def post_terminal():
        app.state.store.create_project(ProjectCreate(title='Admitted before projection'))
        entered.set()
        assert await asyncio.to_thread(complete.wait, 10)
        app.state.store.record_event(project_id=None, event_type='test.projected', subject_type='test', subject_id='projection', payload={})
        return Response(status_code=204)

    with TestClient(app, base_url='http://127.0.0.1:9010', headers={'authorization': 'Bearer ' + token}) as client:
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(client.post, '/api/v1/test-post-terminal')
            try:
                assert entered.wait(10)
                assert client.post('/api/v1/maintenance', json=request(app.state.store).model_dump(mode='json')).status_code == 200
                response = client.post('/api/v1/maintenance', json=request(app.state.store, 'freeze').model_dump(mode='json'))
                assert response.status_code == 409, response.text
                assert 'request:' in response.text
                assert client.get('/api/health').status_code == 200
            finally:
                complete.set()
            assert pending.result(timeout=10).status_code == 204
        response = client.post('/api/v1/maintenance', json=request(app.state.store, 'freeze').model_dump(mode='json'))
        assert response.status_code == 200, response.text
