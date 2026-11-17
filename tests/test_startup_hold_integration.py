"""Independent startup ordering and publication-ownership counterexamples."""
import asyncio
import threading

import httpx
import pytest
from fastapi import Response
from fastapi.testclient import TestClient

from lattice import LatticeStore
from lattice.security import ensure_cli_token
from lattice.contracts import ProjectCreate
from lattice.maintenance import Maintenance, MaintenanceDeferred
from lattice.server import create_app
from test_admission_maintenance import hold, request, invocation


def test_current_open_does_not_accept_missing_provider_definition(lattice_env, monkeypatch):
    from types import SimpleNamespace
    import lattice.store as module
    store = lattice_env['store']
    hold(store)
    profile = SimpleNamespace(profile_id='new-profile', provider_code='openai', harness='codex', model_code='new-model', definition=lambda: {'fixture': 'not admitted'})
    # A different provider keeps this fixture about missing admission rather
    # than constructing Codex's additional response-transport variant.
    monkeypatch.setattr(module, 'DEFAULT_ADAPTERS', [SimpleNamespace(provider_code='fixture', supported_models=('new-model',), select_model=lambda _: profile)])
    with pytest.raises(OSError, match='provider profile.*not admitted'):
        LatticeStore(lattice_env['config'])
    with store._connect() as conn:
        assert conn.execute("SELECT 1 FROM provider_profiles WHERE profile_id='new-profile'").fetchone() is None


def test_ordinary_open_reports_pinned_full_validation(lattice_env):
    reopened = LatticeStore(lattice_env['config'])
    assert reopened.open_validation['mode'] == 'history-validated'
    assert reopened.open_validation['current_rows_verified'] is True
    assert reopened.open_validation['proof_limit']


def test_changed_validator_still_rejects_divergent_mutable_rows(lattice_env, monkeypatch):
    store = lattice_env['store']
    # Preserve schema identity while simulating a view changed outside tracking.
    with store._connect() as conn:
        conn.create_function('lattice_replaying', 0, lambda: 1)
        conn.execute("UPDATE projects SET title='untracked change' WHERE project_id=?", (lattice_env['project']['project_id'],))
    monkeypatch.setattr(LatticeStore, '_open_code_digest', staticmethod(lambda: 'f' * 64))
    with pytest.raises(OSError, match='current view diverges'):
        LatticeStore(lattice_env['config'])


def test_schema_digest_accepts_rename_spelling_but_rejects_constraint_change():
    import sqlite3
    from contextlib import closing
    def digest(sql):
        with closing(sqlite3.connect(':memory:')) as conn:
            conn.execute(sql)
            return LatticeStore._schema_digest(conn)
    expected = digest('CREATE TABLE example(value TEXT CHECK(length(value)>0))')
    assert digest('CREATE TABLE "example"(value TEXT CHECK(length(value)>0))') == expected
    assert digest('CREATE TABLE "example"(value TEXT CHECK(length(value)>1))') != expected


def test_failed_release_stays_fenced_across_restart_then_recovers(lattice_env, monkeypatch):
    store = lattice_env['store']
    historical = store.create_attempt(invocation(lattice_env)['invocation_id'], 'failed-release', 'old-boot', 1)
    hold(store)
    original = LatticeStore.reconcile_orphans
    def failed(*args, **kwargs):
        raise OSError('synthetic reconciliation failure')
    monkeypatch.setattr(LatticeStore, 'reconcile_orphans', failed)
    token = ensure_cli_token(lattice_env['config'].operator_token)
    app = create_app(lattice_env['config'])
    command = request(store, 'release')
    with TestClient(app, base_url='http://127.0.0.1:9010', headers={'authorization':'Bearer '+token}, raise_server_exceptions=False) as client:
        assert client.post('/api/v1/maintenance', json=command.model_dump(mode='json')).status_code == 500
        status = client.get('/api/v1/maintenance').json()
        assert status['phase'] == 'recovering'
        assert 'synthetic reconciliation failure' in status['recovery_failure']['error']
        assert client.get('/api/health').json()['conversation_ready'] is False
        with pytest.raises(MaintenanceDeferred):
            store.create_project(ProjectCreate(title='must remain unaccepted'))
        assert store.get_attempt(historical['attempt_id'])['state'] == 'leased'
    monkeypatch.setattr(LatticeStore, 'reconcile_orphans', original)
    app = create_app(lattice_env['config'])
    with TestClient(app, base_url='http://127.0.0.1:9010', headers={'authorization':'Bearer '+token}) as client:
        status = client.get('/api/v1/maintenance').json()
        assert status['phase'] == 'recovering'
        assert status['startup_recovery']['state'] == 'held'
        response = client.post('/api/v1/maintenance', json=command.model_dump(mode='json'))
        assert response.status_code == 200, response.text
        assert response.json()['phase'] == 'serving'
        assert store.get_attempt(historical['attempt_id'])['state'] == 'orphaned'
        assert client.get('/api/health').json()['conversation_ready'] is True
        assert client.get('/api/health').json()['store_open_validation']['current_rows_verified'] is True


def test_retry_after_late_recovery_failure_does_not_duplicate_discovery_task(lattice_env, monkeypatch):
    from lattice.run_supervisor import DurableRunSupervisor
    store = lattice_env['store']
    hold(store)
    original = DurableRunSupervisor.start
    calls = []
    async def fail_once(self, **kwargs):
        calls.append(1)
        if len(calls) == 1:
            raise OSError('durable recovery temporarily unavailable')
        return await original(self, **kwargs)
    monkeypatch.setattr(DurableRunSupervisor, 'start', fail_once)
    token = ensure_cli_token(lattice_env['config'].operator_token)
    app = create_app(lattice_env['config'])
    command = request(store, 'release')
    with TestClient(app, base_url='http://127.0.0.1:9010', headers={'authorization':'Bearer '+token}, raise_server_exceptions=False) as client:
        assert client.post('/api/v1/maintenance', json=command.model_dump(mode='json')).status_code == 500
        assert client.post('/api/v1/maintenance', json=command.model_dump(mode='json')).status_code == 200
    assert calls == [1, 1]
    assert app.state.supervisor._recovery_queue.unfinished_tasks == 0


@pytest.mark.asyncio
async def test_startup_discovery_is_paged_off_loop_and_has_finite_frontier(lattice_env, monkeypatch):
    from lattice.supervisor import ExecutionSupervisor
    store = lattice_env['store']
    # Cheap base rows exercise the actual cursor query across a page boundary.
    with store.transaction() as conn:
        for index in range(70):
            conn.execute("INSERT INTO projects(project_id,title,purpose,created_at) VALUES(?,?,?,?)", (f'page-{index}', 'fixture', '', 'fixture'))
    loop_thread = threading.get_ident()
    original = store._open_connection
    def off_loop_connection():
        assert threading.get_ident() != loop_thread
        return original()
    pages = store._startup_pages('projects', "SELECT rowid AS _cursor,project_id FROM projects WHERE title='fixture'")
    monkeypatch.setattr(store, '_open_connection', off_loop_connection)
    first = await asyncio.to_thread(next, pages)
    assert len(first) == 64, 'startup page exceeded bound'
    monkeypatch.setattr(store, '_open_connection', original)
    store.create_project(ProjectCreate(title='fixture'))
    monkeypatch.setattr(store, '_open_connection', off_loop_connection)
    rest = [row async for row in ExecutionSupervisor._startup_items(pages)]
    assert len(rest) == 6
    assert {row['project_id'] for row in first + rest} == {f'page-{index}' for index in range(70)}


@pytest.mark.asyncio
async def test_discovery_control_rejects_unbounded_sql_page(lattice_env, monkeypatch):
    original = lattice_env['store']._open_connection
    class UnboundedPageConnection:
        def __init__(self):
            self.connection = original()
        def execute(self, sql, parameters=()):
            return self.connection.execute(sql.replace('LIMIT 64', 'LIMIT 64000'), parameters)
        def __getattr__(self, name):
            return getattr(self.connection, name)
    monkeypatch.setattr(lattice_env['store'], '_open_connection', UnboundedPageConnection)
    with pytest.raises(AssertionError, match='startup page exceeded bound'):
        await test_startup_discovery_is_paged_off_loop_and_has_finite_frontier(lattice_env, monkeypatch)


@pytest.mark.asyncio
async def test_queued_dispatch_failure_settles_off_loop(lattice_env, monkeypatch):
    from lattice.conversation_contracts import ConversationSend
    from lattice.conversations import ConversationStore
    from lattice.conversation_service import ConversationService
    from lattice.supervisor import ExecutionSupervisor
    from test_admission_maintenance import conversation
    store = lattice_env['store']
    item = conversation(lattice_env)
    sent = ConversationStore(store).send(item['conversation_id'], ConversationSend(expected_revision=1, idempotency_key='queue-failure', prompt='retained input'))
    async def fail_dispatch(*args):
        raise OSError('synthetic dispatch failure')
    monkeypatch.setattr(ConversationService, 'dispatch', fail_dispatch)
    loop_thread = threading.get_ident()
    original = store._open_connection
    def off_loop_connection():
        assert threading.get_ident() != loop_thread, 'queued reconciliation opened SQLite on event loop'
        return original()
    monkeypatch.setattr(store, '_open_connection', off_loop_connection)
    await ExecutionSupervisor(store)._dispatch_queued_conversations()
    monkeypatch.setattr(store, '_open_connection', original)
    with store._connect() as conn:
        assert conn.execute('SELECT state FROM conversation_rounds WHERE round_id=?', (sent['round_id'],)).fetchone()[0] == 'needs_attention'


def test_same_schema_open_validates_without_repeating_ddl(lattice_env, monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail('ordinary opening repeated schema mutation')
    for name in ('_install_change_triggers', '_backfill_change_ledger'):
        monkeypatch.setattr(LatticeStore, name, forbidden)
    reopened = LatticeStore(lattice_env['config'])
    assert reopened.get_project(lattice_env['project']['project_id'])['title'] == 'Test lattice'


def test_same_version_schema_drift_refuses_without_repair(lattice_env):
    store = lattice_env['store']
    with store._connect() as conn:
        conn.execute('DROP TRIGGER ledger_projects_update')
    with pytest.raises(OSError, match='schema'):
        LatticeStore(lattice_env['config'])
    with store._connect() as conn:
        assert conn.execute("SELECT 1 FROM sqlite_schema WHERE name='ledger_projects_update'").fetchone() is None


def test_release_reconciles_skipped_historical_attempt_once(lattice_env, monkeypatch):
    store = lattice_env['store']
    historical = store.create_attempt(invocation(lattice_env)['invocation_id'], 'before-hold', 'old-boot', 1)
    hold(store)
    calls = []
    original = LatticeStore.reconcile_orphans
    def reconcile(self, *args, **kwargs):
        calls.append(1)
        return original(self, *args, **kwargs)
    monkeypatch.setattr(LatticeStore, 'reconcile_orphans', reconcile)
    token = ensure_cli_token(lattice_env['config'].operator_token)
    app = create_app(lattice_env['config'])
    with TestClient(app, base_url='http://127.0.0.1:9010', headers={'authorization':'Bearer '+token}) as client:
        assert calls == []
        command = request(app.state.store, 'release')
        response = client.post('/api/v1/maintenance', json=command.model_dump(mode='json'))
        assert response.status_code == 200, response.text
        assert store.get_attempt(historical['attempt_id'])['state'] == 'orphaned'
        assert calls == [1]
        assert client.post('/api/v1/maintenance', json=command.model_dump(mode='json')).status_code == 200
        assert calls == [1]


@pytest.mark.asyncio
async def test_cancelled_request_keeps_publication_owned_until_thread_settles(lattice_env):
    entered, finish = threading.Event(), threading.Event()
    token = ensure_cli_token(lattice_env['config'].operator_token)
    app = create_app(lattice_env['config'])
    @app.post('/api/v1/test-owned-publication')
    async def publish():
        def work():
            entered.set()
            assert finish.wait(10)
            app.state.store.create_project(ProjectCreate(title='settled after cancellation'))
        await asyncio.to_thread(work)
        return Response(status_code=204)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://127.0.0.1:9010', headers={'authorization':'Bearer '+token}) as client:
            task = asyncio.create_task(client.post('/api/v1/test-owned-publication'))
            try:
                assert await asyncio.to_thread(entered.wait, 5)
                task.cancel()
                await asyncio.sleep(.02)
                drain = await client.post('/api/v1/maintenance', json=request(app.state.store).model_dump(mode='json'))
                assert drain.status_code == 200, drain.text
                frozen = await client.post('/api/v1/maintenance', json=request(app.state.store,'freeze').model_dump(mode='json'))
                assert frozen.status_code == 409, frozen.text
                assert (await client.get('/api/health')).status_code == 200
            finally:
                finish.set()
                await asyncio.gather(task, return_exceptions=True)
            assert any(p['title']=='settled after cancellation' for p in app.state.store.list_projects())
            frozen = await client.post('/api/v1/maintenance', json=request(app.state.store,'freeze').model_dump(mode='json'))
            assert frozen.status_code == 200, frozen.text
