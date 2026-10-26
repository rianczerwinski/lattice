"""Causal regressions for freeze lock order and qualified-schema reconstruction."""
import asyncio
import threading
import time

import httpx
import pytest

from lattice import LatticeConfig, LatticeStore
from lattice.contracts import AttemptState, ExecuteRequest, ProjectCreate
from lattice.security import ensure_cli_token
from lattice.server import create_app
from test_admission_maintenance import invocation, request


@pytest.mark.asyncio
async def test_freeze_endpoint_racing_synchronous_project_keeps_health_responsive(lattice_env, monkeypatch):
    from lattice import maintenance
    app = create_app(lattice_env['config'])
    store = app.state.store
    token = ensure_cli_token(lattice_env['config'].operator_token)
    reserved, project_entered = threading.Event(), threading.Event()
    original_blockers, original_create = maintenance.blockers, store.create_project
    loop_thread = threading.get_ident()
    armed = False

    def inspect_under_writer(conn, **kwargs):
        if armed and conn.in_transaction and threading.get_ident() != loop_thread:
            reserved.set()
            assert project_entered.wait(3), 'the actual project route did not enter'
        return original_blockers(conn, **kwargs)

    def synchronous_project(value):
        assert threading.get_ident() == loop_thread, 'fixture bypassed the synchronous async route'
        if value.title == 'racing project':
            project_entered.set()
        return original_create(value)

    monkeypatch.setattr(maintenance, 'blockers', inspect_under_writer)
    monkeypatch.setattr(store, 'create_project', synchronous_project)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app, raise_app_exceptions=False), base_url='http://127.0.0.1:9010', headers={'authorization': 'Bearer ' + token}) as client:
            assert (await client.post('/api/v1/maintenance', json=request(store).model_dump(mode='json'))).status_code == 200
            command = request(store, 'freeze').model_dump(mode='json')
            armed = True
            freezing = asyncio.create_task(client.post('/api/v1/maintenance', json=command))
            try:
                assert await asyncio.to_thread(reserved.wait, 3), 'freeze never reserved the SQLite writer'
                began = time.monotonic()
                project = asyncio.create_task(client.post('/api/v1/projects', json={'title': 'racing project'}))
                health = asyncio.create_task(client.get('/api/health'))
                frozen, raced, healthy = await asyncio.gather(freezing, project, health)
                elapsed = time.monotonic() - began
            finally:
                armed = False
                project_entered.set()
                await asyncio.gather(freezing, return_exceptions=True)
            assert project_entered.is_set()
            assert elapsed < 1.5, f'health/service loop stalled for {elapsed:.3f}s behind freeze'
            assert healthy.status_code == 200, healthy.text
            assert frozen.status_code in (200, 409), frozen.text
            if frozen.status_code == 409:
                assert 'request:' in frozen.text, 'outstanding synchronous request ownership was missed'
                assert raced.status_code == 200, raced.text
                frozen = await client.post('/api/v1/maintenance', json=request(store, 'freeze').model_dump(mode='json'))
            else:
                assert raced.status_code == 503, 'a request was accepted across the frozen boundary'
            assert frozen.status_code == 200, frozen.text
            assert frozen.json()['phase'] == 'frozen'
            before = await asyncio.to_thread(store.list_projects)
            refused = await client.post('/api/v1/projects', json={'title': 'after frozen boundary'})
            assert refused.status_code == 503, refused.text
            assert refused.json()['code'] == 'maintenance_deferred'
            assert await asyncio.to_thread(store.list_projects) == before
            assert (await client.get('/api/health')).status_code == 200


@pytest.mark.asyncio
@pytest.mark.parametrize('owner', ['provider-task:', 'conversation-dispatch:', 'observation-recovery'])
async def test_freeze_endpoint_keeps_nonrequest_publication_owned(lattice_env, monkeypatch, owner):
    app = create_app(lattice_env['config'])
    store, supervisor = app.state.store, app.state.supervisor
    item = invocation(lattice_env) if owner == 'provider-task:' else None
    entered, finish = threading.Event(), threading.Event()
    token = ensure_cli_token(lattice_env['config'].operator_token)

    async def pending_dispatch():
        entered.set()
        assert await asyncio.to_thread(finish.wait, 5)

    async def terminal_before_publication(attempt_id, _cancel):
        await asyncio.to_thread(store.finish_attempt, attempt_id, state=AttemptState.interrupted)
        await pending_dispatch()

    def pending_recovery():
        entered.set()
        assert finish.wait(5)

    async with app.router.lifespan_context(app):
        if supervisor._recovery_work is not None:
            await supervisor._recovery_work
        await asyncio.sleep(0)  # Let the completed worker's done callbacks settle.
        if owner == 'provider-task:':
            monkeypatch.setattr(supervisor, '_run', terminal_before_publication)
            attempt = await supervisor.execute(item['invocation_id'], ExecuteRequest(idempotency_key='publication-owner'))
            work = supervisor._tasks[attempt['attempt_id']]
        elif owner == 'conversation-dispatch:':
            monkeypatch.setattr(supervisor, '_dispatch_queued_conversations', pending_dispatch)
            supervisor.kick_conversations()
            work = next(iter(supervisor._conversation_dispatch_tasks))
        else:
            monkeypatch.setattr(supervisor, '_reconcile_observations', pending_recovery)
            supervisor._ensure_recovery_worker()
            work = supervisor._recovery_work
        try:
            assert await asyncio.to_thread(entered.wait, 3)
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://127.0.0.1:9010', headers={'authorization': 'Bearer ' + token}) as client:
                assert (await client.post('/api/v1/maintenance', json=request(store).model_dump(mode='json'))).status_code == 200
                status = (await client.get('/api/v1/maintenance')).json()
                assert status['blockers']['items'] == [], 'fixture must reach the post-ledger publication gap'
                assert any(label.startswith(owner) for label in status['local_blockers'])
                frozen = await client.post('/api/v1/maintenance', json=request(store, 'freeze').model_dump(mode='json'))
                assert frozen.status_code == 409, frozen.text
                assert owner in frozen.text
                assert (await client.get('/api/health')).status_code == 200
                finish.set()
                await work
                await asyncio.sleep(0)
                await asyncio.gather(*list(supervisor._conversation_dispatch_tasks))
                if supervisor._recovery_work is not None:
                    await supervisor._recovery_work
                await asyncio.sleep(0)
                frozen = await client.post('/api/v1/maintenance', json=request(store, 'freeze').model_dump(mode='json'))
                assert frozen.status_code == 200, frozen.text
        finally:
            finish.set()
            await work


@pytest.mark.asyncio
async def test_freeze_endpoint_keeps_durable_post_terminal_task_owned(lattice_env, tmp_path, monkeypatch):
    from test_run_supervisor import _bound_fixture
    app = create_app(lattice_env['config'])
    store, supervisor = app.state.store, app.state.run_supervisor
    declaration, _work_root, release = _bound_fixture(lattice_env, tmp_path, operation_key='publication-owner', behavior='normal')
    run = store.declare_run(declaration)
    store.admit_run(run['run_id'])
    release.write_text('continue\n')
    entered, finish = threading.Event(), threading.Event()
    original = supervisor._monitor

    async def delayed_task_settlement(execution):
        result = await original(execution)
        # Extend the actual monitor's task lifetime after real terminal/journal
        # completion. This proves task ownership, not slow synchronous disk I/O.
        entered.set()
        assert await asyncio.to_thread(finish.wait, 10)
        return result

    monkeypatch.setattr(supervisor, '_monitor', delayed_task_settlement)
    token = ensure_cli_token(lattice_env['config'].operator_token)
    async with app.router.lifespan_context(app):
        attempt = await supervisor.execute(run['run_id'], 'durable-publication-owner')
        try:
            assert await asyncio.to_thread(entered.wait, 10), 'actual durable monitor did not complete'
            assert store.get_run_attempt(attempt['attempt_id'])['state'] == 'completed'
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://127.0.0.1:9010', headers={'authorization': 'Bearer ' + token}) as client:
                assert (await client.post('/api/v1/maintenance', json=request(store).model_dump(mode='json'))).status_code == 200
                status = (await client.get('/api/v1/maintenance')).json()
                assert status['blockers']['items'] == []
                frozen = await client.post('/api/v1/maintenance', json=request(store, 'freeze').model_dump(mode='json'))
                assert frozen.status_code == 409, frozen.text
                assert 'durable-task:' in frozen.text
                assert (await client.get('/api/health')).status_code == 200
                finish.set()
                terminal = await supervisor.wait(attempt['attempt_id'])
                assert terminal['state'] == 'completed'
                frozen = await client.post('/api/v1/maintenance', json=request(store, 'freeze').model_dump(mode='json'))
                assert frozen.status_code == 200, frozen.text
        finally:
            finish.set()
            await supervisor.wait(attempt['attempt_id'])


# This executable historical definition is supported by the loom_* aliases in
# Store._open_connection and the existing test_kernel historical-trigger case.
HISTORICAL_TRIGGER = """CREATE TRIGGER events_append_integrity AFTER INSERT ON events WHEN loom_replaying()=0 BEGIN
    INSERT INTO append_integrity(stream,source_seq,prev_sha256,entry_sha256,created_at)
    VALUES('event',NEW.seq,COALESCE((SELECT entry_sha256 FROM append_integrity ORDER BY seq DESC LIMIT 1),'0000000000000000000000000000000000000000000000000000000000000000'),loom_integrity_hash('event',COALESCE((SELECT entry_sha256 FROM append_integrity ORDER BY seq DESC LIMIT 1),'0000000000000000000000000000000000000000000000000000000000000000'),NEW.seq,NEW.event_id,NEW.project_id,NEW.event_type,NEW.subject_type,NEW.subject_id,NEW.payload_json,NEW.payload_sha256,NEW.occurred_at),loom_stamp());
END;"""


def historical_store(tmp_path, monkeypatch):
    config = LatticeConfig(data_root=tmp_path / 'historical', axisvi_root=None)
    # Construct the supported database before its first schema qualification;
    # no existing receipt or history is deleted/rewritten to make the fixture.
    with monkeypatch.context() as fixture:
        fixture.setattr(LatticeStore, '_record_open_contract', lambda *args, **kwargs: None)
        store = LatticeStore(config)
    store.create_project(ProjectCreate(title='historical schema, exact history'))
    with store._connect() as conn:
        assert conn.execute("SELECT COUNT(*) FROM events WHERE event_type='store.open-contract'").fetchone()[0] == 0
        conn.execute('DROP TRIGGER events_append_integrity')
        conn.execute(HISTORICAL_TRIGGER)
    qualified = LatticeStore(config)
    assert qualified.open_validation['mode'] == 'history-qualified'
    with qualified._connect() as conn:
        assert conn.execute("SELECT COUNT(*) FROM events WHERE event_type='store.open-contract'").fetchone()[0] == 1
    return qualified


def retained_history(store):
    with store._connect() as conn:
        return {table: [tuple(row) for row in conn.execute(f'SELECT * FROM {table} ORDER BY {key}')]
                for table, key in [('events', 'seq'), ('ledger_changes', 'seq'), ('append_integrity', 'seq'), ('schema_migrations', 'version')]}


def test_historical_trigger_qualified_rebuild_reopens_with_exact_history(tmp_path, monkeypatch):
    store = historical_store(tmp_path, monkeypatch)
    before, digest = retained_history(store), store.state_digest()
    with store._connect() as conn:
        schema = [tuple(row) for row in conn.execute("SELECT type,name,tbl_name,sql FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%' ORDER BY type,name")]
    destination = tmp_path / 'reconstructed' / 'lattice.sqlite3'
    assert store.rebuild_database(destination) == digest
    for _ in range(2):
        rebuilt = LatticeStore(LatticeConfig(data_root=destination.parent, axisvi_root=None))
        assert rebuilt.open_validation['mode'] == 'history-validated'
        assert rebuilt.state_digest() == digest
        assert retained_history(rebuilt) == before
    assert retained_history(store) == before
    with rebuilt._connect() as conn:
        assert [tuple(row) for row in conn.execute("SELECT type,name,tbl_name,sql FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%' ORDER BY type,name")] == schema
        assert conn.execute("SELECT sql FROM sqlite_schema WHERE name='events_append_integrity'").fetchone()[0] == HISTORICAL_TRIGGER.rstrip(';')
    # Copying the definition is insufficient if replay aliases are not reset to
    # their normal executable meanings on the published Store's connections.
    rebuilt.record_event(project_id=None, event_type='compatibility.checked', subject_type='store', subject_id='historical', payload={'executable': True})
    after = retained_history(rebuilt)
    assert len(after['events']) == len(before['events']) + 1
    assert after['events'][:-1] == before['events']
    assert after['append_integrity'][:-1] == before['append_integrity']
    assert len(after['append_integrity']) == len(before['append_integrity']) + 1
    rebuilt.state_digest()  # Verify the newly extended integrity chain as well.


@pytest.mark.parametrize('operation', ['open', 'rebuild'])
def test_qualified_historical_schema_change_is_refused(tmp_path, monkeypatch, operation):
    store = historical_store(tmp_path, monkeypatch)
    before = retained_history(store)
    with store._connect() as conn:
        conn.execute('DROP TRIGGER events_append_integrity')
        conn.execute(HISTORICAL_TRIGGER.replace('loom_replaying()=0', 'loom_replaying()=0 AND 1=1'))
    destination = tmp_path / 'must-not-publish' / 'lattice.sqlite3'
    with pytest.raises(OSError, match='schema identity changed'):
        if operation == 'open':
            LatticeStore(store.config)
        else:
            store.rebuild_database(destination)
    assert not destination.parent.exists()
    assert retained_history(store) == before
