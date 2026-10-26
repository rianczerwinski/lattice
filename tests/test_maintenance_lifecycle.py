"""Maintenance lifecycle: immutable history and actual public restoration controls."""
import json
from pathlib import Path

import pytest

from lattice import LatticeConfig, LatticeStore
from lattice.contracts import ProjectCreate
from lattice.maintenance import Maintenance, MaintenanceDeferred, recovery_scope
from test_admission_maintenance import hold, request
from test_startup_source_repairs import retained_history


def history(store):
    with store._connect() as conn:
        return {**retained_history(store), 'schema': [tuple(r) for r in conn.execute("SELECT type,name,tbl_name,sql FROM sqlite_schema ORDER BY type,name")]}


def freeze(store, phase):
    hold(store)
    if phase == 'frozen':
        Maintenance(store).transition(request(store, 'freeze'))
    elif phase == 'recovering':
        Maintenance(store).transition(request(store, 'release'))


@pytest.mark.parametrize('phase', ['draining', 'frozen', 'recovering'])
def test_held_legacy_constructor_refuses_before_any_initialization(tmp_path, monkeypatch, phase):
    import lattice.store as module
    config = LatticeConfig(data_root=tmp_path / 'legacy', axisvi_root=None)
    with monkeypatch.context() as old:
        old.setattr(module, 'SCHEMA_VERSION', 16)
        old.setattr(module, 'DDL', module.DDL.replace("'terminal','withdrawn'", "'terminal'"))
        old.setattr(LatticeStore, '_migrate_external_withdrawal', lambda *args: None)
        store = LatticeStore(config)
    freeze(store, phase)
    before = history(store)
    calls = []
    monkeypatch.setattr(module, 'pre_migration_snapshot_if_needed', lambda *args, **kw: calls.append('snapshot'))
    with pytest.raises(MaintenanceDeferred):
        LatticeStore(config)
    assert calls == [], 'held constructor entered snapshot/migration machinery'
    assert history(store) == before


@pytest.mark.parametrize('phase', ['draining', 'frozen', 'recovering'])
def test_held_rebuild_refuses_without_publishing_or_history_change(lattice_env, tmp_path, phase):
    store = lattice_env['store']
    freeze(store, phase)
    assert Maintenance(store).status()['blockers'] == {'items': [], 'truncated': False}
    before = history(store)
    destination = tmp_path / 'forbidden-rebuild' / 'lattice.sqlite3'
    with pytest.raises(MaintenanceDeferred):
        store.rebuild_database(destination)
    assert not destination.parent.exists()
    assert history(store) == before
    # Authority to reconcile this source does not authorize publishing a new
    # root with foreign maintenance identity and no verified restore receipt.
    with recovery_scope(Maintenance(store).status()['event_id']), pytest.raises(MaintenanceDeferred):
        store.rebuild_database(destination)
    assert not destination.parent.exists()
    assert history(store) == before


@pytest.mark.parametrize('phase', ['draining', 'frozen', 'recovering'])
def test_held_changed_code_constructor_is_read_only(lattice_env, monkeypatch, phase):
    store = lattice_env['store']
    freeze(store, phase)
    before = history(store)
    monkeypatch.setattr(LatticeStore, '_open_code_digest', staticmethod(lambda: 'e' * 64))
    reopened = LatticeStore(store.config)
    assert reopened.open_validation['current_rows_verified'] is True
    assert Maintenance(reopened).held()
    assert history(reopened) == before


def test_exact_recovery_scope_preserves_mutations_but_fences_execution(lattice_env):
    store = lattice_env['store']
    freeze(store, 'recovering')
    current = Maintenance(store).status()
    with recovery_scope('wrong-event'), pytest.raises(MaintenanceDeferred):
        store.create_project(ProjectCreate(title='wrong scope'))
    with recovery_scope(current['event_id']):
        assert store.create_project(ProjectCreate(title='owned recovery'))['title'] == 'owned recovery'
        with store.transaction() as conn, pytest.raises(MaintenanceDeferred):
            from lattice.maintenance import gate
            gate(conn, execution=True)


def legacy_store(tmp_path, monkeypatch):
    import lattice.store as module
    with monkeypatch.context() as old:
        old.setattr(module, 'SCHEMA_VERSION', 16)
        old.setattr(module, 'DDL', module.DDL.replace("'terminal','withdrawn'", "'terminal'"))
        old.setattr(LatticeStore, '_migrate_external_withdrawal', lambda *args: None)
        return LatticeStore(LatticeConfig(data_root=tmp_path / 'legacy-race', axisvi_root=None))


def test_constructor_rechecks_hold_after_preflight_before_ddl(tmp_path, monkeypatch):
    import threading
    from concurrent.futures import ThreadPoolExecutor
    import lattice.store as module
    store = legacy_store(tmp_path, monkeypatch)
    monkeypatch.setattr(module, 'pre_migration_snapshot_if_needed', lambda *a, **kw: None)
    entered, proceed = threading.Event(), threading.Event()
    original = LatticeStore._initialize_schema
    def initialize(self, conn):
        entered.set()
        assert proceed.wait(5)
        return original(self, conn)
    monkeypatch.setattr(LatticeStore, '_initialize_schema', initialize)
    with ThreadPoolExecutor() as pool:
        opened = pool.submit(LatticeStore, store.config)
        try:
            assert entered.wait(5)
            hold(store)
            before = history(store)
        finally:
            proceed.set()
        with pytest.raises(MaintenanceDeferred):
            opened.result(timeout=5)
    assert history(store) == before


def test_initialization_retains_writer_through_helper_migrations(tmp_path, monkeypatch):
    import threading
    from concurrent.futures import ThreadPoolExecutor, TimeoutError
    import lattice.store as module
    store = legacy_store(tmp_path, monkeypatch)
    command = request(store)
    monkeypatch.setattr(module, 'pre_migration_snapshot_if_needed', lambda *a, **kw: None)
    entered, proceed, attempted = threading.Event(), threading.Event(), threading.Event()
    original = LatticeStore._register_provider_profiles
    def profiles(conn, *, admit=True):
        if admit:
            entered.set()
            assert proceed.wait(5)
        return original(conn, admit=admit)
    def drain():
        attempted.set()
        return Maintenance(store).transition(command)
    monkeypatch.setattr(LatticeStore, '_register_provider_profiles', staticmethod(profiles))
    with ThreadPoolExecutor() as pool:
        opened = pool.submit(LatticeStore, store.config)
        assert entered.wait(5)
        draining = pool.submit(drain)
        try:
            assert attempted.wait(5)
            with pytest.raises(TimeoutError):
                draining.result(timeout=.1)
        finally:
            proceed.set()
        assert opened.result(timeout=5).open_validation['mode'] == 'migration'
        assert draining.result(timeout=5)['phase'] == 'draining'
    with store._connect() as conn:
        assert conn.execute('SELECT max(version) FROM schema_migrations').fetchone()[0] == 17
        assert conn.execute('PRAGMA foreign_key_check').fetchone() is None


def test_frozen_unqualified_current_schema_appends_no_receipt(tmp_path, monkeypatch):
    with monkeypatch.context() as fixture:
        fixture.setattr(LatticeStore, '_record_open_contract', lambda *a, **kw: None)
        store = LatticeStore(LatticeConfig(data_root=tmp_path / 'unqualified', axisvi_root=None))
    freeze(store, 'frozen')
    before = history(store)
    reopened = LatticeStore(store.config)
    assert reopened.open_validation['mode'] == 'history-qualified'
    assert history(reopened) == before
    with reopened._connect() as conn:
        assert conn.execute("SELECT count(*) FROM events WHERE event_type='store.open-contract'").fetchone()[0] == 0


@pytest.mark.parametrize('phase', ['draining', 'frozen', 'recovering'])
def test_restore_held_source_preserves_hold_and_blocks_ordinary_writes(lattice_env, tmp_path, phase):
    from lattice import snapshot
    from lattice.historical_restore import check_boundary
    from test_snapshot_active import provider, durable
    from test_snapshot_restore_boundary import pending
    from conftest import completed_invocation
    store = lattice_env['store']
    completed_invocation(lattice_env, 'completed request', 'retained completed response')
    pending(lattice_env)
    if phase != 'frozen':
        provider(lattice_env)
        durable(lattice_env)
    freeze(store, phase)
    before = retained_history(store)
    saved = snapshot.create_online_snapshot(store.config.data_root, reason='held-lifecycle')
    destination = tmp_path / 'restored-held'
    snapshot.restore_snapshot(saved, destination)
    boundary = check_boundary(destination)
    assert boundary is not None
    restored = LatticeStore(LatticeConfig(data_root=destination, axisvi_root=None))
    current = Maintenance(restored).status()
    assert current['phase'] == phase
    assert current['identity_matches'] is False
    for table, rows in before.items():
        assert retained_history(restored)[table][:len(rows)] == rows
    with pytest.raises(MaintenanceDeferred):
        restored.create_project(ProjectCreate(title='must not inherit source write authority'))
    assert retained_history(store) == before


@pytest.fixture
def restored_hold(lattice_env, tmp_path, request):
    from lattice import snapshot
    from test_snapshot_active import provider, durable
    from test_snapshot_restore_boundary import pending
    from conftest import completed_invocation
    phase = getattr(request, 'param', 'frozen')
    store = lattice_env['store']
    completed_invocation(lattice_env, 'retained round', 'retained response')
    conversation_id, sent = pending(lattice_env)
    if phase != 'frozen':
        provider(lattice_env)
        durable(lattice_env)
    freeze(store, phase)
    original = history(store)
    saved = snapshot.create_online_snapshot(store.config.data_root, reason='adopt-held-lifecycle')
    destination = tmp_path / 'adopted-root'
    snapshot.restore_snapshot(saved, destination)
    config = LatticeConfig(data_root=destination, port=9010, axisvi_root=None)
    restored = LatticeStore(config)
    current = Maintenance(restored).status()
    from lattice.contracts import MaintenanceTransitionV1
    command = MaintenanceTransitionV1(action='adopt-restore', maintenance_id=current['maintenance_id'],
        owner=current['owner'], reason='Adopt this verified restore; keep admission closed',
        expected_event_id=current['event_id'], identity=current['identity'],
        source_identity=current['hold_identity'], restore_receipt=current['restore_receipt'])
    return dict(store=restored, config=config, source=store, original=original, command=command,
                conversation_id=conversation_id, sent=sent, snapshot=saved, phase=phase)


def public_client(config, *, raise_errors=True):
    from fastapi.testclient import TestClient
    from lattice.server import create_app
    from lattice.security import ensure_cli_token
    token = ensure_cli_token(config.operator_token)
    return TestClient(create_app(config), base_url='http://127.0.0.1:9010',
                      headers={'authorization': 'Bearer ' + token}, raise_server_exceptions=raise_errors)


def process_traps(monkeypatch):
    import lattice.run_supervisor as runs
    import lattice.supervisor as providers
    calls = []
    def forbidden(*args, **kwargs):
        calls.append((args, kwargs))
        raise AssertionError('historical execution/process authority was used')
    monkeypatch.setattr(runs, 'terminate_and_prove_process_dead', forbidden)
    monkeypatch.setattr(runs, 'load_process_identity', forbidden)
    monkeypatch.setattr(providers, 'invoke_subscription', forbidden)
    return calls


@pytest.mark.parametrize('restored_hold', ['draining', 'frozen', 'recovering'], indirect=True)
def test_public_adoption_separate_release_and_restart_preserve_history(restored_hold, monkeypatch):
    env = restored_hold
    calls = process_traps(monkeypatch)
    store, command = env['store'], env['command']
    before = history(store)
    with public_client(env['config']) as client:
        assert client.get('/api/health').json()['conversation_ready'] is False
        status = client.get('/api/v1/maintenance').json()
        assert status['startup_recovery']['state'] == 'held'
        assert client.post('/api/v1/maintenance', json=request(store, 'release').model_dump(mode='json')).status_code == 409
        assert client.post('/api/v1/projects', json={'title': 'must stay unaccepted'}).status_code == 503
        adopted = client.post('/api/v1/maintenance', json=command.model_dump(mode='json'))
        assert adopted.status_code == 200, adopted.text
        state = adopted.json()
        assert state['phase'] == 'frozen'
        assert state['previous_event_id'] == command.expected_event_id
        assert state['identity'] == command.identity
        assert state['restore_adoption'] == {'receipt': command.restore_receipt, 'source_identity': command.source_identity,
            'source_event_id': command.expected_event_id, 'source_phase': env['phase']}
        after = history(store)
        assert after['events'][:-1] == before['events']
        assert len(after['events']) == len(before['events']) + 1
        assert after['ledger_changes'] == before['ledger_changes']
        assert after['append_integrity'][:-1] == before['append_integrity']
        assert len(after['append_integrity']) == len(before['append_integrity']) + 1
        assert after['schema_migrations'] == before['schema_migrations']
        assert after['schema'] == before['schema']
        assert client.post('/api/v1/maintenance', json=command.model_dump(mode='json')).json() == state
        assert history(store) == after, 'adoption replay appended history'
        assert client.get('/api/health').json()['conversation_ready'] is False
    # Restart never treats successful adoption as release or process authority.
    with public_client(env['config']) as client:
        assert client.get('/api/v1/maintenance').json()['phase'] == 'frozen'
        assert client.get('/api/health').json()['conversation_ready'] is False
        release = request(store, 'release')
        response = client.post('/api/v1/maintenance', json=release.model_dump(mode='json'))
        assert response.status_code == 200, response.text
        assert response.json()['phase'] == 'serving'
        assert response.json()['restore_adoption'] == state['restore_adoption']
        assert client.get('/api/health').json()['conversation_ready'] is True
        released = history(store)
        assert client.post('/api/v1/maintenance', json=release.model_dump(mode='json')).status_code == 200
        assert history(store) == released
    with public_client(env['config']) as client:
        assert client.get('/api/health').json()['conversation_ready'] is True
        assert client.get('/api/v1/maintenance').json()['phase'] == 'serving'
    with store._connect() as conn:
        assert conn.execute('SELECT state FROM conversation_rounds WHERE round_id=?', (env['sent']['round_id'],)).fetchone()[0] == 'needs_attention'
        assert conn.execute("SELECT count(*) FROM attempts WHERE state IN ('leased','running')").fetchone()[0] == 0
    for table, rows in env['original'].items():
        actual = history(store)[table]
        assert (actual[:len(rows)] if table != 'schema' else actual) == rows
    assert history(env['source']) == env['original']
    assert calls == []


def test_public_adoption_refuses_wrong_bindings_without_history_change(restored_hold, monkeypatch):
    import copy
    env = restored_hold
    calls = process_traps(monkeypatch)
    good = env['command'].model_dump(mode='json')
    changes = [('identity', {**good['identity'], 'root_inode': -1}), ('source_identity', {**good['source_identity'], 'database_inode': -1}),
               ('restore_receipt', {**good['restore_receipt'], 'content_ref': 'lattice:blob/' + '0' * 64}),
               ('restore_receipt', {**good['restore_receipt'], 'event_seq': -1}),
               ('owner', 'wrong-owner'), ('maintenance_id', 'wrong-operation'), ('expected_event_id', 'stale-event')]
    with public_client(env['config']) as client:
        before = history(env['store'])
        for key, value in changes:
            bad = copy.deepcopy(good); bad[key] = value
            response = client.post('/api/v1/maintenance', json=bad)
            assert response.status_code == 409, (key, response.text)
            assert history(env['store']) == before
        assert client.post('/api/v1/maintenance', json=good).status_code == 200
        adopted = history(env['store'])
        for key, value in [('identity', good['source_identity']), ('owner', 'wrong-owner'), ('expected_event_id', good['expected_event_id'])]:
            release = request(env['store'], 'release').model_dump(mode='json'); release[key] = value
            assert client.post('/api/v1/maintenance', json=release).status_code == 409
            assert history(env['store']) == adopted
    assert calls == []


def test_source_instance_hold_cannot_use_restore_adoption_or_wrong_release(lattice_env):
    store = lattice_env['store']
    freeze(store, 'frozen')
    before = history(store)
    with public_client(store.config) as client:
        for key, value in [('owner', 'wrong-owner'), ('maintenance_id', 'wrong-operation'), ('expected_event_id', 'stale-event'), ('identity', {'root': 'wrong-root'})]:
            bad = request(store, 'release').model_dump(mode='json'); bad[key] = value
            assert client.post('/api/v1/maintenance', json=bad).status_code == 409
        bad = request(store, 'release').model_dump(mode='json')
        bad.update(action='adopt-restore', restore_receipt={'artifact_id': 'fiction'}, source_identity=bad['identity'])
        assert client.post('/api/v1/maintenance', json=bad).status_code == 409
        assert history(store) == before


def test_adoption_rollback_and_postcommit_process_death_replay(restored_hold, tmp_path, monkeypatch):
    import os
    import subprocess
    import sys
    env = restored_hold
    store, command = env['store'], env['command']
    before = history(store)
    event = store._event
    def fail_after_insert(*args, **kwargs):
        value = event(*args, **kwargs)
        if kwargs.get('event_type') == 'maintenance.state':
            raise OSError('adoption interrupted before commit')
        return value
    with monkeypatch.context() as fault:
        fault.setattr(store, '_event', fail_after_insert)
        with pytest.raises(OSError, match='before commit'):
            Maintenance(store).transition(command)
    assert history(store) == before
    request_path = tmp_path / 'adoption-request.json'
    request_path.write_text(command.model_dump_json())
    script = r"""
import json,os,sys
from pathlib import Path
from lattice import LatticeConfig,LatticeStore
from lattice.contracts import MaintenanceTransitionV1
from lattice.maintenance import Maintenance
store=LatticeStore(LatticeConfig(data_root=Path(sys.argv[1]),axisvi_root=None))
request=MaintenanceTransitionV1.model_validate_json(Path(sys.argv[2]).read_bytes())
Maintenance(store).transition(request)
os._exit(74)
"""
    for ordinal in range(2):
        result = subprocess.run([sys.executable, '-c', script, str(store.config.data_root), str(request_path)], capture_output=True, text=True, timeout=30)
        assert result.returncode == 74, result.stdout + result.stderr
        current = history(store)
        if ordinal == 0:
            committed = current
            assert current['events'][:-1] == before['events']
        else:
            assert current == committed
    calls = process_traps(monkeypatch)
    with public_client(env['config']) as client:
        assert client.get('/api/v1/maintenance').json()['phase'] == 'frozen'
        assert client.post('/api/v1/maintenance', json=command.model_dump(mode='json')).status_code == 200
        assert history(store) == committed
        release = request(store, 'release').model_dump(mode='json')
        assert client.post('/api/v1/maintenance', json=release).json()['phase'] == 'serving'
    assert calls == []



def test_restored_release_failure_stays_held_then_same_request_recovers_after_restart(restored_hold, monkeypatch):
    env = restored_hold
    calls = process_traps(monkeypatch)
    original = LatticeStore.reconcile_orphans
    def interrupted(*args, **kwargs):
        raise OSError('restored release recovery interrupted')
    with public_client(env['config'], raise_errors=False) as client:
        assert client.post('/api/v1/maintenance', json=env['command'].model_dump(mode='json')).status_code == 200
        release = request(env['store'], 'release').model_dump(mode='json')
        monkeypatch.setattr(LatticeStore, 'reconcile_orphans', interrupted)
        response = client.post('/api/v1/maintenance', json=release)
        assert response.status_code == 500
        status = client.get('/api/v1/maintenance').json()
        assert status['phase'] == 'recovering'
        assert status['restore_adoption']['receipt'] == env['command'].restore_receipt
        assert 'restored release recovery interrupted' in status['recovery_failure']['error']
        assert client.post('/api/v1/projects', json={'title': 'cannot cross failed recovery'}).status_code == 503
        assert client.get('/api/health').json()['conversation_ready'] is False
    monkeypatch.setattr(LatticeStore, 'reconcile_orphans', original)
    with public_client(env['config']) as client:
        assert client.get('/api/v1/maintenance').json()['phase'] == 'recovering'
        assert client.get('/api/health').json()['conversation_ready'] is False
        assert client.post('/api/v1/maintenance', json=release).json()['phase'] == 'serving'
        after = history(env['store'])
        assert client.post('/api/v1/maintenance', json=release).status_code == 200
        assert history(env['store']) == after
    assert calls == []


def test_adoption_revalidates_actual_receipt_pointer_and_stays_inspectable(restored_hold):
    from lattice.historical_restore import POINTER
    env = restored_hold
    pointer = env['config'].data_root / POINTER
    original = pointer.read_bytes()
    with public_client(env['config'], raise_errors=False) as client:
        before = history(env['store'])
        pointer.write_text('{}')
        response = client.post('/api/v1/maintenance', json=env['command'].model_dump(mode='json'))
        assert response.status_code == 500
        assert client.get('/api/v1/maintenance').json()['phase'] == env['phase']
        assert client.get('/api/health').json()['conversation_ready'] is False
        assert history(env['store']) == before
        pointer.write_bytes(original)
        assert client.post('/api/v1/maintenance', json=env['command'].model_dump(mode='json')).status_code == 200


def test_cli_and_client_adoption_use_existing_public_transition(restored_hold, tmp_path, monkeypatch, capsys):
    import argparse
    from lattice.client import LatticeClient
    from lattice.cli import command_maintenance
    env = restored_hold
    request_file = tmp_path / 'explicit-adoption.json'
    request_file.write_text(env['command'].model_dump_json())
    with public_client(env['config']) as http:
        requests = []
        def bridge(self, method, path, payload=None):
            requests.append((method, path, payload))
            response = http.request(method, path, json=payload) if payload is not None else http.request(method, path)
            assert response.status_code == 200, response.text
            return response.json()
        monkeypatch.setattr(LatticeClient, '_request', bridge)
        monkeypatch.setattr(LatticeClient, 'from_environment', classmethod(lambda cls: cls('http://127.0.0.1:9010', 'bridge-token', '127.0.0.1:9010')))
        assert command_maintenance(argparse.Namespace(request=str(request_file))) == 0
        assert json.loads(capsys.readouterr().out)['phase'] == 'frozen'
        assert requests[-1][1] == '/api/v1/maintenance'
        assert requests[-1][2]['restore_receipt'] == env['command'].restore_receipt
        assert requests[-1][2]['source_identity'] == env['command'].source_identity
        assert command_maintenance(argparse.Namespace(request=None)) == 0
        assert json.loads(capsys.readouterr().out)['identity_matches'] is True
        release = request(env['store'], 'release')
        assert LatticeClient.from_environment().maintenance_transition(release)['phase'] == 'serving'
        assert 'restore_receipt' not in requests[-1][2]
        assert 'source_identity' not in requests[-1][2]


def test_original_transition_request_hash_remains_replayable(lattice_env):
    from lattice.canonical import canonical_bytes, sha256_bytes
    command = request(lattice_env['store'])
    original = command.model_dump(mode='json', exclude={'restore_receipt', 'source_identity'})
    result = Maintenance(lattice_env['store']).transition(command)
    assert result['request_sha256'] == sha256_bytes(canonical_bytes(original))
    before = history(lattice_env['store'])
    reopened = LatticeStore(lattice_env['config'])
    assert Maintenance(reopened).transition(command) == result
    assert history(reopened) == before
