"""A committed hold after preflight explains BUSY, but not other SQL errors."""
from contextlib import contextmanager
import sqlite3
import time

import pytest
from fastapi.testclient import TestClient

from lattice import maintenance
from lattice.contracts import ProjectCreate
from lattice.maintenance import Maintenance, MaintenanceDeferred, recovery_scope
from lattice.security import ensure_cli_token
from lattice.server import create_app
from test_admission_maintenance import conversation, counts, hold, request
from test_maintenance_writer_refusal import bounded_connections, closed_hold, writer


@contextmanager
def contention_after_preflight(store, monkeypatch, phase):
    """Commit the transition, then reserve the writer before BEGIN can run."""
    hold(store)
    command = request(store, 'freeze')
    original = maintenance.gate
    observed = []
    current = {}
    blocker = sqlite3.connect(store.config.database, timeout=0,
                              isolation_level=None, check_same_thread=False)

    def raced_gate(conn, **kwargs):
        observed.append(conn.in_transaction)
        original(conn, **kwargs)
        if len(observed) == 1:
            assert not conn.in_transaction
            if phase != 'draining':
                current.update(Maintenance(store).transition(command))
                if phase == 'recovering':
                    current.update(Maintenance(store).transition(request(store, 'release')))
            blocker.execute('BEGIN IMMEDIATE')

    monkeypatch.setattr(maintenance, 'gate', raced_gate)
    try:
        yield current, observed
    finally:
        blocker.rollback()
        blocker.close()


@pytest.mark.concurrency
@pytest.mark.parametrize('phase', ['frozen', 'recovering'])
def test_store_busy_after_preflight_reports_committed_hold(lattice_env, monkeypatch, phase):
    store = lattice_env['store']
    statements = bounded_connections(monkeypatch)
    before = counts(store)
    with contention_after_preflight(store, monkeypatch, phase) as (current, observed):
        with pytest.raises(MaintenanceDeferred) as caught:
            store.create_project(ProjectCreate(title='Rejected raced mutation'))
        assert caught.value.state['event_id'] == current['event_id']
        assert observed == [False, False], 'failed BEGIN must leave a fresh autocommit read'
        assert isinstance(caught.value.__context__, sqlite3.OperationalError)
        assert caught.value.__context__.sqlite_errorcode == sqlite3.SQLITE_BUSY
    assert 'BEGIN IMMEDIATE' in statements
    assert counts(store) == before


@pytest.mark.concurrency
@pytest.mark.parametrize('phase', ['frozen', 'recovering'])
def test_api_busy_after_preflight_returns_truthful_503(lattice_env, monkeypatch, phase):
    store = lattice_env['store']
    item = conversation(lattice_env)
    app = create_app(lattice_env['config'])
    monkeypatch.setattr(app.state.supervisor, 'kick_conversations',
                        lambda: pytest.fail('a refused send cannot dispatch'))
    token = ensure_cli_token(lattice_env['config'].operator_token)
    bounded_connections(monkeypatch)
    before = counts(store)
    with TestClient(app, base_url='http://127.0.0.1:9010',
                    headers={'authorization': 'Bearer ' + token},
                    raise_server_exceptions=False) as client:
        # Install the deterministic race after startup, at the actual send boundary.
        with contention_after_preflight(store, monkeypatch, phase) as (current, observed):
            started = time.monotonic()
            response = client.post('/api/v1/conversations/' + item['conversation_id'] + '/send',
                json={'expected_revision': 1, 'idempotency_key': 'raced-writer-send',
                      'prompt': 'Must remain unaccepted'})
            elapsed = time.monotonic() - started
            assert response.status_code == 503, response.text
            assert response.json()['code'] == 'maintenance_deferred'
            assert response.json()['maintenance']['event_id'] == current['event_id']
            assert observed == [False, False]
            assert elapsed < 1, elapsed  # Only the fixture uses an 80-ms busy timeout.
            assert client.get('/api/health').status_code == 200
            assert client.get('/api/v1/maintenance').json()['phase'] == phase
            assert client.get('/api/v1/conversations/' + item['conversation_id']).json()['pending'] is None
            assert counts(store) == before


def test_writer_after_preflight_without_hold_remains_busy(lattice_env, monkeypatch):
    store = lattice_env['store']
    bounded_connections(monkeypatch)
    with contention_after_preflight(store, monkeypatch, 'draining'):
        with pytest.raises(sqlite3.OperationalError) as caught:
            store.create_project(ProjectCreate(title='Ordinary writer contention'))
        assert caught.value.sqlite_errorcode == sqlite3.SQLITE_BUSY
    assert store.create_project(ProjectCreate(title='After release'))['title'] == 'After release'


def test_noncontention_begin_error_is_not_hidden_by_new_hold(lattice_env, monkeypatch):
    store = lattice_env['store']
    hold(store)
    command = request(store, 'freeze')
    original_gate, original_connect = maintenance.gate, store._connect
    observed, errors = [], []
    armed = False

    def raced_gate(conn, **kwargs):
        nonlocal armed
        observed.append(conn.in_transaction)
        original_gate(conn, **kwargs)
        Maintenance(store).transition(command)
        armed = True

    class BadBegin:
        def __init__(self, conn):
            self.conn = conn

        def __getattr__(self, name):
            return getattr(self.conn, name)

        def execute(self, sql, *args):
            if sql == 'BEGIN IMMEDIATE' and armed:
                try:
                    self.conn.execute('SELECT * FROM nonexistent_maintenance14_table')
                except sqlite3.OperationalError as error:
                    errors.append(error)
                    raise
            return self.conn.execute(sql, *args)

    @contextmanager
    def broken_connect(**kwargs):
        with original_connect(**kwargs) as conn:
            yield BadBegin(conn)

    monkeypatch.setattr(store, '_connect', broken_connect)
    monkeypatch.setattr(maintenance, 'gate', raced_gate)
    with pytest.raises(sqlite3.OperationalError) as caught:
        store.create_project(ProjectCreate(title='Broken acquisition'))
    assert caught.value is errors[0]
    assert caught.value.sqlite_errorcode == sqlite3.SQLITE_ERROR
    assert observed == [False], 'a non-contention error must not invoke the maintenance recheck'
    assert Maintenance(store).status()['phase'] == 'frozen'


@pytest.mark.parametrize('permission', ['recovery', 'maintenance-control'])
def test_authorized_hold_writer_contention_remains_busy(lattice_env, monkeypatch, permission):
    store = lattice_env['store']
    current = closed_hold(store, 'recovering')
    bounded_connections(monkeypatch)
    with writer(store), recovery_scope(current['event_id']):
        with pytest.raises(sqlite3.OperationalError) as caught:
            with store.transaction(_maintenance_control=permission == 'maintenance-control'):
                pytest.fail('blocked writer cannot grant admission')
        assert caught.value.sqlite_errorcode == sqlite3.SQLITE_BUSY
