"""Committed holds refuse before a real SQLite writer wait; acceptance stays atomic."""
from contextlib import contextmanager
import sqlite3
import time

import pytest
from fastapi.testclient import TestClient

from lattice import LatticeStore, maintenance
from lattice.contracts import ProjectCreate
from lattice.maintenance import Maintenance, MaintenanceDeferred, recovery_scope
from lattice.security import ensure_cli_token
from lattice.server import create_app
from test_admission_maintenance import conversation, counts, hold, request


def bounded_connections(monkeypatch):
    """A regression must fail promptly even if it attempts the forbidden writer wait."""
    original = LatticeStore._open_connection
    statements = []

    def open_connection(self, **kwargs):
        conn = original(self, **kwargs)
        conn.execute('PRAGMA busy_timeout=80')
        conn.set_trace_callback(statements.append)
        return conn

    monkeypatch.setattr(LatticeStore, '_open_connection', open_connection)
    return statements


@contextmanager
def writer(store):
    # This is independent ownership on the same real WAL database, not a mocked error.
    conn = sqlite3.connect(store.config.database, timeout=0, isolation_level=None)
    try:
        conn.execute('BEGIN IMMEDIATE')
        yield conn
    finally:
        conn.rollback()
        conn.close()


def closed_hold(store, phase):
    hold(store)
    current = Maintenance(store).transition(request(store, 'freeze'))
    if phase == 'recovering':
        current = Maintenance(store).transition(request(store, 'release'))
    return current


@pytest.mark.regression
@pytest.mark.parametrize('phase', ['frozen', 'recovering'])
def test_held_api_send_refuses_before_sqlite_writer_wait(lattice_env, monkeypatch, phase):
    store = lattice_env['store']
    item = conversation(lattice_env)
    app = create_app(lattice_env['config'])
    monkeypatch.setattr(app.state.supervisor, 'kick_conversations',
                        lambda: pytest.fail('a refused send cannot dispatch'))
    token = ensure_cli_token(lattice_env['config'].operator_token)
    current = closed_hold(store, phase)
    before = counts(store)
    statements = bounded_connections(monkeypatch)
    # Held startup and the real authenticated ASGI send, transaction, exception
    # handler and inspection endpoints run without dispatching a provider.
    with TestClient(app, base_url='http://127.0.0.1:9010',
                    headers={'authorization': 'Bearer ' + token},
                    raise_server_exceptions=False) as client:
        with writer(store):
            statements.clear()
            started = time.monotonic()
            response = client.post('/api/v1/conversations/' + item['conversation_id'] + '/send',
                json={'expected_revision': 1, 'idempotency_key': 'held-writer-send',
                      'prompt': 'Must remain unaccepted'})
            elapsed = time.monotonic() - started
            assert response.status_code == 503, response.text
            assert response.json()['code'] == 'maintenance_deferred'
            assert response.json()['maintenance']['event_id'] == current['event_id']
            assert elapsed < 1, elapsed
            assert 'BEGIN IMMEDIATE' not in statements
            assert client.get('/api/health').status_code == 200
            assert client.get('/api/v1/maintenance').json()['phase'] == phase
            read = client.get('/api/v1/conversations/' + item['conversation_id'])
            assert read.status_code == 200 and read.json()['pending'] is None
            assert counts(store) == before


@pytest.mark.regression
def test_store_mutation_refuses_before_sqlite_writer_wait(lattice_env, monkeypatch):
    store = lattice_env['store']
    current = closed_hold(store, 'frozen')
    before = counts(store)
    statements = bounded_connections(monkeypatch)
    with writer(store):
        statements.clear()
        with pytest.raises(MaintenanceDeferred) as caught:
            store.create_project(ProjectCreate(title='Must not be accepted'))
        assert caught.value.state['event_id'] == current['event_id']
        assert 'BEGIN IMMEDIATE' not in statements
    assert counts(store) == before


@pytest.mark.concurrency
def test_hold_committed_after_preflight_is_rechecked_under_writer(lattice_env, monkeypatch):
    store = lattice_env['store']
    hold(store)  # Draining still permits mutations; freeze wins at the injected boundary.
    command = request(store, 'freeze')
    original = maintenance.gate
    observed = []

    def raced_gate(conn, **kwargs):
        observed.append(conn.in_transaction)
        original(conn, **kwargs)
        if not conn.in_transaction:
            assert observed == [False], 'preflight must use a fresh autocommit observation'
            Maintenance(store).transition(command)

    monkeypatch.setattr(maintenance, 'gate', raced_gate)
    with pytest.raises(MaintenanceDeferred):
        store.create_project(ProjectCreate(title='Losing raced mutation'))
    assert observed == [False, True]
    assert [p['title'] for p in store.list_projects()] == [lattice_env['project']['title']]


@pytest.mark.parametrize('phase', ['serving', 'draining'])
def test_unrelated_writer_busy_is_not_maintenance(lattice_env, monkeypatch, phase):
    store = lattice_env['store']
    if phase == 'draining':
        hold(store)
    bounded_connections(monkeypatch)
    with writer(store):
        with pytest.raises(sqlite3.OperationalError) as caught:
            store.create_project(ProjectCreate(title='Ordinary contention'))
        assert caught.value.sqlite_errorcode == sqlite3.SQLITE_BUSY
    assert store.create_project(ProjectCreate(title='Accepted after writer release'))['title'] == 'Accepted after writer release'


def test_unrelated_sql_error_remains_sql_error_and_rolls_back(lattice_env):
    store = lattice_env['store']
    with pytest.raises(sqlite3.OperationalError, match='no such table'):
        with store.transaction() as conn:
            store._event(conn, project_id=None, event_type='test-rollback',
                         subject_type='test', subject_id='rollback', payload={})
            conn.execute('INSERT INTO nonexistent_maintenance13_table VALUES (1)')
    with store._connect() as conn:
        assert conn.execute("SELECT COUNT(*) FROM events WHERE event_type='test-rollback'").fetchone()[0] == 0


def test_recovery_scope_keeps_its_narrow_permission(lattice_env):
    store = lattice_env['store']
    current = closed_hold(store, 'recovering')
    with recovery_scope(current['event_id']):
        assert store.create_project(ProjectCreate(title='Authorized reconciliation'))['title'] == 'Authorized reconciliation'
    with recovery_scope('unrelated-event'):
        with pytest.raises(MaintenanceDeferred):
            store.create_project(ProjectCreate(title='Not authorized'))
