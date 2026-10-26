"""Consumer composition over real inherited sockets and SQLite reservations.

The parent here exercises the bound wire contract, not installer preservation
qualification (which is independently owned by the producer).
"""
from contextlib import closing, contextmanager
import hashlib
import json
import os
from pathlib import Path
import socket
import sqlite3
import threading
import time

import pytest

from lattice import LatticeStore
import lattice.store as store_module
from lattice.maintenance import Maintenance, MaintenanceDeferred, state
from lattice.migration_permit import MigrationPermit
from test_maintenance_lifecycle import legacy_store, freeze, history


@contextmanager
def handover(store, tmp_path, *, fault=None, source_schema=16, expected_source=None):
    parent, child = socket.socketpair()
    snapshot = tmp_path / 'authorized-snapshot'
    snapshot.mkdir()
    manifest = snapshot / 'snapshot.json'
    manifest.write_bytes(b'{"fixture":"parent-qualified snapshot"}')
    permit = MigrationPermit(child.fileno(), deadline=time.monotonic() + 5)
    child.close()
    expected_state = Maintenance(store).status()['event_id']
    observations, errors = [], []
    if fault == 'lost-parent':
        parent.close()
    else:
        def respond():
            try:
                parent.settimeout(5)
                with parent.makefile('rb') as stream:
                    raw = stream.readline()
                    if not raw:
                        observations.append('no authorization request')
                        return
                    request = json.loads(raw)
                with closing(sqlite3.connect(store.config.database, timeout=0)) as conn:
                    conn.row_factory = sqlite3.Row
                    assert state(conn)['event_id'] == expected_state
                    assert conn.execute('SELECT max(version) FROM schema_migrations').fetchone()[0] == source_schema
                    with pytest.raises(sqlite3.OperationalError, match='locked'):
                        conn.execute('BEGIN IMMEDIATE')
                assert request['root'] == str(store.config.data_root.resolve())
                assert request == dict(contract='LatticeMigrationReuse/1.0',
                    root=str(store.config.data_root.resolve()), current_schema=source_schema,
                    target_schema=17, module=str(Path(store_module.__file__).resolve()),
                    pid=os.getpid())
                observations.append('writer excluded during authorization')
                response = dict(approved=True, request=request, snapshot=str(snapshot),
                    manifest_sha256=hashlib.sha256(manifest.read_bytes()).hexdigest())
                if fault in ('root', 'schema'):
                    response['request'] = {**request, ('root' if fault == 'root' else 'current_schema'): 'wrong'}
                if fault == 'refused' or (expected_source is not None and request['current_schema'] != expected_source):
                    response['approved'] = False
                if fault == 'manifest':
                    response['manifest_sha256'] = '0' * 64
                parent.sendall(json.dumps(response).encode() + b'\n')
            except BaseException as error:
                errors.append(error)
            finally:
                parent.close()
        thread = threading.Thread(target=respond)
        thread.start()
    try:
        yield permit, observations
    finally:
        permit.socket.close()
        if fault != 'lost-parent':
            thread.join(6)
            assert not thread.is_alive()
            if errors:
                raise errors[0]


def test_held_schema16_migration_retains_authorization_writer(tmp_path, monkeypatch):
    store = legacy_store(tmp_path, monkeypatch)
    freeze(store, 'frozen')
    before = history(store)
    seen = []
    original = LatticeStore._migrate_external_withdrawal
    def migrate(self, conn):
        assert conn.in_transaction
        with closing(sqlite3.connect(self.config.database, timeout=0)) as foreign:
            with pytest.raises(sqlite3.OperationalError, match='locked'):
                foreign.execute('BEGIN IMMEDIATE')
        seen.append('writer excluded through migration savepoint')
        return original(self, conn)
    monkeypatch.setattr(LatticeStore, '_migrate_external_withdrawal', migrate)
    monkeypatch.setattr('lattice.snapshot.create_snapshot', lambda *a, **k: pytest.fail('redundant capture'))
    with handover(store, tmp_path) as (permit, observations):
        opened = LatticeStore(store.config, migration_permit=permit)
        assert permit.used
    assert observations == ['writer excluded during authorization']
    assert seen == ['writer excluded through migration savepoint']
    assert opened.open_validation['current_rows_verified'] is True
    after = history(opened)
    for name in ('events', 'ledger_changes', 'append_integrity'):
        assert after[name][:len(before[name])] == before[name]
    with opened._connect() as conn:
        assert conn.execute('SELECT max(version) FROM schema_migrations').fetchone()[0] == 17
        assert "'withdrawn'" in conn.execute("SELECT sql FROM sqlite_schema WHERE name='external_operations'").fetchone()[0]
    assert Maintenance(opened).status()['phase'] == 'frozen'
    assert LatticeStore(store.config).open_validation['current_rows_verified'] is True


@pytest.mark.parametrize('fault', ['root', 'schema', 'refused', 'lost-parent', 'manifest'])
def test_bad_permit_refuses_before_schema_or_history_change(tmp_path, monkeypatch, fault):
    store = legacy_store(tmp_path, monkeypatch)
    freeze(store, 'frozen')
    before = history(store)
    with handover(store, tmp_path, fault=fault) as (permit, _):
        with pytest.raises((OSError, ValueError)):
            LatticeStore(store.config, migration_permit=permit)
    assert history(store) == before


@pytest.mark.parametrize('fault', ['expired', 'replayed', 'object', 'json', 'duck'])
def test_inert_or_expired_permission_never_authorizes(tmp_path, monkeypatch, fault):
    store = legacy_store(tmp_path, monkeypatch)
    freeze(store, 'frozen')
    before = history(store)
    parent, child = socket.socketpair()
    permit = MigrationPermit(child.fileno(), deadline=time.monotonic() - 1)
    child.close()
    if fault == 'replayed':
        permit.used = True
    class DuckPermission:
        def consume(self, *args, **kwargs):
            return tmp_path
    supplied = DuckPermission() if fault == 'duck' else object() if fault == 'object' else {'approved': True} if fault == 'json' else permit
    try:
        with pytest.raises((OSError, TypeError)):
            LatticeStore(store.config, migration_permit=supplied)
    finally:
        parent.close()
        permit.socket.close()
    assert history(store) == before


@pytest.mark.parametrize('expected_source', [16, 17])
def test_same_schema_held_publication_requires_parent_source_binding(lattice_env, tmp_path, monkeypatch, expected_source):
    store = lattice_env['store']
    freeze(store, 'frozen')
    before = history(store)
    checked, validators = [], {}
    for method in ('_verify_integrity_chain', '_verify_current_views_against_change_ledger'):
        original = getattr(LatticeStore, method)
        validators[method] = original
        def verify(self, conn, original=original, method=method):
            assert conn.in_transaction
            with closing(sqlite3.connect(self.config.database, timeout=0)) as foreign:
                with pytest.raises(sqlite3.OperationalError, match='locked'):
                    foreign.execute('BEGIN IMMEDIATE')
            checked.append(method)
            return original(conn)
        monkeypatch.setattr(LatticeStore, method, verify)
    monkeypatch.setattr('lattice.snapshot.create_snapshot', lambda *a, **k: pytest.fail('redundant capture'))
    with handover(store, tmp_path, source_schema=17, expected_source=expected_source) as (permit, observations):
        if expected_source == 16:
            with pytest.raises(OSError, match='permit was refused'):
                LatticeStore(store.config, migration_permit=permit)
        else:
            opened = LatticeStore(store.config, migration_permit=permit)
            assert opened.open_validation['current_rows_verified'] is True
        assert permit.used, 'schema equality must reach the parent source-binding check'
    assert observations == ['writer excluded during authorization']
    if expected_source == 16:
        assert checked == []
        assert history(store) == before
    else:
        assert checked == ['_verify_integrity_chain', '_verify_current_views_against_change_ledger']
        after = history(store)
        for name in ('events', 'ledger_changes', 'append_integrity'):
            assert after[name][:len(before[name])] == before[name]
        assert after['schema'] == before['schema']
        assert after['schema_migrations'] == before['schema_migrations']
        assert Maintenance(opened).status()['phase'] == 'frozen'
        for method, original in validators.items():
            monkeypatch.setattr(LatticeStore, method, classmethod(original.__func__))
        # A publication may add profile/provenance rows; ordinary reopening may not.
        reopened = LatticeStore(store.config)
        assert reopened.open_validation['current_rows_verified'] is True
        assert history(store) == after


def test_foreign_hold_refuses_before_consuming_permit(tmp_path, monkeypatch):
    import shutil
    from lattice import LatticeConfig
    store = legacy_store(tmp_path, monkeypatch)
    freeze(store, 'frozen')
    foreign = tmp_path / 'foreign'
    shutil.copytree(store.config.data_root, foreign)
    config = LatticeConfig(data_root=foreign, axisvi_root=None)
    parent, child = socket.socketpair()
    permit = MigrationPermit(child.fileno())
    child.close()
    before = (foreign / 'lattice.sqlite3').read_bytes()
    try:
        with pytest.raises(MaintenanceDeferred, match='identity mismatch'):
            LatticeStore(config, migration_permit=permit)
        assert not permit.used
    finally:
        parent.close()
        permit.socket.close()
    assert (foreign / 'lattice.sqlite3').read_bytes() == before
