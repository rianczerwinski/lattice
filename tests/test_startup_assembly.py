"""Real service construction validates once before any runtime consumer exists."""
import sqlite3

import pytest
from fastapi.testclient import TestClient

from lattice import LatticeStore
import lattice.server as server
from lattice.security import ServiceInstanceLock
from test_kernel import suspended_integrity_fixture_trigger
from test_startup_source_repairs import retained_history


def plant_fault(env, fault):
    with sqlite3.connect(env['config'].database) as conn:
        if fault == 'chain':
            with suspended_integrity_fixture_trigger(conn, 'append_integrity_no_delete'):
                assert conn.execute('DELETE FROM append_integrity WHERE seq=(SELECT MAX(seq) FROM append_integrity)').rowcount == 1
        else:
            with suspended_integrity_fixture_trigger(conn, 'ledger_projects_update'):
                assert conn.execute("UPDATE projects SET title='unrecorded service fault' WHERE project_id=?", (env['project']['project_id'],)).rowcount == 1


def observe_consumers(monkeypatch, validated):
    consumers = []
    for name in ('Lattice', 'ExecutionSupervisor', 'DurableRunSupervisor', 'OctopusImporter'):
        cls = getattr(server, name)
        original = cls.__init__
        def observed(self, store, *args, _original=original, _name=name, **kwargs):
            assert validated == [store], 'runtime consumer constructed before full validation'
            consumers.append((_name, self, store))
            _original(self, store, *args, **kwargs)
        monkeypatch.setattr(cls, '__init__', observed)
    return consumers


@pytest.mark.contract
def test_create_app_validates_one_store_and_injects_same_owner(lattice_env, monkeypatch):
    validated, chains, views, constructions = [], [], [], []
    original_init = LatticeStore.__init__
    original_validate = LatticeStore._validate_integrity
    original_chain = LatticeStore._verify_integrity_chain
    original_view = LatticeStore._verify_current_views_against_change_ledger
    def initialize(self, config):
        constructions.append(self)
        original_init(self, config)
    def chain(self, conn):
        chains.append(self)
        return original_chain(conn)
    def view(self, conn):
        views.append(self)
        return original_view(conn)
    def validate(self, conn):
        original_validate(self, conn)
        assert chains == [self] and views == [self]
        validated.append(self)
    monkeypatch.setattr(LatticeStore, '__init__', initialize)
    monkeypatch.setattr(LatticeStore, '_verify_integrity_chain', chain)
    monkeypatch.setattr(LatticeStore, '_verify_current_views_against_change_ledger', view)
    monkeypatch.setattr(LatticeStore, '_validate_integrity', validate)
    consumers = observe_consumers(monkeypatch, validated)
    before = retained_history(lattice_env['store'])
    app = server.create_app(lattice_env['config'])
    assert constructions == validated == [app.state.store]
    assert {name for name, _, _ in consumers} == {'Lattice', 'ExecutionSupervisor', 'DurableRunSupervisor', 'OctopusImporter'}
    for _, component, store in consumers:
        assert component.store is store is app.state.store
        assert component.store._write_lock is app.state.store._write_lock
        assert component.store.publication_owners is app.state.store.publication_owners
    assert retained_history(app.state.store) == before, 'assembly appended history'
    with TestClient(app, base_url='http://127.0.0.1:9010'):
        pass
    assert constructions == validated == [app.state.store], 'lifespan constructed an additional Store'
    assert chains == views == [app.state.store], 'lifespan repeated full validation'
    # Sharing inside this app does not waive the next independent boundary.
    plant_fault(lattice_env, 'view')
    with pytest.raises(OSError, match='current view diverges'):
        LatticeStore(lattice_env['config'])


@pytest.mark.contract
@pytest.mark.parametrize('fault,message', [('chain', 'append history failed source coverage'), ('view', 'current view diverges')])
def test_create_app_rejects_restored_schema_fault_before_runtime(lattice_env, monkeypatch, fault, message):
    plant_fault(lattice_env, fault)
    before = retained_history(lattice_env['store'])
    consumers = []
    runtime = []
    for name in ('Lattice', 'ExecutionSupervisor', 'DurableRunSupervisor', 'OctopusImporter'):
        cls = getattr(server, name)
        original = cls.__init__
        def observed(self, *args, _original=original, _name=name, **kwargs):
            consumers.append(_name)
            return _original(self, *args, **kwargs)
        monkeypatch.setattr(cls, '__init__', observed)
    for name in ('reconcile_conversation_imports', 'reconcile_workflow_instances', 'reconcile_workflow_role_policies', 'reconcile_orphans'):
        def forbidden(*args, _name=name, **kwargs):
            runtime.append(_name)
            pytest.fail('reconciliation reached before fault rejection')
        monkeypatch.setattr(LatticeStore, name, forbidden)
    for cls, name in ((server.ExecutionSupervisor, 'start'), (server.DurableRunSupervisor, 'start'), (server.ExecutionSupervisor, 'dispatch_pending')):
        async def forbidden_async(*args, _name=name, **kwargs):
            runtime.append(_name)
            pytest.fail('dispatch/start reached before fault rejection')
        monkeypatch.setattr(cls, name, forbidden_async)
    locks = []
    original = server._initialize_runtime
    def bootstrap(config):
        result = original(config)
        locks.append(result[-1])
        return result
    monkeypatch.setattr(server, '_initialize_runtime', bootstrap)
    try:
        with pytest.raises(OSError, match=message):
            server.create_app(lattice_env['config'])
    finally:
        for lock in locks:
            lock.release()
    assert consumers == runtime == [], 'fault escaped the independent construction boundary'
    assert retained_history(lattice_env['store']) == before
    lock = ServiceInstanceLock(lattice_env['config'].data_root / 'service.lock')
    lock.acquire()
    lock.release()
