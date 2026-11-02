"""Exact schema-16 fixtures and real inherited one-use IPC; no service calls."""
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import signal
import shutil
import socket
import sqlite3
import subprocess
import sys
import threading
from types import SimpleNamespace

import pytest

from lattice import Lattice, LatticeConfig, LatticeStore
from lattice.contracts import AttemptState, ProviderRoute
from lattice.migration_permit import MigrationPermit
import lattice.store as store_module
import lattice.restricted_upgrade as restricted
from test_external_withdrawal import submission, reserve


@pytest.mark.parametrize('nonempty', [False, True])
def test_temp_catalog_projected_precondition_under_unchanged_guard(nonempty):
    with closing(sqlite3.connect(':memory:', cached_statements=0)) as db:
        if nonempty:
            db.execute('CREATE TEMP VIEW occupied AS SELECT 1')
        guard = restricted._Writes()
        db.set_authorizer(guard)
        result = db.execute('SELECT name FROM temp.sqlite_schema LIMIT 1').fetchone()
        assert result == (('occupied',) if nonempty else None)
        for phase in ('read', 'ddl', 'copy', 'version', 'receipt'):
            guard.phase = phase
            for sql in ('CREATE TEMP TABLE forbidden(x)', "ATTACH ':memory:' AS forbidden",
                        'PRAGMA writable_schema=ON', 'CREATE TABLE unrelated(x)'):
                with pytest.raises(sqlite3.DatabaseError, match='authorized'):
                    db.execute(sql)
        assert db.execute('SELECT name FROM temp.sqlite_schema LIMIT 1').fetchone() == result


@pytest.fixture
def predecessor(tmp_path, monkeypatch):
    config = LatticeConfig(data_root=tmp_path/'predecessor', axisvi_root=None)
    with monkeypatch.context() as old:
        old.setattr(store_module, 'SCHEMA_VERSION', 16)
        old.setattr(store_module, 'DDL', store_module.DDL.replace("'terminal','withdrawn'", "'terminal'"))
        old.setattr(LatticeStore, '_migrate_external_withdrawal', lambda self, db: None)
        store = LatticeStore(config)
        env = dict(store=store, lattice=Lattice(store), route=ProviderRoute(
            provider='openai', harness='codex', model='gpt-5.6-sol'))
        store.rehearsed_operations = rows(store)['external_operations']
        # A historical rehearsal could have preceded both admissions. The actual
        # transaction must compare today's rows, not rows in that old input.
        reserve(env, submission(env, 'pending-after-rehearsal'))
        operation = env['lattice'].seal_execution_submission(submission(env, 'completed-after-rehearsal'))
        attempt = store.create_attempt(operation['invocation_id'], 'fixture', 'test', 9999999999)
        store.finish_attempt(attempt['attempt_id'], state=AttemptState.failed, failure_kind='timeout', error_text='fixture')
    return store


def rows(store):
    with store._connect() as db:
        tables = [r[0] for r in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")]
        return {table: [tuple(row) for row in db.execute(
            'SELECT * FROM "'+table+'" ORDER BY '+','.join(
                str(i+1) for i in range(len(db.execute('PRAGMA table_info("'+table+'")').fetchall()))))]
                for table in tables}


def schema(store):
    with store._connect() as db:
        return list(map(tuple, db.execute('SELECT * FROM sqlite_schema ORDER BY name')))


def open_restricted(store, tmp_path):
    parent, child = socket.socketpair()
    snapshot = tmp_path/'permit-snapshot'
    snapshot.mkdir(exist_ok=True)
    (snapshot/'snapshot.json').write_bytes(b'{}')
    errors = []
    def approve():
        try:
            with parent:
                raw = bytearray()
                while not raw.endswith(b'\n'):
                    chunk = parent.recv(4096)
                    if not chunk:
                        return  # A pre-handshake refusal grants no authority.
                    raw.extend(chunk)
                request = json.loads(raw)
                assert request['current_schema'] == 16 and request['target_schema'] == 17
                parent.sendall(json.dumps(dict(approved=True, request=request, snapshot=str(snapshot),
                    manifest_sha256=hashlib.sha256(b'{}').hexdigest())).encode()+b'\n')
        except BaseException as error:
            errors.append(error)
    worker = threading.Thread(target=approve, daemon=True)
    worker.start()
    permit = MigrationPermit(child.fileno())
    child.close()
    try:
        return LatticeStore(store.config, migration_permit=permit, restricted_migration=True)
    finally:
        permit.socket.close()
        worker.join(timeout=2)
        assert not worker.is_alive()
        assert not errors


def test_actual_entry_preserves_new_work_and_ordinary_startup(predecessor, tmp_path):
    before = rows(predecessor)
    assert predecessor.rehearsed_operations == []
    assert len(before['external_operations']) == 2
    migrated = open_restricted(predecessor, tmp_path)
    after = rows(migrated)
    assert migrated.open_validation['mode'] == 'restricted-16-to-17'
    for table in before.keys() - {'schema_migrations', 'events', 'append_integrity', 'sqlite_sequence'}:
        assert after[table] == before[table]
    for table in ('schema_migrations', 'events', 'append_integrity'):
        assert after[table][:-1] == before[table]
    assert after['schema_migrations'][-1][0] == 17
    # The only auto-increment advance belongs to the one new open event.
    sequence_before, sequence_after = dict(before['sqlite_sequence']), dict(after['sqlite_sequence'])
    assert sequence_after == dict(sequence_before, events=sequence_before['events']+1,
                                  append_integrity=sequence_before['append_integrity']+1)
    restarted = LatticeStore(predecessor.config)
    assert restarted.open_validation['mode'] == 'history-validated'
    assert rows(restarted) == after
    with restarted._connect() as db:
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("UPDATE external_operations SET state='invalid'")


@pytest.mark.parametrize('fault', ['omit', 'alter', 'unrelated', 'missing-table', 'wrong-schema'])
def test_wrong_transition_refuses_and_rolls_back(predecessor, tmp_path, monkeypatch, fault):
    before = rows(predecessor)
    original_schema = schema(predecessor)
    copy = restricted._copy_operations
    def corrupt(db):
        if fault != 'missing-table':
            copy(db)
        if fault == 'omit':
            # DELETE is itself disallowed, so omission uses a wrong INSERT.
            return
        if fault == 'alter':
            db.execute("UPDATE external_operations_v17 SET actor='changed'")
        if fault == 'unrelated':
            db.execute("INSERT INTO projects(project_id,title,purpose,created_at) VALUES('wrong','wrong','wrong','wrong')")
        if fault == 'wrong-schema':
            db.execute('DROP TRIGGER events_no_update')
    if fault == 'omit':
        monkeypatch.setattr(restricted, '_copy_operations', lambda db: db.execute(
            "INSERT INTO external_operations_v17 SELECT * FROM external_operations WHERE operation_key='absent'"))
    else:
        monkeypatch.setattr(restricted, '_copy_operations', corrupt)
    with pytest.raises((OSError, sqlite3.DatabaseError)):
        open_restricted(predecessor, tmp_path)
    assert rows(predecessor) == before
    assert schema(predecessor) == original_schema


@pytest.mark.parametrize('kind', ['history', 'view', 'migration', 'index'])
def test_current_state_corruption_or_unsupported_predecessor_refuses(predecessor, tmp_path, kind):
    catalog = schema(predecessor)
    with predecessor._connect() as db:
        if kind == 'history':
            definition = db.execute("SELECT sql FROM sqlite_schema WHERE name='events_no_update'").fetchone()[0]
            db.execute('DROP TRIGGER events_no_update')
            db.execute("UPDATE events SET occurred_at='corrupt' WHERE seq=1")
            db.execute(definition)
        elif kind == 'view':
            db.create_function('lattice_replaying', 0, lambda: 1)
            db.execute("UPDATE external_operations SET actor='corrupt'")
        elif kind == 'migration':
            db.execute('DROP TRIGGER schema_migrations_no_delete')
        else:
            db.execute('CREATE INDEX unexpected_index ON external_operations(actor)')
    before = rows(predecessor)
    if kind in ('history', 'view'):
        assert schema(predecessor) == catalog
    with pytest.raises(OSError, match='integrity|diverge|unsupported'):
        open_restricted(predecessor, tmp_path)
    assert rows(predecessor) == before


def test_no_permit_grants_no_restricted_authority(predecessor):
    with pytest.raises(TypeError, match='inherited MigrationPermit'):
        LatticeStore(predecessor.config, restricted_migration=True)


def intercept_connections(monkeypatch, transform):
    """Plant SQL faults without replacing the authorizer or constructor path."""
    connect = sqlite3.connect
    class Connection(sqlite3.Connection):
        def execute(self, sql, parameters=()):
            return super().execute(transform(sql), parameters)
    monkeypatch.setattr(sqlite3, 'connect', lambda *a, **kw: connect(*a, **(
        kw if str(a[0]) == ':memory:' else dict(kw, factory=Connection))))


@pytest.mark.parametrize('fault,message', [
    ('omit', 'original operation columns or keys'),
    ('alter', 'original operation columns or keys'),
    ('constraint', 'resulting schema/constraints/indexes/triggers'),
    ('trigger', 'resulting schema/constraints/indexes/triggers'),
    ('version', 'result version differs'),
])
def test_planted_semantic_fault_reaches_independent_refusal(predecessor, tmp_path, monkeypatch, fault, message):
    before, catalog = rows(predecessor), schema(predecessor)
    reached = []
    def transform(sql):
        if fault in ('omit', 'alter') and sql == 'INSERT INTO external_operations_v17 SELECT * FROM external_operations':
            reached.append(fault)
            if fault == 'omit':
                return sql + " WHERE operation_key='absent'"
            with predecessor._connect() as db:
                names = [r[1] for r in db.execute('PRAGMA table_info(external_operations)')]
            values = ["'changed'" if n == 'actor' else '"'+n+'"' for n in names]
            return 'INSERT INTO external_operations_v17 SELECT '+','.join(values)+' FROM external_operations'
        if fault == 'constraint' and sql.startswith('CREATE TABLE external_operations_v17('):
            reached.append(fault)
            return sql.replace("'terminal','withdrawn'", "'terminal','withdrawn','invalid'")
        if fault == 'trigger' and sql.startswith('CREATE TRIGGER "ledger_external_operations_insert"'):
            reached.append(fault)
            return sql.replace('WHEN lattice_replaying()=0', 'WHEN 0')
        if fault == 'version' and sql.startswith('INSERT INTO schema_migrations(version,applied_at) VALUES(17,'):
            reached.append(fault)
            return 'SELECT ?'  # Consume parameter but omit the required migration.
        return sql
    with monkeypatch.context() as patch:
        intercept_connections(patch, transform)
        with pytest.raises(OSError, match=message):
            open_restricted(predecessor, tmp_path)
    assert reached == [fault]
    assert rows(predecessor) == before
    assert schema(predecessor) == catalog


@pytest.mark.parametrize('fault', ['update', 'insert', 'delete'])
def test_unrelated_mutation_denied_at_actual_copy_phase(predecessor, tmp_path, monkeypatch, fault):
    before, catalog = rows(predecessor), schema(predecessor)
    reached = []
    def unrelated(db):
        reached.append(fault)
        db.execute({'update': "UPDATE projects SET title='changed'",
                    'insert': "INSERT INTO projects(project_id,title,purpose,created_at) VALUES('x','x','x','x')",
                    'delete': 'DELETE FROM projects'}[fault])
    monkeypatch.setattr(restricted, '_copy_operations', unrelated)
    with pytest.raises(sqlite3.DatabaseError, match='authorized'):
        open_restricted(predecessor, tmp_path)
    assert reached == [fault]
    assert rows(predecessor) == before
    assert schema(predecessor) == catalog


def test_nonempty_temp_schema_refuses_before_ddl(predecessor, tmp_path, monkeypatch):
    before, catalog = rows(predecessor), schema(predecessor)
    migrate = restricted.migrate
    def nonempty(store, db):
        db.execute('CREATE TEMP VIEW occupied AS SELECT 1')
        return migrate(store, db)
    monkeypatch.setattr(restricted, 'migrate', nonempty)
    with pytest.raises(OSError, match='empty temporary schema'):
        open_restricted(predecessor, tmp_path)
    assert rows(predecessor) == before
    assert schema(predecessor) == catalog


def test_missing_migration_row_with_original_schema_refuses(predecessor, tmp_path):
    catalog = schema(predecessor)
    with predecessor._connect() as db:
        sql = db.execute("SELECT sql FROM sqlite_schema WHERE name='schema_migrations_no_delete'").fetchone()[0]
        db.execute('DROP TRIGGER schema_migrations_no_delete')
        db.execute('DELETE FROM schema_migrations WHERE version=15')
        db.execute(sql)
    assert schema(predecessor) == catalog
    before = rows(predecessor)
    with pytest.raises(OSError, match='unsupported source schema'):
        open_restricted(predecessor, tmp_path)
    assert rows(predecessor) == before
    assert schema(predecessor) == catalog


def test_work_admitted_after_completed_predecessor_transition_is_preserved(predecessor, tmp_path):
    historical = tmp_path/'historical-rehearsal'
    historical.mkdir()
    with predecessor._connect() as source, closing(sqlite3.connect(historical/'lattice.sqlite3')) as target:
        source.backup(target)
    shutil.copytree(predecessor.config.blobs, historical/'blobs')
    rehearsal = open_restricted(SimpleNamespace(config=LatticeConfig(data_root=historical, axisvi_root=None)), tmp_path)
    assert rehearsal.open_validation['mode'] == 'restricted-16-to-17'
    rehearsed = rows(rehearsal)
    env = dict(store=predecessor, lattice=Lattice(predecessor), route=ProviderRoute(
        provider='openai', harness='codex', model='gpt-5.6-sol'))
    reserve(env, submission(env, 'late-pending'))
    operation = env['lattice'].seal_execution_submission(submission(env, 'late-completed'))
    attempt = predecessor.create_attempt(operation['invocation_id'], 'late-fixture', 'test', 9999999999)
    predecessor.finish_attempt(attempt['attempt_id'], state=AttemptState.failed, failure_kind='timeout', error_text='fixture')
    before = rows(predecessor)
    assert len(before['external_operations']) == len(rehearsed['external_operations'])+2
    assert len(before['attempts']) == len(rehearsed['attempts'])+1
    migrated = open_restricted(predecessor, tmp_path)
    after = rows(migrated)
    for table in before.keys() - {'events', 'schema_migrations', 'append_integrity', 'sqlite_sequence'}:
        assert after[table] == before[table]
    assert len(after['events']) == len(before['events'])+1
    assert rows(rehearsal) == rehearsed


# Execute real constructor/permit code in an independently killable interpreter.
# The second inherited socket is only a test checkpoint; it grants no authority.
_DEATH_CHILD = r'''
import json, os, socket, sqlite3, sys
from pathlib import Path
from lattice import LatticeConfig, LatticeStore
from lattice.migration_permit import MigrationPermit
import lattice.restricted_upgrade as restricted
stage, root, permit_fd, checkpoint_fd = sys.argv[1:]
checkpoint = socket.socket(fileno=int(checkpoint_fd))
def pause(label):
    if stage == label:
        checkpoint.sendall((json.dumps({'stage': label, 'pid': os.getpid()})+'\n').encode())
        assert checkpoint.recv(1) == b'c'
connect = sqlite3.connect
class Connection(sqlite3.Connection):
    def execute(self, sql, parameters=()):
        if sql.startswith('DROP TRIGGER "ledger_external_operations_'):
            pause('before-ddl')
        result = super().execute(sql, parameters)
        if sql.startswith('CREATE TABLE external_operations_v17('):
            pause('after-ddl')
        return result
    def commit(self):
        pause('before-commit')
        result = super().commit()
        pause('after-commit')
        return result
sqlite3.connect = lambda *a, **kw: connect(*a, **dict(kw, factory=Connection))
permit = MigrationPermit(int(permit_fd))
LatticeStore(LatticeConfig(data_root=Path(root), axisvi_root=None), migration_permit=permit, restricted_migration=True)
raise AssertionError('test checkpoint not reached')
'''


def receive_json(channel):
    channel.settimeout(15)
    raw = bytearray()
    while not raw.endswith(b'\n') and len(raw) < 65536:
        chunk = channel.recv(4096)
        if not chunk:
            raise AssertionError('child closed checkpoint before requested boundary')
        raw.extend(chunk)
    return json.loads(raw)


@pytest.mark.parametrize('stage', ['before-handover', 'after-handover', 'before-ddl', 'after-ddl', 'before-commit', 'after-commit'])
def test_real_process_death_is_old_or_complete_and_restart_is_safe(predecessor, tmp_path, stage):
    before, catalog = rows(predecessor), schema(predecessor)
    parent, child = socket.socketpair()
    controller, checkpoint = socket.socketpair()
    snapshot = tmp_path/'death-permit-snapshot'
    snapshot.mkdir()
    (snapshot/'snapshot.json').write_bytes(b'{}')
    # after-handover pauses at the first guarded mutation as well; approval has
    # already been consumed and the enclosing SQLite transaction is still open.
    target = 'before-ddl' if stage == 'after-handover' else stage
    with (tmp_path/'child.log').open('wb') as log:
        process = subprocess.Popen([sys.executable, '-B', '-c', _DEATH_CHILD, target,
            str(predecessor.config.data_root), str(child.fileno()), str(checkpoint.fileno())],
            pass_fds=(child.fileno(), checkpoint.fileno()), stdout=log, stderr=log,
            cwd=Path(__file__).resolve().parents[1])
        child.close()
        checkpoint.close()
        try:
            request = receive_json(parent)
            assert request == dict(contract='LatticeMigrationReuse/1.0',
                root=str(predecessor.config.data_root.resolve()), current_schema=16,
                target_schema=17, module=str(Path(store_module.__file__).resolve()), pid=process.pid)
            if stage != 'before-handover':
                parent.sendall(json.dumps(dict(approved=True, request=request, snapshot=str(snapshot),
                    manifest_sha256=hashlib.sha256(b'{}').hexdigest())).encode()+b'\n')
                assert receive_json(controller) == dict(stage=target, pid=process.pid)
            process.kill()
            assert process.wait(timeout=15) == -signal.SIGKILL
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=15)
            parent.close()
            controller.close()
    after = rows(predecessor)
    if stage != 'after-commit':
        assert after == before
        assert schema(predecessor) == catalog
        migrated = open_restricted(predecessor, tmp_path)
        assert migrated.open_validation['mode'] == 'restricted-16-to-17'
    else:
        assert [r[0] for r in after['schema_migrations']] == list(range(1,18))
        assert after['external_operations'] == before['external_operations']
        for table in before.keys() - {'events', 'schema_migrations', 'append_integrity', 'sqlite_sequence'}:
            assert after[table] == before[table]
    completed = rows(predecessor)
    assert len(completed['events']) == len(before['events'])+1
    assert len(completed['append_integrity']) == len(before['append_integrity'])+1
    restarted = LatticeStore(predecessor.config)
    assert restarted.open_validation['mode'] == 'history-validated'
    assert rows(restarted) == completed
