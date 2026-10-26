"""Independent constructor validation observes one generation without blocking writers."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import sqlite3

import pytest

from lattice import LatticeStore
from lattice import historical_restore
from lattice.run_journal import journal_capture_guard
from test_startup_source_repairs import retained_history


@pytest.mark.concurrency
def test_current_open_pins_all_admission_reads_and_allows_commits(lattice_env, monkeypatch):
    store = lattice_env['store']
    before = retained_history(store)
    project_id = lattice_env['project']['project_id']
    original_connect = sqlite3.connect
    original_validate = LatticeStore._validate_integrity
    active, statements, commits = [], [], []

    def write():
        with store.transaction() as connection:
            connection.execute('UPDATE projects SET title=? WHERE project_id=?', ('committed during validation', project_id))
        commits.append(True)

    class ObservedConnection(sqlite3.Connection):
        def execute(self, sql, parameters=()):
            statements.append((self, sql, self.in_transaction))
            # This point follows the ledger-derived expected row and precedes
            # its current-view lookup. Removing BEGIN creates a false mismatch.
            if active and self is active[0] and sql.startswith('SELECT * FROM "projects" WHERE') and not commits:
                with ThreadPoolExecutor(max_workers=1) as pool:
                    pool.submit(write).result(timeout=3)
            return super().execute(sql, parameters)

    def connect(*args, **kwargs):
        if 'mode=ro' in str(args[0]):
            kwargs['factory'] = ObservedConnection
        return original_connect(*args, **kwargs)

    def validate(self, connection):
        active.append(connection)
        return original_validate(self, connection)

    monkeypatch.setattr(sqlite3, 'connect', connect)
    monkeypatch.setattr(LatticeStore, '_validate_integrity', validate)
    # Ordinary opening must not acquire the journal startup exclusion.
    # Lifespan/recovery capture guards keep separate obligations.
    with journal_capture_guard(store.config.data_root):
        reopened = LatticeStore(store.config)
    assert commits == [True], 'the concurrent-write boundary was not reached'
    assert reopened.open_validation['current_rows_verified'] is True
    assert reopened.open_validation['snapshot_boundary'] == 'single explicit read transaction'
    reads = [(sql, pinned) for conn, sql, pinned in statements if conn is active[0] and sql.lstrip().upper().startswith(('SELECT', 'PRAGMA'))]
    assert reads and all(pinned for _, pinned in reads), reads
    assert any('schema_migrations' in sql for sql, _ in reads)
    assert any('store.open-contract' in sql for sql, _ in reads)
    assert any('provider_profiles' in sql for sql, _ in reads)
    assert reopened.get_project(project_id)['title'] == 'committed during validation'
    after = retained_history(store)
    assert after['events'] == before['events'], 'ordinary opening appended provenance'
    assert after['schema_migrations'] == before['schema_migrations']
    assert after['ledger_changes'][:-1] == before['ledger_changes']
    assert len(after['ledger_changes']) == len(before['ledger_changes']) + 1
    assert after['append_integrity'][:-1] == before['append_integrity']
    assert len(after['append_integrity']) == len(before['append_integrity']) + 1


@pytest.mark.concurrency
def test_current_open_does_not_reserve_the_sqlite_writer(lattice_env):
    store = lattice_env['store']
    before = retained_history(store)
    with closing(sqlite3.connect(store.config.database)) as writer:
        writer.execute('BEGIN IMMEDIATE')
        with ThreadPoolExecutor(max_workers=1) as pool:
            reopened = pool.submit(LatticeStore, store.config).result(timeout=3)
        assert reopened.open_validation['current_rows_verified'] is True
        writer.rollback()
    assert retained_history(store) == before


@pytest.mark.parametrize('outcome', ['success', 'failure', 'cancellation'])
def test_constructor_read_snapshots_close_on_every_exit(lattice_env, monkeypatch, outcome):
    store = lattice_env['store']
    original_connect = sqlite3.connect
    original_validate = LatticeStore._validate_integrity
    opened, transactions_at_close = [], []

    class ObservedConnection(sqlite3.Connection):
        def close(self):
            transactions_at_close.append(self.in_transaction)
            super().close()

    def connect(*args, **kwargs):
        if 'mode=ro' in str(args[0]):
            kwargs['factory'] = ObservedConnection
        connection = original_connect(*args, **kwargs)
        opened.append(connection)
        return connection

    class Cancelled(BaseException):
        pass

    def validate(self, connection):
        assert connection.in_transaction
        if outcome == 'failure':
            raise OSError('planted validation failure')
        if outcome == 'cancellation':
            raise Cancelled('planted cancellation')
        return original_validate(self, connection)

    monkeypatch.setattr(sqlite3, 'connect', connect)
    monkeypatch.setattr(LatticeStore, '_validate_integrity', validate)
    if outcome == 'success':
        LatticeStore(store.config)
    else:
        with pytest.raises(OSError if outcome == 'failure' else Cancelled):
            LatticeStore(store.config)
    assert opened
    for connection in opened:
        with pytest.raises(sqlite3.ProgrammingError, match='closed'):
            connection.execute('SELECT 1')
    assert transactions_at_close and not any(transactions_at_close)


@pytest.mark.parametrize('fail', [False, True])
def test_historical_authority_reads_own_pinned_transaction(lattice_env, monkeypatch, fail):
    store = lattice_env['store']
    original = historical_restore.iter_receipt_references
    observed = []

    def references(connection, *args, **kwargs):
        assert connection.in_transaction
        observed.append(connection)
        if fail:
            raise OSError('planted historical boundary failure')
        yield from original(connection, *args, **kwargs)

    monkeypatch.setattr(historical_restore, 'iter_receipt_references', references)
    if fail:
        with pytest.raises(OSError, match='planted historical boundary failure'):
            historical_restore.check_boundary(store.config.data_root.resolve())
    else:
        assert historical_restore.check_boundary(store.config.data_root.resolve()) is None
    assert len(observed) == 1
    with pytest.raises(sqlite3.ProgrammingError, match='closed'):
        observed[0].execute('SELECT 1')
