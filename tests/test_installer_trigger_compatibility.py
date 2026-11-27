"""First-upgrade trigger compatibility against frozen production DDL.

The fixture is the schema array of live-schema.json captured before cutover at
47177ee (original SHA256 d6a66c587d10c21c57e03480127279cfbd95571675883ed53ea2749c125be78d).
The independently captured rollback schema was identical. It has no production
rows; these checks establish schema compatibility, not production integrity.
"""
from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3

import pytest

from ops import install

FIXTURE = Path(__file__).parent / 'fixtures' / 'first_upgrade_schema.json'
HISTORICAL_MESSAGES = {
    'events_no_update': 'Loom events are append-only',
    'events_no_delete': 'Loom events are append-only',
    'ledger_changes_no_update': 'Loom change ledger is append-only',
    'ledger_changes_no_delete': 'Loom change ledger is append-only',
}


@pytest.fixture
def predecessor(tmp_path, monkeypatch):
    root = tmp_path / 'state'
    root.mkdir()
    database = root / 'lattice.sqlite3'
    with closing(sqlite3.connect(database)) as db:
        schema = json.loads(FIXTURE.read_bytes())
        for kind in ('table', 'index', 'trigger', 'view'):
            for row in schema:
                if row['type'] == kind and row['sql'] and not row['name'].startswith('sqlite_'):
                    db.execute(row['sql'])
        db.commit()
    monkeypatch.setattr(install, 'DEFAULT_DATA_ROOT', root)
    snapshot = tmp_path / 'snapshot'
    snapshot.mkdir()
    with closing(sqlite3.connect(database)) as source, closing(sqlite3.connect(snapshot / 'lattice.sqlite3')) as saved:
        source.backup(saved)
    (snapshot / 'snapshot.json').write_text('{}')
    target = tmp_path / 'candidate'
    target.mkdir()
    (target / 'runtime.json').write_text('{"synthetic":"control binding only"}')
    return database, snapshot, target


def trigger_sql(db, name):
    return db.execute('SELECT sql FROM sqlite_master WHERE type=\'trigger\' AND name=?', (name,)).fetchone()[0]


def replace_trigger(db, name, sql):
    db.execute(f'DROP TRIGGER "{name}"')
    db.execute(sql)
    db.commit()


@pytest.mark.regression
def test_frozen_schema_baseline_qualifies_without_rewriting(predecessor):
    database, snapshot, target = predecessor
    before = hashlib.sha256(database.read_bytes()).hexdigest()
    with install.qualified_cutover_identity(target, snapshot) as identity:
        assert len(identity.token['schema_sha256']) == 64
        assert identity.token['heads'] == {'events': None, 'ledger_changes': None, 'append_integrity': None}
        identity.bind_snapshot(snapshot)
        # Independent integrity verification is deliberately outside this
        # schema-only fixture; exercise the subsequent unchanged gate explicitly.
        identity.qualified = True
        identity.verify()
    assert hashlib.sha256(database.read_bytes()).hexdigest() == before


@pytest.mark.oracle
@pytest.mark.parametrize('name', HISTORICAL_MESSAGES)
@pytest.mark.parametrize('spelling', ['historical', 'current', 'whitespace', 'arbitrary', 'escaped'])
def test_supported_messages_keep_real_append_only_protection(predecessor, name, spelling):
    database, _snapshot, _target = predecessor
    table, operation = ('events' if name.startswith('events_') else 'ledger_changes'), name.rsplit('_', 1)[1]
    message = HISTORICAL_MESSAGES[name]
    with closing(sqlite3.connect(database)) as db:
        diagnostic = {
            'historical': message, 'current': message.replace('Loom', 'Lattice', 1),
            'whitespace': message.replace(' ', '  ', 1),
            'arbitrary': 'Rows cannot change: diagnostic only',
            'escaped': "It''s immutable; RAISE(IGNORE) is only text",
        }[spelling]
        replace_trigger(db, name, trigger_sql(db, name).replace(message, diagnostic))
        install.database_change_token(db)
        db.create_function('lattice_replaying', 0, lambda: 1)
        db.create_function('loom_replaying', 0, lambda: 1)
        # SQLite resolves these functions even when the replay predicate skips
        # the chain trigger. No chain append belongs to this row-seeding setup.
        def unexpected_append(*_args):
            pytest.fail('replay setup unexpectedly appended integrity')
        for prefix in ('lattice', 'loom'):
            db.create_function(prefix + '_integrity_hash', -1, unexpected_append)
            db.create_function(prefix + '_stamp', 0, unexpected_append)
        if table == 'events':
            db.execute("INSERT INTO events VALUES(1,'e',NULL,'test','test','s','{}',?,'t')", ('0' * 64,))
        else:
            db.execute("INSERT INTO ledger_changes VALUES(1,'c','projects','baseline','{}','{}','t')")
        db.commit()
        sql = f'UPDATE {table} SET occurred_at=\'changed\'' if operation == 'update' else f'DELETE FROM {table}'
        before = db.execute(f'SELECT * FROM {table}').fetchall()
        with pytest.raises(sqlite3.IntegrityError) as refusal:
            db.execute(sql)
        assert refusal.value.sqlite_errorcode == sqlite3.SQLITE_CONSTRAINT_TRIGGER
        assert db.execute(f'SELECT * FROM {table}').fetchall() == before


@pytest.mark.oracle
@pytest.mark.parametrize('name', HISTORICAL_MESSAGES)
@pytest.mark.parametrize('fault', ['missing', 'noop', 'condition', 'ignore', 'fail'])
def test_preexisting_trigger_tampering_refuses(predecessor, name, fault):
    database, snapshot, target = predecessor
    with closing(sqlite3.connect(database)) as db:
        sql = trigger_sql(db, name)
        if fault == 'missing':
            db.execute(f'DROP TRIGGER "{name}"')
            db.commit()
        else:
            replacement = {
                'noop': sql[:sql.index('BEGIN')] + 'BEGIN SELECT 1; END',
                'condition': sql.replace('BEGIN', 'WHEN 0 BEGIN', 1),
                'fail': sql.replace('RAISE(ABORT,', 'RAISE(FAIL,', 1),
                'ignore': sql[:sql.index('BEGIN')] + 'BEGIN SELECT RAISE(IGNORE); END',
            }[fault]
            replace_trigger(db, name, replacement)
    with pytest.raises(install.RollbackSnapshotStale, match='trigger'):
        with install.qualified_cutover_identity(target, snapshot):
            pytest.fail('tampered schema reached candidate qualification')


@pytest.mark.oracle
@pytest.mark.parametrize('name', HISTORICAL_MESSAGES)
def test_allowed_spelling_change_still_invalidates_live_identity(predecessor, name):
    database, snapshot, target = predecessor
    with install.qualified_cutover_identity(target, snapshot) as identity:
        identity.bind_snapshot(snapshot)
        identity.qualified = True
        with closing(sqlite3.connect(database)) as db:
            before = install.database_change_token(db)
            sql = trigger_sql(db, name)
            message = HISTORICAL_MESSAGES[name]
            replace_trigger(db, name, sql.replace(message, 'New arbitrary wording after qualification'))
            after = install.database_change_token(db)
        assert before['heads'] == after['heads']
        assert before['schema_sha256'] != after['schema_sha256']
        with pytest.raises(install.RollbackSnapshotStale, match='changed'):
            identity.verify()
    # A newly opened sentinel accepts the current spelling, but cannot bind the
    # historical snapshot as identical merely because both spellings are allowed.
    with install.qualified_cutover_identity(target, snapshot) as identity:
        with pytest.raises(install.RollbackSnapshotStale, match='differ'):
            identity.bind_snapshot(snapshot)


@pytest.mark.oracle
@pytest.mark.parametrize('replacement', ["NULL", "'message' || 'suffix'", "'message', 'extra'"])
def test_diagnostic_requires_one_actual_string_literal(predecessor, replacement):
    database, _snapshot, _target = predecessor
    with closing(sqlite3.connect(database)) as db:
        # Store unsupported DDL directly so SQLite's version-dependent CREATE
        # parser cannot reject the fixture before the constrained checker sees it.
        sql = trigger_sql(db, 'events_no_update')
        changed = sql.replace("'Loom events are append-only'", replacement)
        assert changed != sql
        db.execute('PRAGMA writable_schema=ON')
        db.execute("UPDATE sqlite_master SET sql=? WHERE name='events_no_update'", (changed,))
        db.commit()
        with pytest.raises(install.RollbackSnapshotStale, match='trigger'):
            install.database_change_token(db)


@pytest.mark.oracle
@pytest.mark.parametrize('name', ['events_no_update', 'ledger_changes_no_delete'])
@pytest.mark.parametrize('fault', ['operation', 'timing', 'statement'])
def test_diagnostic_policy_preserves_every_other_template_token(predecessor, name, fault):
    database, _snapshot, _target = predecessor
    with closing(sqlite3.connect(database)) as db:
        sql = trigger_sql(db, name)
        changed = sql.replace(HISTORICAL_MESSAGES[name], 'Different allowed diagnostic')
        if fault == 'operation':
            operation = name.rsplit('_', 1)[1].upper()
            changed = changed.replace(operation + ' ON', ('DELETE' if operation == 'UPDATE' else 'UPDATE') + ' ON', 1)
        elif fault == 'timing':
            changed = changed.replace('BEFORE', 'AFTER', 1)
        else:
            changed = changed.replace('END', 'SELECT 1; END', 1)
        assert changed != sql
        replace_trigger(db, name, changed)
        with pytest.raises(install.RollbackSnapshotStale, match='trigger'):
            install.database_change_token(db)


@pytest.mark.oracle
@pytest.mark.parametrize('fault', ['hash-literal', 'event-tag', 'predicate-literal', 'unclassified-diagnostic', 'extra'])
def test_non_diagnostic_literals_and_population_remain_exact(predecessor, fault):
    database, _snapshot, _target = predecessor
    with closing(sqlite3.connect(database)) as db:
        if fault == 'extra':
            db.execute('CREATE TRIGGER extra_no_update BEFORE UPDATE ON events BEGIN SELECT 1; END')
            db.commit()
        else:
            if fault in ('hash-literal', 'event-tag'):
                name = 'ledger_changes_append_integrity'
                sql = trigger_sql(db, name)
                changed = sql.replace('0' * 64, '1' * 64, 1) if fault == 'hash-literal' else sql.replace("'ledger-change'", "'different-event'", 1)
            elif fault == 'predicate-literal':
                name, sql = next((n, s) for n, s in db.execute("SELECT name,sql FROM sqlite_master WHERE type='trigger'") if 'WHEN' in s and "'" in s[s.index('WHEN'):s.index('BEGIN')])
                prefix, rest = sql.split('BEGIN', 1)
                import re
                changed = re.sub(r"'[^']*'", "'different-predicate'", prefix, count=1) + 'BEGIN' + rest
            else:
                name = 'append_integrity_no_update'
                sql = trigger_sql(db, name)
                changed = sql.replace('Lattice integrity chain is append-only', 'Different diagnostic')
            assert changed != sql
            replace_trigger(db, name, changed)
        with pytest.raises(install.RollbackSnapshotStale, match='trigger'):
            install.database_change_token(db)


def test_native_analyze_statistics_qualify_without_rewriting(predecessor):
    database, snapshot, target = predecessor
    paths = (database, snapshot / 'lattice.sqlite3')
    for path in paths:
        with closing(sqlite3.connect(path)) as db:
            db.execute('ANALYZE')
            assert db.execute("SELECT 1 FROM sqlite_schema WHERE name='sqlite_stat1'").fetchone()
    before = {path: hashlib.sha256(path.read_bytes()).hexdigest() for path in paths}
    install.preflight_upgrade_schema(snapshot)
    with install.qualified_cutover_identity(target, snapshot) as identity:
        identity.bind_snapshot(snapshot)
        identity.qualified = True
        identity.verify()
    assert {path: hashlib.sha256(path.read_bytes()).hexdigest() for path in paths} == before


@pytest.mark.parametrize('name', ['untracked_records', 'sqlite_stat9'])
def test_statistics_exception_never_hides_unknown_tables(predecessor, name):
    database, _snapshot, _target = predecessor
    with closing(sqlite3.connect(database)) as db:
        db.execute('CREATE TABLE untracked_records(value TEXT)')
        if name != 'untracked_records':
            # Only this disposable fixture uses writable_schema to plant an
            # unknown reserved name; a prefix is not a classification.
            db.execute('PRAGMA writable_schema=ON')
            db.execute("UPDATE sqlite_master SET name=?,tbl_name=?,sql=? WHERE name='untracked_records'",
                       (name, name, f'CREATE TABLE {name}(value TEXT)'))
        db.commit()
        with pytest.raises(install.RollbackSnapshotStale, match='unclassified'):
            install.database_change_token(db)


@pytest.mark.parametrize('name', ['sqlite_stat1', 'sqlite_stat4'])
def test_statistics_table_definition_must_remain_native(predecessor, name):
    database, _snapshot, _target = predecessor
    with closing(sqlite3.connect(database)) as db:
        db.execute('ANALYZE')
        row = db.execute('SELECT sql FROM sqlite_master WHERE name=?', (name,)).fetchone()
        if row is None:
            pytest.skip('This SQLite build does not generate STAT4')
        sql = row[0]
        changed = sql[:-1] + ',private_payload)'
        db.execute('PRAGMA writable_schema=ON')
        db.execute('UPDATE sqlite_master SET sql=? WHERE name=?', (changed, name))
        db.commit()
        with pytest.raises(install.RollbackSnapshotStale, match='statistics'):
            install.database_change_token(db)
