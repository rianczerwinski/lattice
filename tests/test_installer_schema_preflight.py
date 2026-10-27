"""Early schema refusals use real SQLite without capture or qualification."""
from contextlib import closing, nullcontext
import hashlib
import json
from pathlib import Path
import sqlite3
import sys

import pytest

from ops import install
from test_installer_trigger_compatibility import predecessor, replace_trigger, trigger_sql


def damage(database):
    with closing(sqlite3.connect(database)) as db:
        sql = trigger_sql(db, 'events_no_update')
        replace_trigger(db, 'events_no_update', sql[:sql.index('BEGIN')] + 'BEGIN SELECT 1; END')


def main_seams(monkeypatch, snapshot, events, *, recover_only=False):
    monkeypatch.setattr(sys, 'argv', ['install.py', '--recover'] if recover_only else ['install.py', '--rollback-snapshot', str(snapshot)])
    monkeypatch.setattr(install, 'maintenance_lock', nullcontext)
    monkeypatch.setattr(install, 'cancellation_scope', nullcontext)
    monkeypatch.setattr(install, 'selected_scheduled_sources', lambda *_args: None)
    monkeypatch.setattr(install, 'recover_maintenance', lambda **_kwargs: events.append('recovery') or False)
    def forbidden(*_args, **_kwargs):
        pytest.fail('schema refusal reached expensive preparation or side effects')
    for name in ('verify_source', 'git_revision', 'install_runtime', 'migrate_legacy_data',
                 'prepare_upgrade_admission', 'backup_before_upgrade', 'reuse_rollback_snapshot',
                 'restore_upgrade_database', 'qualify_candidate_migration', 'prepare_scheduled_components'):
        monkeypatch.setattr(install, name, forbidden)


@pytest.mark.oracle
@pytest.mark.parametrize('source', ['live', 'snapshot'])
def test_main_schema_refusal_after_recovery_before_expensive_work(predecessor, monkeypatch, source):
    database, snapshot, _target = predecessor
    damage(database if source == 'live' else snapshot / 'lattice.sqlite3')
    events = []
    main_seams(monkeypatch, snapshot, events)
    with pytest.raises(install.RollbackSnapshotStale, match='trigger'):
        install.main()
    assert events == ['recovery']


@pytest.mark.oracle
@pytest.mark.parametrize('mode', ['DELETE', 'WAL'])
def test_main_schema_readers_closed_before_source_assurance(predecessor, monkeypatch, mode):
    database, snapshot, _target = predecessor
    saved = snapshot / 'lattice.sqlite3'
    with closing(sqlite3.connect(saved)) as db:
        assert db.execute('PRAGMA journal_mode=' + mode).fetchone()[0] == mode.lower()
    assert not any(snapshot.glob('lattice.sqlite3-*'))
    before = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in snapshot.iterdir()}
    events = []
    main_seams(monkeypatch, snapshot, events)
    opened, statements = [], []
    real_connect = sqlite3.connect
    def connect(path, *args, **kwargs):
        db = real_connect(path, *args, **kwargs)
        if str(path).startswith('file:'):
            opened.append((str(path), db))
            db.set_trace_callback(statements.append)
        return db
    monkeypatch.setattr(sqlite3, 'connect', connect)
    class SourceReached(Exception):
        pass
    def source():
        events.append('source-assurance')
        assert len(opened) == 2, 'both real readers must run before source assurance'
        assert 'immutable=1' not in opened[0][0], 'live WAL reader cannot be immutable'
        assert 'immutable=1' in opened[1][0], 'sealed WAL-header reader must not need sidecars'
        for _uri, db in opened:
            with pytest.raises(sqlite3.ProgrammingError, match='closed'):
                db.execute('SELECT 1')
        assert all('SQLITE_MASTER' in sql.upper() for sql in statements if sql.lstrip().upper().startswith('SELECT'))
        raise SourceReached
    monkeypatch.setattr(install, 'verify_source', source)
    # A sealed WAL-header snapshot must be readable without granting SQLite
    # permission to create WAL/SHM files beside immutable published bytes.
    saved.chmod(0o400)
    snapshot.chmod(0o500)
    try:
        with pytest.raises(SourceReached):
            install.main()
    finally:
        snapshot.chmod(0o700)
        saved.chmod(0o600)
    assert events == ['recovery', 'source-assurance']
    assert {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in snapshot.iterdir()} == before


@pytest.mark.oracle
def test_recover_only_never_invokes_schema_preflight(predecessor, monkeypatch):
    _database, snapshot, _target = predecessor
    events = []
    main_seams(monkeypatch, snapshot, events, recover_only=True)
    monkeypatch.setattr(install, 'preflight_upgrade_schema', lambda *_args, **_kwargs: pytest.fail('recovery-only reached preflight'))
    install.main()
    assert events == ['recovery']


@pytest.mark.oracle
@pytest.mark.parametrize('source', ['live', 'snapshot'])
def test_direct_upgrade_refuses_before_capture_or_input_binding(predecessor, monkeypatch, source):
    database, snapshot, target = predecessor
    damage(database if source == 'live' else snapshot / 'lattice.sqlite3')
    def forbidden(*_args, **_kwargs):
        pytest.fail('schema refusal reached publication observation or tree binding')
    monkeypatch.setattr(install, 'capture_publication_state', forbidden)
    monkeypatch.setattr(install, 'QualifiedInputs', forbidden)
    install_args = dict(rollback_snapshot=snapshot, verify_candidate=forbidden, before_cutover=forbidden)
    with pytest.raises(install.RollbackSnapshotStale, match='trigger'):
        install.perform_upgrade(target, **install_args)
    assert not (database.parent / 'acceptance').exists()


@pytest.mark.oracle
def test_preflight_absent_live_database_creates_nothing(tmp_path, monkeypatch):
    root = tmp_path / 'absent-state'
    monkeypatch.setattr(install, 'DEFAULT_DATA_ROOT', root)
    assert install.preflight_upgrade_schema() is None
    assert not root.exists()


@pytest.mark.oracle
@pytest.mark.parametrize('suffix', ['-wal', '-shm', '-journal'])
def test_preflight_sealed_v5_refuses_sidecars(predecessor, suffix):
    _database, snapshot, _target = predecessor
    (snapshot / 'snapshot.json').write_text(json.dumps({'contract_version': 'LatticeBackup/5.0'}))
    (snapshot / ('lattice.sqlite3' + suffix)).write_bytes(b'not a standalone image')
    with pytest.raises(install.RollbackSnapshotStale, match='standalone'):
        install.preflight_upgrade_schema(snapshot)


@pytest.mark.oracle
def test_preflight_refusal_closes_failed_reader(predecessor, monkeypatch):
    database, _snapshot, _target = predecessor
    damage(database)
    real_connect = sqlite3.connect
    opened = []
    def connect(path, *args, **kwargs):
        db = real_connect(path, *args, **kwargs)
        if str(path).startswith('file:'):
            opened.append(db)
        return db
    monkeypatch.setattr(sqlite3, 'connect', connect)
    with pytest.raises(install.RollbackSnapshotStale, match='trigger'):
        install.preflight_upgrade_schema()
    assert len(opened) == 1
    with pytest.raises(sqlite3.ProgrammingError, match='closed'):
        opened[0].execute('SELECT 1')


@pytest.mark.oracle
def test_preflight_compressed_legacy_uses_selected_materialization_budget(predecessor, tmp_path):
    import gzip
    from lattice.migration_permit import PreparationLimits, PreparationDeferred
    _database, snapshot, _target = predecessor
    compressed = tmp_path / 'compressed-snapshot'
    compressed.mkdir()
    raw = (snapshot / 'lattice.sqlite3').read_bytes()
    (compressed / 'lattice.sqlite3.gz').write_bytes(gzip.compress(raw))
    manifest = {'contract_version': 'LatticeBackup/4.0', 'database': {
        'path': 'lattice.sqlite3.gz', 'encoding': 'gzip',
        'sha256': hashlib.sha256(raw).hexdigest(), 'byte_count': len(raw)}}
    (compressed / 'snapshot.json').write_text(json.dumps(manifest))
    before = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in compressed.iterdir()}
    assert install.preflight_upgrade_schema(compressed, preparation_limits=PreparationLimits(spool_bytes=4 * len(raw))) is None
    with pytest.raises(PreparationDeferred, match='budget'):
        install.preflight_upgrade_schema(compressed, preparation_limits=PreparationLimits(spool_bytes=100))
    assert {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in compressed.iterdir()} == before


@pytest.mark.oracle
def test_preflight_snapshot_document_honors_selected_limit(predecessor):
    from lattice.migration_permit import PreparationLimits
    from lattice.snapshot_index import SnapshotResourceRefusal
    _database, snapshot, _target = predecessor
    (snapshot / 'snapshot.json').write_text(json.dumps({'note': 'x' * 100}))
    with pytest.raises(SnapshotResourceRefusal, match='document exceeds'):
        install.preflight_upgrade_schema(snapshot, preparation_limits=PreparationLimits(row_bytes=50))


@pytest.mark.oracle
def test_preflight_never_asserts_live_image_is_sealed(predecessor, tmp_path):
    database, _snapshot, _target = predecessor
    aliased = tmp_path / 'aliased-snapshot'
    aliased.mkdir()
    (aliased / 'snapshot.json').write_text('{}')
    (aliased / 'lattice.sqlite3').hardlink_to(database)
    with pytest.raises(install.RollbackSnapshotStale, match='live database as immutable'):
        install.preflight_upgrade_schema(aliased)
