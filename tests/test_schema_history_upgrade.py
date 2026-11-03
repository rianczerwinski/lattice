"""Historical migration oracle, native permit, exact rollback and drift refusal."""
from contextlib import closing
from pathlib import Path
import sqlite3
import threading

import pytest

from lattice import Lattice, LatticeConfig, LatticeStore
from lattice.blob_store import BlobStore
from lattice.contracts import ProviderRoute
from lattice import maintenance
import lattice.store as store_module
import lattice.restricted_upgrade as restricted
from ops import install
from ops import installer_local_rollback as local
from test_restricted_upgrade import rows, schema, open_restricted
from test_external_withdrawal import submission, reserve
from test_migration_permit import candidate


@pytest.fixture(params=['pre_actor.sql', 'rename_release.sql'])
def historical(tmp_path, monkeypatch, request):
    config = LatticeConfig(data_root=tmp_path/'historical', axisvi_root=None)
    config.data_root.mkdir()
    # Construct a synthetic old release, then run the actual initializer. No
    # snapshot or admission helper is substituted in the migration under test.
    fixture = Path(__file__).parent/'fixtures/schema_history'/request.param
    with closing(sqlite3.connect(config.database)) as db:
        db.executescript(fixture.read_text())
    store = object.__new__(LatticeStore)
    store.config = config
    store.blobs = BlobStore(config.blobs)
    store._write_lock = threading.RLock()
    store.publication_owners = maintenance.PublicationOwners()
    with monkeypatch.context() as old:
        old.setattr(store_module, 'SCHEMA_VERSION', 16)
        old.setattr(store_module, 'DDL', store_module.DDL.replace("'terminal','withdrawn'", "'terminal'"))
        old.setattr(LatticeStore, '_migrate_external_withdrawal', lambda self, db: None)
        with store._connect() as db:
            store._initialize_schema(db)
        env = dict(store=store, lattice=Lattice(store), route=ProviderRoute(
            provider='openai', harness='codex', model='gpt-5.6-sol'))
        reserve(env, submission(env, 'pending-historical'))
        env['lattice'].seal_execution_submission(submission(env, 'sealed-historical'))
    monkeypatch.setattr(install, 'DEFAULT_DATA_ROOT', config.data_root)
    return store


def test_actual_historical_migration_and_ordinary_open(historical, tmp_path):
    before, catalog = rows(historical), schema(historical)
    assert len(before['external_operations']) == 2
    with historical._connect() as db:
        fresh, _ = restricted._reference(historical, 16)
        assert restricted._schema(db) != fresh
        assert db.execute("SELECT dflt_value FROM pragma_table_info('context_blocks') WHERE name='issuer_kind'").fetchone()[0] == "'legacy-unknown'"
    assert local.selected(install)
    migrated = open_restricted(historical, tmp_path)
    after = rows(migrated)
    for table in before.keys() - {'schema_migrations','events','append_integrity','sqlite_sequence'}:
        assert after[table] == before[table]
    for table in ('schema_migrations','events','append_integrity'):
        assert after[table][:-1] == before[table]
    with migrated._connect() as db:
        current = {(kind,name,table): sql for kind,name,table,sql in db.execute(
            "SELECT type,name,tbl_name,sql FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%'")}
    for kind, name, table, *_ in catalog:
        if name.startswith('sqlite_') or table == 'external_operations':
            continue
        original = next(r for r in catalog if r[1] == name)
        assert current[(kind,name,table)] == original[-1]
    reopened = LatticeStore(historical.config)
    assert reopened.open_validation['mode'] == 'history-validated'
    assert rows(reopened) == after


def test_historical_local_image_and_rollback_comparison(historical, candidate, tmp_path):
    before = rows(historical)
    home = tmp_path/'rollback'
    with install.upgrade_quiescence():
        local.capture(install, home, candidate)
        local.compare(install, home, migrated=False)
    image = (home/'lattice.sqlite3').read_bytes()
    open_restricted(historical, tmp_path)
    local.compare(install, home, migrated=True)
    local.restore(install, home)
    assert historical.config.database.read_bytes() == image
    assert rows(historical) == before


@pytest.mark.parametrize('fault', ['object', 'constraint', 'default', 'trigger-order', 'alias-value'])
def test_history_drift_refuses_without_mutation(historical, tmp_path, fault):
    with historical._connect() as db:
        if fault == 'object':
            db.execute('CREATE TABLE unexpected(x TEXT) STRICT')
        else:
            name = 'ledger_context_blocks_insert' if fault in ('trigger-order', 'alias-value') else 'context_blocks'
            # Change only catalogue text in a synthetic fixture; admission must
            # reject even if the resulting declaration remains valid SQLite.
            text = db.execute('SELECT sql FROM sqlite_schema WHERE name=?', (name,)).fetchone()[0]
            if fault == 'constraint':
                changed = text.replace('CHECK(byte_count>=0)', 'CHECK(byte_count>=-1)')
            elif fault == 'default':
                changed = text.replace("DEFAULT 'legacy-unknown'", "DEFAULT 'system'")
            elif fault == 'alias-value':
                changed = text.replace("'block_id',NEW", "'loom_stamp',NEW", 1)
            else:
                changed = text.replace("'block_id',NEW.\"block_id\",'project_id',NEW.\"project_id\"", "'project_id',NEW.\"project_id\",'block_id',NEW.\"block_id\"")
            assert changed != text
            db.execute('PRAGMA writable_schema=ON')
            db.execute('UPDATE sqlite_schema SET sql=? WHERE name=?', (changed, name))
            version = db.execute('PRAGMA schema_version').fetchone()[0]
            db.execute('PRAGMA schema_version='+str(version+1))
        db.commit()
    before, catalog = rows(historical), schema(historical)
    assert not local.selected(install)
    with pytest.raises(OSError, match='unsupported predecessor'):
        open_restricted(historical, tmp_path)
    assert rows(historical) == before
    assert schema(historical) == catalog


@pytest.fixture
def predecessor(historical):
    return historical


from test_installer_local_rollback import isolated
from test_installer_local_rollback import test_ordinary_entry_routes_restricted_without_full_backup_or_fresh_rehearsal as check_entry
from test_installer_local_rollback import test_startup_failure_restores_exact_image_only_without_candidate_work as check_failure


def test_historical_ordinary_installer_boundary(isolated, monkeypatch):
    check_entry(isolated, monkeypatch)


@pytest.mark.parametrize('candidate_work', [False, True])
def test_historical_installer_failure_preserves_candidate_work(isolated, monkeypatch, candidate_work):
    check_failure(isolated, monkeypatch, candidate_work)


@pytest.mark.parametrize('fault', ['omit', 'alter', 'unrelated'])
def test_historical_transaction_faults_preserve_original(historical, tmp_path, monkeypatch, fault):
    before, catalog = rows(historical), schema(historical)
    original = restricted._copy_operations
    reached = []
    def corrupt(db):
        reached.append(True)
        if fault == 'omit':
            db.execute("INSERT INTO external_operations_v17 SELECT * FROM external_operations WHERE operation_key='absent'")
        else:
            original(db)
            if fault == 'alter':
                db.execute("UPDATE external_operations_v17 SET actor='changed'")
            else:
                db.execute("INSERT INTO projects(project_id,title,purpose,created_at) VALUES('wrong','wrong','wrong','wrong')")
    monkeypatch.setattr(restricted, '_copy_operations', corrupt)
    with pytest.raises((OSError, sqlite3.DatabaseError)):
        open_restricted(historical, tmp_path)
    assert reached == [True]
    assert rows(historical) == before
    assert schema(historical) == catalog



def test_local_comparison_binds_exact_predecessor_variant(historical, candidate, tmp_path):
    home = tmp_path/'rollback'
    with install.upgrade_quiescence():
        local.capture(install, home, candidate)
    with historical._connect() as db:
        text = db.execute("SELECT sql FROM sqlite_schema WHERE name='drafts'").fetchone()[0]
        changed = text.replace('CREATE TABLE "drafts"(', 'CREATE TABLE drafts(')
        assert changed != text
        db.execute('PRAGMA writable_schema=ON')
        db.execute("UPDATE sqlite_schema SET sql=? WHERE name='drafts'", (changed,))
        version = db.execute('PRAGMA schema_version').fetchone()[0]
        db.execute('PRAGMA schema_version='+str(version+1))
        db.commit()
    # Both actor-table spellings are known, but crossing between them after
    # image capture is drift. Comparing against any admissible shape is unsafe.
    assert local.selected(install)
    with pytest.raises(install.RollbackSnapshotStale, match='outcome schema differs'):
        local.compare(install, home, migrated=False)



def test_historical_native_transaction_admission(historical, tmp_path):
    migrated = open_restricted(historical, tmp_path)
    assert migrated.open_validation['mode'] == 'restricted-16-to-17'
    assert LatticeStore(historical.config).open_validation['mode'] == 'history-validated'
