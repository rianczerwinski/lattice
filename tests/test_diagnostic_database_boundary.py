"""Recovered SQL is an application proof phase, never a full restore proof."""
from contextlib import closing
import sqlite3

import pytest

from lattice import diagnostics


def recovered(env, target):
    with env['store']._connect() as source, closing(sqlite3.connect(target)) as destination:
        source.backup(destination)
    return target


def test_recovered_database_assessment_needs_no_original_root(lattice_env, tmp_path):
    path = recovered(lattice_env, tmp_path / 'decoded.sqlite')
    lattice_env['config'].data_root.rename(tmp_path / 'preserved-original')
    with closing(diagnostics._connect_read_only(path)) as db:
        diagnostics._begin_read_snapshot(db)
        report = diagnostics.assess_database(db)
        assert db.in_transaction
    assert len(report['state_digest']) == 64
    assert report['schema_version'] == report['expected_schema_version']
    assert report['durable_runs'] == {'total': 0, 'active': 0, 'units': 0, 'present_artifact_bytes': 0}
    assert not {'referenced_blob_count', 'model_runs', 'data_root'} & set(report)


@pytest.mark.parametrize('fault', ['append-chain', 'current-view'])
def test_sqlite_integrity_success_does_not_hide_semantic_corruption(lattice_env, tmp_path, fault):
    path = recovered(lattice_env, tmp_path / 'decoded.sqlite')
    with closing(sqlite3.connect(path)) as db:
        if fault == 'append-chain':
            guards = db.execute("SELECT name,sql FROM sqlite_master WHERE type='trigger' AND tbl_name='append_integrity'").fetchall()
            for name, _ in guards:
                db.execute('DROP TRIGGER "' + name.replace('"', '""') + '"')
            db.execute("UPDATE append_integrity SET entry_sha256=? WHERE seq=1", ('f' * 64,))
            for _, ddl in guards:
                db.execute(ddl)
        else:
            ddl = db.execute("SELECT sql FROM sqlite_master WHERE type='trigger' AND name='ledger_projects_update'").fetchone()[0]
            db.execute('DROP TRIGGER ledger_projects_update')
            db.execute("UPDATE projects SET title='untracked forged current view'")
            db.execute(ddl)
        db.commit()
        assert db.execute('PRAGMA integrity_check').fetchone() == ('ok',)
    with closing(diagnostics._connect_read_only(path)) as db:
        diagnostics._begin_read_snapshot(db)
        with pytest.raises(OSError, match='integrity|ledger|view'):
            diagnostics.assess_database(db)


def test_unpinned_reader_cannot_mix_sql_generations(lattice_env, tmp_path):
    path = recovered(lattice_env, tmp_path / 'decoded.sqlite')
    with closing(diagnostics._connect_read_only(path)) as db:
        with pytest.raises(OSError, match='pinned read snapshot'):
            diagnostics.assess_database(db)
