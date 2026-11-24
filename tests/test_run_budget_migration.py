"""Source-schema migration proof, separate from restricted installer activation.

The compatibility constructor produces a real sealed nonempty schema17 image
under its frozen grammar. It is not a qualified historical executable. Current
Store migration and Backup5 independent algorithms consume its exact bytes.
"""
from contextlib import closing
from dataclasses import replace
import hashlib
import shutil
import sqlite3
from types import SimpleNamespace

import pytest

from lattice import LatticeConfig, LatticeStore, run_budget, snapshot, store as runtime
from lattice.contracts import ProjectCreate
from lattice.store import LatticeNotFound
from ops.verify_snapshot_v5 import verify_snapshot_v5
from test_durable_runs import _start
from test_run_budget import INVOICE_RAW, INVOICE_SHA, NOW, QUOTE_RAW, QUOTE_SHA, run, settlement, stop

DDL17_SHA256="a3dcbe8585539911e928747b1977d14f96789a99948b8155bc9ac15232b3d5da"


def rows(path):
    with closing(sqlite3.connect(path)) as conn:
        return {name:[tuple(r) for r in conn.execute('SELECT * FROM "'+name+'" ORDER BY rowid')]
                for name, in conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")}


@pytest.fixture
def sealed17(tmp_path,monkeypatch):
    ddl=runtime.DDL.replace(run_budget.DDL,"")
    assert hashlib.sha256(ddl.encode()).hexdigest()==DDL17_SHA256,"historical17 grammar changed; do not refresh its digest"
    config=LatticeConfig(data_root=tmp_path/"old17",axisvi_root=None)
    with monkeypatch.context() as patch:
        patch.setattr(runtime,"DDL",ddl)
        patch.setattr(runtime,"SCHEMA_VERSION",17)
        patch.setattr(runtime,"CHANGE_TABLES",tuple(t for t in runtime.CHANGE_TABLES if t not in run_budget.TABLES))
        patch.setattr(LatticeStore._verify_current_views_against_change_ledger.__func__,"__defaults__",(runtime.CHANGE_TABLES,))
        original=LatticeStore(config)
        project=original.create_project(ProjectCreate(title="native pre-budget source",purpose="must survive migration"))
        sealed=snapshot.create_online_snapshot(config.data_root,reason="schema17-budget-migration-source")
    result=verify_snapshot_v5(sealed)
    assert result["schema_version"]==17 and result["capture_verified"]
    return config,project,sealed


@pytest.mark.oracle
def test_native17_to18_preserves_sealed_source_rows_and_independent_restore(sealed17,tmp_path,monkeypatch):
    config,project,sealed=sealed17
    before=rows(sealed/"lattice.sqlite3")
    destination=tmp_path/"migration"
    # Work on a separate native SQLite image; source snapshot is immutable.
    destination.mkdir()
    shutil.copy2(sealed/"lattice.sqlite3",destination/"lattice.sqlite3")
    shutil.copytree(sealed/"blobs",destination/"blobs")
    target=replace(config,data_root=destination)
    migrated=LatticeStore(target)
    assert migrated.get_project(project["project_id"])["title"]=="native pre-budget source"
    after=rows(target.database)
    for table,values in before.items():
        if table not in {"schema_migrations","events","append_integrity","ledger_changes"}:
            assert after[table]==values,table
        else:
            assert after[table][:len(values)]==values,table
    assert set(run_budget.TABLES).issubset(after)

    # Both captures are valid schema 18. Only the later one includes the
    # accepted budget write, so schema and backup validity alone are insufficient.
    stale = snapshot.create_online_snapshot(target.data_root, reason="schema18-before-accepted-budget")
    monkeypatch.setattr(run_budget, "time", SimpleNamespace(time=lambda: NOW))
    run_id = run({"store": migrated, "project": project}, key="post-migration")
    attempt = migrated.start_run_attempt(run_id, _start("post-migration-budget"))
    attempt_id = attempt["attempt_id"]
    stop(migrated, attempt)
    bill = settlement(key="post-migration-bill")
    accepted = migrated.settle_run_budget(attempt_id, bill)

    current=snapshot.create_online_snapshot(target.data_root,reason="schema18-post-migration")
    for capture in (stale, current):
        result = verify_snapshot_v5(capture)
        assert result["schema_version"] == 18 and result["capture_verified"]
    stale_root = tmp_path / "stale-restore"
    snapshot.restore_snapshot(stale, stale_root)
    stale_store = LatticeStore(replace(config, data_root=stale_root))
    assert stale_store.get_project(project["project_id"])["purpose"] == "must survive migration"
    with pytest.raises(LatticeNotFound):
        stale_store.get_run_budget(run_id)

    restored=tmp_path/"independent-restored"
    snapshot.restore_snapshot(current,restored)
    recovered=LatticeStore(replace(config,data_root=restored))
    assert recovered.get_project(project["project_id"])["purpose"]=="must survive migration"
    budget = recovered.get_run_budget(run_id)
    assert budget["exposure_units"] == "60"
    assert budget["attempts"][0]["attempt_id"] == attempt_id
    assert budget["attempts"][0]["liabilities"]["storage"]["settlement_sha256"] is None
    assert recovered.blobs.get(QUOTE_SHA) == QUOTE_RAW
    assert recovered.blobs.get(INVOICE_SHA) == INVOICE_RAW
    assert recovered.settle_run_budget(attempt_id, bill) == accepted
    assert recovered.get_run_budget_account("shared")["exposure_units"] == "60"
    recovered_rows = rows(recovered.config.database)
    for table, values in before.items():
        assert recovered_rows[table][:len(values)] == values, table
    assert rows(sealed/"lattice.sqlite3")==before
    assert verify_snapshot_v5(sealed)["schema_version"]==17


@pytest.mark.oracle
def test_failed_native_migration_rolls_back_all_admitted_rows(sealed17,tmp_path,monkeypatch):
    config,project,sealed=sealed17
    destination=tmp_path/"failed-migration";destination.mkdir()
    shutil.copy2(sealed/"lattice.sqlite3",destination/"lattice.sqlite3")
    shutil.copytree(sealed/"blobs",destination/"blobs")
    target=replace(config,data_root=destination)
    before=rows(target.database)
    def fail_after_budget_ddl(self,conn):
        assert conn.execute("SELECT 1 FROM schema_migrations WHERE version=18").fetchone()
        assert conn.execute("SELECT 1 FROM run_budget_accounts LIMIT 1").fetchone() is None
        raise RuntimeError("planted interruption after schema18 changes")
    with monkeypatch.context() as patch:
        patch.setattr(LatticeStore,"_register_provider_profiles",fail_after_budget_ddl)
        with pytest.raises(RuntimeError,match="planted interruption"):
            LatticeStore(target)
    assert rows(target.database)==before
    assert not set(run_budget.TABLES).intersection(before)
    assert rows(sealed/"lattice.sqlite3")==before
    assert LatticeStore(target).get_project(project["project_id"])["title"]=="native pre-budget source"


@pytest.mark.contract
def test_older_runtime_refuses_schema18_without_changing_native_state(lattice_env,monkeypatch):
    config=lattice_env["config"];before=rows(config.database)
    with monkeypatch.context() as patch:
        patch.setattr(runtime,"SCHEMA_VERSION",17)
        with pytest.raises(OSError,match="newer"):
            LatticeStore(config)
    assert rows(config.database)==before
