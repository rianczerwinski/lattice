"""Verification membership has no auxiliary spool; resource faults stay distinct."""
from contextlib import closing
from dataclasses import replace
import os
from pathlib import Path
import sqlite3

import pytest

from lattice import migration_permit as mp
from ops import install


def captured(tmp_path):
    root = tmp_path/'source'
    root.mkdir()
    with sqlite3.connect(root/'lattice.sqlite3') as db:
        for name,key in [('events','seq'),('ledger_changes','seq'),('append_integrity','seq'),('schema_migrations','version'),('payloads','id')]:
            db.execute(f'CREATE TABLE {name}({key} INTEGER PRIMARY KEY,value TEXT)')
        db.execute('CREATE TRIGGER ledger_payloads_insert AFTER INSERT ON payloads BEGIN SELECT 1; END')
        db.execute("INSERT INTO payloads VALUES(1,'original')")
    (root/'blobs/nested').mkdir(parents=True)
    (root/'model-runs/run').mkdir(parents=True)
    (root/'operator-token').write_bytes(b'token')
    (root/'blobs/nested/one').write_bytes(b'one')
    os.link(root/'blobs/nested/one',root/'model-runs/run/hardlink')
    limits = mp.PreparationLimits(spool_bytes=1024*1024)
    inputs = install.QualifiedInputs(limits=limits,home=tmp_path/'inventory')
    inputs.tree(root/'blobs')
    proof = mp.Preservation(tmp_path/'proof/originals.sqlite3',limits=limits,budget=inputs.budget)
    try:
        proof.capture(root)
    finally:
        inputs.close()
    return root,proof


def test_verification_at_aggregate_boundary_creates_no_extra_spool(tmp_path,monkeypatch,record_property):
    root,proof = captured(tmp_path)
    # Independent filesystem sum fixes the allowance at actual registered bytes.
    sizes = {str(p)+s: Path(str(p)+s).stat().st_size for p in proof.budget.paths
             for s in ('','-journal','-wal','-shm') if Path(str(p)+s).exists()}
    proof.limits = proof.budget.limits = replace(proof.limits,spool_bytes=sum(sizes.values()))
    real_connect = sqlite3.connect
    allocations = []
    opened = []
    def connect(*args,**kwargs):
        db = real_connect(*args,**kwargs)
        opened.append(str(args[0]))
        def authorize(action,arg1,arg2,database,trigger):
            if action in (sqlite3.SQLITE_CREATE_TEMP_TABLE,sqlite3.SQLITE_CREATE_TEMP_INDEX):
                allocations.append((action,arg1,database))
            return sqlite3.SQLITE_OK
        db.set_authorizer(authorize)
        return db
    monkeypatch.setattr(mp.sqlite3,'connect',connect)
    proof.verify(root,catalog={})
    assert allocations == [], 'verification allocated an unregistered SQLite TEMP object'
    assert len(opened) == 2, 'verification opened auxiliary SQLite storage'
    assert all(Path(p).stat().st_size == size for p,size in sizes.items())
    assert proof.phase == 'canonical-preservation-verified'
    record_property('aggregate_boundary_bytes',proof.limits.spool_bytes)
    record_property('sqlite_temp_allocations',len(allocations))


@pytest.mark.parametrize('change',['missing','added','replacement','duplicate'])
def test_verification_exact_membership(tmp_path,monkeypatch,change):
    root,proof = captured(tmp_path)
    paths = list(mp.files(root))
    assert len(paths) == len(set(paths)) == 3
    if change in ('missing','replacement'):
        (root/'blobs/nested/one').rename(tmp_path/'retained-original')
    if change in ('added','replacement'):
        (root/'blobs/nested/new').write_bytes(b'one')
    if change == 'duplicate':
        # Fault injection violates the traversal guarantee; excess count refuses.
        real_files = mp.files
        def duplicate(r):
            yield from real_files(r)
            yield paths[0]
        monkeypatch.setattr(mp,'files',duplicate)
    with pytest.raises(OSError,match='immutable'):
        proof.verify(root,catalog={})


def test_verification_sqlite_interrupt_translated(tmp_path,monkeypatch):
    root,proof = captured(tmp_path)
    real_open = proof.open
    def interrupted(**kwargs):
        db = real_open(**kwargs)
        db.set_progress_handler(lambda: 1,1)
        return db
    monkeypatch.setattr(proof,'open',interrupted)
    with pytest.raises(mp.PreparationDeferred,match='SQLite resource') as caught:
        proof.verify(root,catalog={})
    assert caught.value.__cause__.sqlite_errorcode == sqlite3.SQLITE_INTERRUPT
    assert proof.phase != 'canonical-preservation-verified'


def test_verification_sqlite_full_translated(tmp_path,monkeypatch):
    root,proof = captured(tmp_path)
    with closing(sqlite3.connect(':memory:')) as db:
        db.execute('PRAGMA max_page_count=1')
        with pytest.raises(sqlite3.OperationalError) as full:
            db.execute('CREATE TABLE exceeds_limit(value BLOB)')
    assert full.value.sqlite_errorcode == sqlite3.SQLITE_FULL
    def exhausted(**kwargs):
        raise full.value
    monkeypatch.setattr(proof,'open',exhausted)
    with pytest.raises(mp.PreparationDeferred,match='SQLite resource') as caught:
        proof.verify(root,catalog={})
    assert caught.value.__cause__ is full.value


def test_verification_corrupt_spool_is_not_deferral(tmp_path):
    root,proof = captured(tmp_path)
    proof.path.write_bytes(b'not a SQLite database')
    with pytest.raises(sqlite3.DatabaseError) as caught:
        proof.verify(root,catalog={})
    assert not isinstance(caught.value,mp.PreparationDeferred)
    assert caught.value.sqlite_errorcode == sqlite3.SQLITE_NOTADB
