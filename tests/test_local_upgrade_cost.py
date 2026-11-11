"""Owned SQLite fixtures; no installer/native/service execution."""
from contextlib import closing
import hashlib
import json
import sqlite3
import time
from pathlib import Path

import pytest
from lattice import LatticeStore, LatticeConfig
from lattice.contracts import ProjectCreate
from lattice.migration_permit import PreparationLimits, PreparationDeferred, preparation_scope
from ops import install as i
from ops import installer_local_rollback as local

@pytest.fixture
def image(tmp_path, monkeypatch):
    store = LatticeStore(LatticeConfig(data_root=tmp_path/'data', axisvi_root=None))
    store.create_project(ProjectCreate(title='preserve this exact value'))
    target = tmp_path/'target'; target.mkdir(); (target/'runtime.json').write_text('{}')
    monkeypatch.setattr(i, 'DEFAULT_DATA_ROOT', store.config.data_root)
    home = tmp_path/'image'
    local.capture(i, home, target)
    return store, home, target


def test_unchanged_image_uses_physical_order_without_key_lookups(image, monkeypatch):
    store, home, _ = image
    queries=[]
    connect = sqlite3.connect
    def observed(*a, **kw):
        db=connect(*a, **kw); db.set_trace_callback(queries.append); return db
    monkeypatch.setattr(sqlite3, 'connect', observed)
    local.compare(i,home,migrated=False)
    assert any('SELECT * FROM "projects" ORDER BY _rowid_' in q for q in queries)
    assert not any(q == 'SELECT * FROM "projects" ORDER BY "project_id"' for q in queries)
    assert json.loads((home/'status.json').read_bytes())['phase']=='comparison-complete'
    assert any('LEFT JOIN events' in q for q in queries), 'chain oracle must still run'
    assert any('MAX(seq)' in q for q in queries), 'current-view oracle must still run'
    assert 'PRAGMA foreign_key_check' in queries


@pytest.mark.parametrize('fault', ['changed','missing','extra','bad_chain','bad_view','schema','sequence'])
def test_real_comparison_rejects_changed_state(image, fault):
    store, home, _=image
    with store._connect() as db:
        if fault=='changed': db.execute("UPDATE projects SET title='different'")
        if fault=='missing': db.execute('DELETE FROM projects')
        if fault=='extra': db.execute("INSERT INTO projects VALUES('extra','extra','purpose','now','now')")
        if fault=='bad_chain':
            trigger=db.execute("SELECT sql FROM sqlite_schema WHERE name='append_integrity_no_update'").fetchone()[0]
            db.execute('DROP TRIGGER append_integrity_no_update')
            db.execute("UPDATE append_integrity SET entry_sha256=? WHERE seq=1",('f'*64,))
            db.execute(trigger)
        if fault=='bad_view':
            trigger=db.execute("SELECT sql FROM sqlite_schema WHERE name='ledger_projects_update'").fetchone()[0]
            db.execute('DROP TRIGGER ledger_projects_update')
            db.execute("UPDATE projects SET title='untracked'")
            db.execute(trigger)
        if fault=='schema': db.execute('CREATE TABLE unexpected(x)')
        if fault=='sequence': db.execute("UPDATE sqlite_sequence SET seq=seq+1 WHERE name='events'")
        if fault in ('bad_chain','bad_view'):
            # Both images agree exactly: only independent semantic validation
            # can reject this planted corruption, not the row comparator.
            with closing(sqlite3.connect(home/'lattice.sqlite3')) as sealed:
                db.backup(sealed)
            snapshot=json.loads((home/'snapshot.json').read_bytes())
            snapshot['image_sha256']=hashlib.sha256((home/'lattice.sqlite3').read_bytes()).hexdigest()
            (home/'snapshot.json').write_text(json.dumps(snapshot))
    with pytest.raises((OSError,i.RollbackSnapshotStale)):
        local.compare(i,home,migrated=False)


def test_logically_equal_reordering_falls_back_and_does_not_weaken_rows(tmp_path):
    with closing(sqlite3.connect(tmp_path/'old')) as old, closing(sqlite3.connect(tmp_path/'new')) as new:
        for db in (old,new): db.executescript('CREATE TABLE items(k TEXT PRIMARY KEY,payload TEXT)')
        old.executemany('INSERT INTO items VALUES(?,?)',[('z','last'),('a','first')])
        new.executemany('INSERT INTO items VALUES(?,?)',[('a','first'),('z','last')])
        assert local._rows_equal(old,new,'items','"k"',lambda:None)
        new.execute("UPDATE items SET payload='bad' WHERE k='z'")
        assert not local._rows_equal(old,new,'items','"k"',lambda:None)


def test_allowed_suffix_and_exact_profile_exclusion(tmp_path):
    with closing(sqlite3.connect(tmp_path/'old')) as old, closing(sqlite3.connect(tmp_path/'new')) as new:
        for db in (old,new):
            db.row_factory=sqlite3.Row
            db.executescript('CREATE TABLE events(seq INTEGER PRIMARY KEY,payload TEXT); CREATE TABLE provider_profiles(profile_id TEXT PRIMARY KEY,payload TEXT); INSERT INTO events VALUES(1,"old"); INSERT INTO provider_profiles VALUES("old","exact")')
        new.execute('INSERT INTO events VALUES(2,"permitted suffix")')
        new.execute('INSERT INTO provider_profiles VALUES("addition","new")')
        assert local._rows_equal(old,new,'events','"seq"',lambda:None,head=('seq',1))
        assert local._rows_equal(old,new,'provider_profiles','"profile_id"',lambda:None,excluded={'addition'})
        assert not local._rows_equal(old,new,'provider_profiles','"profile_id"',lambda:None)
        new.execute('UPDATE events SET payload="corrupt" WHERE seq=1')
        assert not local._rows_equal(old,new,'events','"seq"',lambda:None,head=('seq',1))


def test_expired_outer_allowance_refuses_inside_capture(image, tmp_path):
    _, _, target=image
    returned=False
    with pytest.raises(PreparationDeferred):
        with preparation_scope(PreparationLimits(seconds=.02)):
            time.sleep(.03)
            local.capture(i,tmp_path/'expired',target)
            returned=True
    assert not returned, 'capture must not get a fresh allowance and finish before outer refusal'
    assert not (tmp_path/'expired/capture-ready.json').exists()


def test_expired_outer_allowance_refuses_inside_compare(image):
    _, home, _=image
    returned=False
    with pytest.raises(PreparationDeferred):
        with preparation_scope(PreparationLimits(seconds=.02)):
            time.sleep(.03)
            local.compare(i,home,migrated=False)
            returned=True
    assert not returned, 'compare must refuse before completed work is discarded at scope close'


def test_sql_and_python_work_both_consume_deadline():
    with closing(sqlite3.connect(':memory:')) as db:
        with pytest.raises(PreparationDeferred):
            with preparation_scope(PreparationLimits(seconds=.02)):
                with local._bounded_reads(db) as check:
                    time.sleep(.03); check()
        with pytest.raises(PreparationDeferred):
            with preparation_scope(PreparationLimits(seconds=.005)):
                with local._bounded_reads(db):
                    db.execute('WITH RECURSIVE n(x) AS (SELECT 0 UNION ALL SELECT x+1 FROM n WHERE x<10000000) SELECT sum(x) FROM n').fetchone()
        with local._bounded_reads(db):
            with pytest.raises(sqlite3.OperationalError,match='no such table'):
                db.execute('SELECT * FROM missing')
            assert db.execute('PRAGMA cache_size').fetchone()[0]==-2048


def test_reader_cannot_renew_expired_parent_allowance():
    returned=False
    with closing(sqlite3.connect(':memory:')) as db:
        with pytest.raises(PreparationDeferred):
            with preparation_scope(PreparationLimits(seconds=.02)):
                time.sleep(.03)
                with local._bounded_reads(db):
                    db.execute('SELECT 1').fetchone()
                returned=True
        assert not returned, 'only the outer close noticed expiry; reader renewed its budget'


def test_copy_progress_is_bounded_without_losing_seal(image, tmp_path, monkeypatch):
    _, _, target=image
    phases=[]
    original=local.status
    def observed(i,home,phase,**kw):
        phases.append((phase,kw)); original(i,home,phase,**kw)
    monkeypatch.setattr(local,'status',observed)
    connect=sqlite3.connect
    class Source(sqlite3.Connection):
        def backup(self,destination,**kw):
            for index in range(1000): kw['progress'](0,1000-index,1001)
            return super().backup(destination,**kw)
    def connected(*a,**kw):
        if '?mode=ro' in str(a[0]) and 'immutable' not in str(a[0]): kw['factory']=Source
        return connect(*a,**kw)
    monkeypatch.setattr(sqlite3,'connect',connected)
    home=tmp_path/'coalesced'
    local.capture(i,home,target)
    updates=[v for name,v in phases if name=='copying-local-database' and 'pages_complete' in v]
    assert len(updates)<=3, 'reporting must not fsync once per backup callback'
    assert updates[-1]['pages_complete']==updates[-1]['pages_total']
    ready=json.loads((home/'capture-ready.json').read_bytes())
    assert hashlib.sha256((home/'lattice.sqlite3').read_bytes()).hexdigest()==ready['snapshot']['image_sha256']
    assert phases[-1][0]=='local-image-complete'


@pytest.mark.parametrize('extra_event', [False, True])
def test_complete_post_reopen_oracle_keeps_exact_suffix_boundary(image, extra_event):
    from lattice.restricted_upgrade import reopen
    store, home, _=image
    with store._connect() as db:
        db.execute('BEGIN IMMEDIATE')
        reopen(store,db)
        db.commit()
        if extra_event:
            store._record_open_contract(db,migration_authorized=True)
    if extra_event:
        with pytest.raises(i.RollbackSnapshotStale, match='unexpected additions'):
            local.compare(i,home,migrated=True)
    else:
        local.compare(i,home,migrated=True)
