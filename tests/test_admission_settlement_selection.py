"""Indexed settlement cost and interruption checks; no native I/O or deletion."""
import json
from pathlib import Path
import sqlite3

import pytest

from lattice import payload_scratch as payload, snapshot_repository as native
from lattice.canonical import canonical_bytes
from lattice.snapshot_index import SnapshotCancelled, SnapshotResourceRefusal
from test_batch_payload_lifetime import fixture
from test_payload_lifecycle import sandbox, no_deletion


def pending(owner, unit='pending'):
    key = 'batch-'+native.sha(unit.encode())
    binding = {'repository_id':'1'*64, 'unit':unit, 'intent_sha256':key[6:]}
    owner.db.execute('INSERT INTO scopes(id,binding,settlement_active) VALUES(?,?,1)', (key,canonical_bytes(binding)))
    owner.db.commit()
    return key


def test_history_scale_selects_only_active_with_bounded_visits(fixture, monkeypatch):
    repo, lease, owner, files, calls, _ = fixture
    # Both retired and failed historical evidence are retained, not polled.
    history = [('batch-'+f'{i:064x}',canonical_bytes({'historical':i}),b'{}' if i%2 else None,0) for i in range(10000)]
    owner.db.executemany('INSERT INTO scopes(id,binding,authority,settlement_active) VALUES(?,?,?,?)', history)
    owner.db.commit()
    connect = sqlite3.connect
    counts = {'instructions':0,'selections':0,'initializations':0}
    class Measured(sqlite3.Connection):
        def execute(self, sql, parameters=()):
            selecting = sql.lstrip().startswith('SELECT id,binding FROM scopes')
            def visit():
                counts['instructions'] += 1
                return 0
            self.set_progress_handler(visit if selecting else None, 1)
            if selecting:
                counts['selections'] += 1
            return super().execute(sql, parameters)
    initialize = payload.PayloadScratch.__init__
    def observed(self,*args,**kw):
        counts['initializations'] += 1
        return initialize(self,*args,**kw)
    monkeypatch.setattr(sqlite3,'connect',lambda *a,**kw:connect(*a,**kw,factory=Measured))
    monkeypatch.setattr(payload.PayloadScratch,'__init__',observed)
    # 1,000 admissions each have a before/after selection. No historical scope
    # initialization or row-dependent selection cost is permitted.
    for _ in range(2000):
        repo._settle_admission_payloads()
    assert counts['selections'] == 2000
    assert counts['initializations'] == 0
    assert counts['instructions'] < 2000*50, counts
    key = pending(owner)
    repo._settle_admission_payloads()
    assert counts['initializations'] == 1
    assert owner.db.execute('SELECT settlement_active FROM scopes WHERE id=?',(key,)).fetchone() == (0,)
    assert owner.db.execute("SELECT id,binding,authority,settlement_active FROM scopes WHERE id GLOB 'batch-*' AND id<? ORDER BY id",('batch-'+f'{10000:064x}',)).fetchall() == history
    plan = owner.db.execute('EXPLAIN QUERY PLAN '+payload.ACTIVE_ADMISSION).fetchall()
    assert any('active_admission_payloads' in row[3] for row in plan)
    (repo.control/'selection-cost.json').write_text(json.dumps({'history_rows':len(history),'counts':counts,'plan':plan},indent=2)+'\n')
    assert calls == []


@pytest.mark.parametrize('boundary',['entry','selection','initialization','skip'])
@pytest.mark.parametrize('reason',['cancel','deadline'])
def test_budget_checked_before_selection_initialization_and_skip(fixture,monkeypatch,boundary,reason):
    repo, lease, owner, files, calls, _ = fixture
    key=pending(owner)
    triggered = boundary == 'entry'
    observations={'selections':0,'initializations':0}
    real_prepare=payload.prepare_settlement_index
    def prepare(db,check=None):
        nonlocal triggered
        real_prepare(db,check)
        if boundary=='selection':triggered=True
    monkeypatch.setattr(payload,'prepare_settlement_index',prepare)
    connect=sqlite3.connect
    class Observed(sqlite3.Connection):
        def execute(self,sql,parameters=()):
            nonlocal triggered
            result=super().execute(sql,parameters)
            if sql == payload.ACTIVE_ADMISSION:
                observations['selections']+=1
                if boundary=='initialization':triggered=True
            return result
    monkeypatch.setattr(sqlite3,'connect',lambda *a,**kw:connect(*a,**kw,factory=Observed))
    initialize=payload.PayloadScratch.__init__
    def observed(self,*a,**kw):
        observations['initializations']+=1
        return initialize(self,*a,**kw)
    monkeypatch.setattr(payload.PayloadScratch,'__init__',observed)
    exists=Path.exists
    def receipt_exists(path):
        nonlocal triggered
        result=exists(path)
        if path.name=='receipt.json' and boundary=='skip':triggered=True
        return result
    monkeypatch.setattr(Path,'exists',receipt_exists)
    ticks=0
    def clock():
        nonlocal ticks
        ticks+=1
        return 1000 if triggered and ticks>1 else 0
    if reason=='cancel':
        repo.cancel=lambda:triggered
    else:
        monkeypatch.setattr(native.time,'monotonic',clock)
    error=SnapshotCancelled if reason=='cancel' else SnapshotResourceRefusal
    with pytest.raises(error,match='admission payload retirement'):
        repo._settle_admission_payloads()
    assert observations['selections']==(0 if boundary in ('entry','selection') else 1)
    assert observations['initializations']==(1 if boundary=='skip' else 0)
    assert owner.db.execute('SELECT settlement_active FROM scopes WHERE id=?',(key,)).fetchone()==(1,)
    assert calls==[]


def test_skipped_pre_receipt_work_rearms_before_receipt_and_recovers_ack_loss(fixture,monkeypatch):
    repo, lease, owner, files, calls, _ = fixture
    atomic=native.atomic
    def interrupted(path,value):
        if path.name=='receipt.json':
            row=owner.db.execute("SELECT settlement_active,authority FROM scopes WHERE id LIKE 'batch-%'").fetchone()
            assert row==(1,None), 'reconciliation must be durable BEFORE receipt publication'
            raise InterruptedError('before receipt')
        return atomic(path,value)
    with monkeypatch.context() as fault:
        fault.setattr(native,'atomic',interrupted)
        with pytest.raises(InterruptedError,match='before receipt'):
            repo.admit('rearm',files,operation_lease=lease)
    repo._settle_admission_payloads()
    assert owner.db.execute("SELECT settlement_active FROM scopes WHERE id LIKE 'batch-%'").fetchone()==(0,)
    def acknowledged(path,value):
        if path.name=='receipt.json':
            assert owner.db.execute("SELECT settlement_active FROM scopes WHERE id LIKE 'batch-%'").fetchone()==(1,)
            atomic(path,value)
            raise InterruptedError('receipt durable, acknowledgment lost')
        return atomic(path,value)
    with monkeypatch.context() as fault:
        fault.setattr(native,'atomic',acknowledged)
        with pytest.raises(InterruptedError,match='acknowledgment lost'):
            repo.admit('rearm',files,operation_lease=lease)
    before=(repo.uploads,repo.reads)
    repo._settle_admission_payloads()
    assert calls and (repo.uploads,repo.reads)==before
    assert owner.db.execute("SELECT settlement_active FROM scopes WHERE id LIKE 'batch-%'").fetchone()==(0,)
    assert repo.admit('rearm',files,operation_lease=lease)==native.document(repo.control/'batch-rearm/receipt.json')
    assert (repo.uploads,repo.reads)==before


def test_existing_catalog_upgrade_retains_rows_and_resumes(fixture,monkeypatch):
    repo, lease, owner, files, calls, _ = fixture
    # An independently created old-schema catalog is upgraded in place.
    path=repo.control/'old-schema.sqlite3'
    with sqlite3.connect(path) as db:
        db.execute('CREATE TABLE scopes(id TEXT PRIMARY KEY,binding BLOB NOT NULL,authority BLOB)')
        rows=[('batch-'+f'{i:064x}',canonical_bytes({'unit':str(i)}),None) for i in range(10000)]
        db.executemany('INSERT INTO scopes VALUES(?,?,?)',rows)
        db.commit()
        checks=0
        def cancel_index():
            nonlocal checks
            checks+=1
            if checks>=4:raise SnapshotCancelled('index interrupted')
        with pytest.raises(SnapshotCancelled,match='index interrupted'):
            payload.prepare_settlement_index(db,cancel_index)
        payload.prepare_settlement_index(db)
        assert db.execute('SELECT id,binding,authority FROM scopes ORDER BY id').fetchall()==rows
        assert db.execute('SELECT sum(settlement_active) FROM scopes').fetchone()==(10000,)
        assert db.execute(payload.ACTIVE_ADMISSION).fetchone()==rows[0][:2]
    assert calls==[]


def test_unreceipted_selection_progress_survives_cancellation(fixture,monkeypatch):
    repo, lease, owner, files, calls, _ = fixture
    keys=[pending(owner, 'pending'+str(i)) for i in range(4)]
    initialize=payload.PayloadScratch.__init__
    visits=[]
    def observed(self,*a,**kw):
        visits.append(a[2])
        return initialize(self,*a,**kw)
    monkeypatch.setattr(payload.PayloadScratch,'__init__',observed)
    repo.cancel=lambda:len(visits)==2
    with pytest.raises(SnapshotCancelled):repo._settle_admission_payloads()
    assert visits==sorted(keys)[:2]
    assert owner.db.execute('SELECT settlement_active FROM scopes WHERE id=?',(visits[0],)).fetchone()==(0,)
    assert owner.db.execute('SELECT settlement_active FROM scopes WHERE id=?',(visits[1],)).fetchone()==(1,)
    repo.cancel=None
    repo._settle_admission_payloads()
    assert visits==sorted(keys)[:2]+sorted(keys)[1:]
    assert owner.db.execute("SELECT count(*) FROM scopes WHERE id GLOB 'batch-*'").fetchone()==(4,)
    assert owner.db.execute(payload.ACTIVE_ADMISSION).fetchone() is None
    assert calls==[]


def test_active_frontier_selection_is_bounded_before_initialization(fixture,monkeypatch):
    repo, lease, owner, files, calls, _ = fixture
    rows=[('batch-'+f'{i:064x}',canonical_bytes({'repository_id':repo.repository_id,'unit':str(i)})) for i in range(10000)]
    owner.db.executemany('INSERT INTO scopes(id,binding,settlement_active) VALUES(?,?,1)',rows)
    owner.db.commit()
    connect=sqlite3.connect
    counts={'instructions':0,'selections':0}
    class Measured(sqlite3.Connection):
        def execute(self,sql,parameters=()):
            selecting=sql.lstrip().startswith('SELECT id,binding FROM scopes')
            def visit():
                counts['instructions']+=1
                return 0
            self.set_progress_handler(visit if selecting else None,1)
            if selecting:counts['selections']+=1
            return super().execute(sql,parameters)
    monkeypatch.setattr(sqlite3,'connect',lambda *a,**kw:connect(*a,**kw,factory=Measured))
    monkeypatch.setattr(payload.PayloadScratch,'__init__',lambda *a,**kw:pytest.fail('cancelled before initialization'))
    repo.cancel=lambda:counts['selections']>0
    with pytest.raises(SnapshotCancelled):repo._settle_admission_payloads()
    assert counts['selections']==1 and counts['instructions']<50, counts
    assert owner.db.execute('SELECT sum(settlement_active) FROM scopes').fetchone()==(10000,)
    assert calls==[]


@pytest.mark.parametrize('boundary',['cancel-after-retirement','final-status'])
def test_completion_ack_loss_stays_active_until_status_reconciles(fixture,monkeypatch,boundary):
    repo, lease, owner, files, calls, _ = fixture
    retired=payload.PayloadScratch.retire
    atomic=native.atomic
    stopped=False
    def finished(self,**kw):
        nonlocal stopped
        result=retired(self,**kw)
        if boundary=='cancel-after-retirement':stopped=True
        return result
    status_writes=0
    def status(path,value):
        nonlocal stopped,status_writes
        if path.name=='admission-retirement.json':status_writes+=1
        if boundary=='final-status' and status_writes==2 and not stopped:
            stopped=True
            raise InterruptedError('status acknowledgment lost')
        return atomic(path,value)
    with monkeypatch.context() as fault:
        fault.setattr(payload.PayloadScratch,'retire',finished)
        fault.setattr(native,'atomic',status)
        repo.cancel=lambda:boundary=='cancel-after-retirement' and stopped
        with pytest.raises((SnapshotCancelled,InterruptedError)):
            repo.admit('completion',files,operation_lease=lease)
    assert calls
    before=(repo.uploads,repo.reads,len(calls))
    assert owner.db.execute("SELECT settlement_active FROM scopes WHERE id GLOB 'batch-*'").fetchone()==(1,)
    repo.cancel=None
    repo._settle_admission_payloads()
    assert (repo.uploads,repo.reads,len(calls))==before
    assert owner.db.execute("SELECT settlement_active FROM scopes WHERE id GLOB 'batch-*'").fetchone()==(0,)
    progress=native.document(repo.control/'admission-retirement.json')
    assert progress['state']=='retired' and progress['error'] is None
