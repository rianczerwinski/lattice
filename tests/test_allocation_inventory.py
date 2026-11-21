"""Prepared evidence: no installed closure or throughput claim.

Core truth is planted records checked through a fresh SQLite reader. Entry uses
real files, leases, ledgers and observed_operation, substituting only the
independent closure authority and platform resource acquisition.
"""
from lattice.file_birth import lstat as allocation_lstat

from contextlib import closing, contextmanager
import json
import os
from pathlib import Path
import sqlite3
import time
from types import SimpleNamespace

import pytest

from lattice.allocation_coverage import CoverageChanged, WriterCoverage
from lattice.allocation_inventory import Inventory, encoded
from lattice.backup_allocation import AllocationLedger, allocation, birth, observed_operation
from lattice.inventory_entry import Entry, setup
from lattice.repository_operation import operation
from lattice.snapshot_index import JobResources


@pytest.fixture
def store(tmp_path):
    repo, control = tmp_path/'repo', tmp_path/'control'
    repo.mkdir(); control.mkdir()
    with operation(repo) as lease, closing(WriterCoverage(repo,control,lease)) as coverage:
        inv=Inventory(coverage,{'domain':'planted-v1'},overhead=lambda: None)
        yield SimpleNamespace(repo=repo,control=control,lease=lease,wc=coverage,inv=inv)


def member(ino, amount=4096, *, recurring=0, kind='file'):
    return ('control',1,ino,'planted-birth',amount,kind,'[1,2,3,4]',recurring,0)


def begin(s):
    return s.inv.begin((s.repo,s.control),barrier_authority=lambda rows: True)


def reader(s):
    return closing(sqlite3.connect(s.wc.path.as_uri()+'?mode=ro',uri=True))


def test_atomic_pointer_alias_credit_and_old_pin(store):
    s=store; n=begin(s)
    a,b=s.control/'a',s.control/'alias'
    s.inv.page(n,[(a,member(10)),(b,member(10))],cursor='',key='one')
    with reader(s) as db:
        assert db.execute("SELECT v FROM inv_meta WHERE k='published'").fetchone()==('0',)
    s.inv.publish(n,complete=True)
    assert s.inv.generation(1)['totals']['control']==4096
    assert s.inv.inode(1,(1,10,'planted-birth'))==('control',4096)
    n=begin(s)
    s.inv.page(n,[(a,None),(b,member(10,8192))],cursor='',key='two')
    assert s.inv.member(1,a)[4]==4096
    assert s.inv.inode(1,(1,10,'planted-birth'))==('control',4096)
    s.inv.publish(n,complete=True)
    assert s.inv.member(2,a) is None
    assert s.inv.generation(2)['totals']['control']==8192


def test_interrupted_page_replay_and_fresh_reader(store):
    s=store; n=begin(s); records=[(s.control/'a',member(10))]
    s.inv.page(n,records,cursor='',key='page-a')
    # Reconstructing the component uses committed SQLite state, not a local
    # cursor or object cache. It models loss after shared commit/local ack.
    replacement=Inventory(s.wc,{'domain':'planted-v1'},overhead=lambda: None)
    assert replacement.begin((s.repo,s.control),barrier_authority=lambda rows: True)==n
    replacement.page(n,records,cursor='',key='page-a')
    with reader(s) as db:
        assert db.execute('SELECT refs,amount FROM inv_inodes').fetchall()==[(1,4096)]
        assert db.execute('SELECT count(*) FROM inv_pages').fetchone()==(1,)
    with pytest.raises(CoverageChanged,match='replay differs'):
        replacement.page(n,[(s.control/'a',member(10,8192))],cursor='',key='page-a')
    replacement.publish(n,complete=True)
    assert replacement.generation(n)['totals']['control']==4096


def test_reopen_overlap_cannot_clear_dirty(store):
    s=store; path=s.control/'history'
    owner=s.wc.begin('one','one',(path,),route='fixture')
    other=s.wc.begin('two','two',(path/'child',),route='fixture')
    owner=s.wc.closed(owner,closure_ref='planted-closure')
    other=s.wc.closed(other,closure_ref='planted-closure')
    n=begin(s)
    s.inv.page(n,[(path,member(10))],cursor='',key='one')
    s.wc.reopen(other)
    with pytest.raises(CoverageChanged):
        s.inv.publish(n,complete=True)
    with reader(s) as db:
        assert db.execute("SELECT v FROM inv_meta WHERE k='published'").fetchone()==('0',)
        assert dict(db.execute('SELECT token,state FROM wc_writers'))=={'one':'closed','two':'active'}


def test_legacy_crossing_and_missing_overhead_refuse(store):
    s=store
    with pytest.raises(CoverageChanged,match='overhead'):
        Inventory(s.wc,{},overhead=None)
    n=begin(s)
    s.wc.invalidate(s.control,key='uncovered-old-executable',reason='before effects')
    with pytest.raises(CoverageChanged):
        s.inv.publish(n,complete=True)
    with pytest.raises(CoverageChanged):
        s.inv.begin((s.repo,s.control),barrier_authority=lambda rows: False)


def test_bounded_reset_preserves_published_generation(store):
    s=store; n=begin(s)
    s.inv.page(n,[(s.control/'a',member(10))],cursor='',key='one')
    s.inv.publish(n,complete=True)
    n=begin(s)
    s.inv.page(n,[(s.control/'a',member(11,8192))],cursor='',key='two')
    s.wc.invalidate(s.control,key='gap',reason='planted invalidation')
    for _ in range(10):
        if s.inv.reset_step(n):
            break
    else:
        pytest.fail('bounded reset did not terminate')
    assert s.inv.published==1
    assert s.inv.member(1,s.control/'a')[2]==10
    assert s.inv.inode(1,(1,10,'planted-birth'))==('control',4096)
    assert s.inv.inode(1,(1,11,'planted-birth')) is None


@pytest.mark.parametrize('population',[32,8300])
def test_fixed_delta_sql_work_excludes_closed_population(store,population,tmp_path):
    s=store; n=begin(s); cursor=''
    for first in range(0,population,256):
        rows=[(s.control/f'history-{i:05d}',member(100+i,kind='directory')) for i in range(first,min(first+256,population))]
        cursor=s.inv.page(n,rows,cursor=cursor,key=str(first))
    s.inv.publish(n,complete=True)
    counts={'vm':0,'sql':0}
    def vm():
        counts['vm']+=100
        return 0
    s.wc.db.set_progress_handler(vm,100)
    s.wc.db.set_trace_callback(lambda sql: counts.__setitem__('sql',counts['sql']+1))
    try:
        assert s.inv.fences(1)==[]
        n=begin(s)
        s.inv.page(n,[(s.control/'delta',member(99999))],cursor='',key='delta')
        s.inv.publish(n,complete=True)
        assert s.inv.inode(1,(1,100,'planted-birth'))==('control',4096)
    finally:
        s.wc.db.set_progress_handler(None,0)
        s.wc.db.set_trace_callback(None)
    (tmp_path/'sql-work.json').write_text(json.dumps(counts))
    assert counts['sql']<150
    assert counts['vm']<15000


class Resources(JobResources):
    """Resource acquisition double, not policy or installed conformance."""
    def poll(self,*args,**kwargs):
        return None
    def sample(self):
        self.observed_start=self.last_sample=time.monotonic()
        self.anonymous_bytes=self.anonymous_allocated_bytes=0
        self.anonymous_error=None; self.anonymous_allocations={}
        return 0


@pytest.fixture
def entry_world(tmp_path,monkeypatch):
    repo,control,jobs=(tmp_path/name for name in ('repo','control','jobs'))
    for path in (repo,control,jobs): path.mkdir()
    history=control/'closed-history'; history.mkdir()
    class Qualifier:
        def __init__(self,ledger,request,attempt,worker_fd,*,role):
            self.ledger=ledger; self.home=Path(attempt).parent.parent
            self.source_sha='planted-source'; self.domain={'repository':str(repo),'control':str(control)}
            self.admission={'inventory':{'contract_version':'LatticeAllocationInventory/1.0',
                'mutation_boundary':'all-supported-writers-before-effect'}}
        def close_readers(self):
            pass
        def closed_scope(self,path,lease):
            return {'scope':str(path),'closure':'planted independently closed fixture'}
        def validate(self,binding,lease):
            return True
    monkeypatch.setattr('lattice.installed_accounting.InstalledQualifier',Qualifier)
    @contextmanager
    def installed(ledger):
        entry=ledger.inventory_entry
        entry.certify_history(history,entry.qualifier.closed_scope(history,ledger.lease))
        from lattice.allocation_retirement import route_coverage
        with route_coverage(entry.coverage): yield
    @contextmanager
    def job(ordinal):
        jobid=f'{ordinal:032x}'; home=jobs/jobid
        attempt=home/'attempts'/'attempt'; attempt.mkdir(parents=True,exist_ok=True)
        request={'job_id':jobid}
        resources=Resources(directory=attempt,max_spool_bytes=64*1024**2)
        with operation(repo) as lease, observed_operation(repo,control,lease,
                execution='capture-'+jobid,resources=resources,outputs=(home,),
                inventory_setup=setup(request,attempt,0,'supervisor'),installed_setup=installed) as ledger:
            yield ledger
    yield SimpleNamespace(repo=repo,control=control,jobs=jobs,history=history,job=job)


@pytest.mark.parametrize('population',[8,64,8300])
def test_repeat_actual_entry_skips_closed_files(entry_world,monkeypatch,population,tmp_path):
    w=entry_world
    for i in range(population): (w.history/f'{i:04d}').write_bytes(b'x')
    with w.job(1) as ledger:
        assert ledger.get('inventory-promotion')=='published'
        first=ledger.inventory_entry.number
    visits=[]; stats=[]; original_stat=Path.lstat
    def observed_stat(path,*args,**kwargs):
        if path.is_relative_to(w.history) and path!=w.history:
            stats.append(str(path))
        return original_stat(path,*args,**kwargs)
    monkeypatch.setattr(Path,'lstat',observed_stat)
    original=os.scandir
    def scandir(path):
        if not isinstance(path,int) and Path(path).is_relative_to(w.history):
            visits.append(str(path))
        return original(path)
    original_page=AllocationLedger._page
    def page(ledger,row,**kwargs):
        assert not Path(row[0]).is_relative_to(w.history),'historical entry traversal'
        return original_page(ledger,row,**kwargs)
    monkeypatch.setattr(os,'scandir',scandir)
    monkeypatch.setattr(AllocationLedger,'_page',page)
    with w.job(2) as ledger:
        assert ledger.inventory_entry.number==first+1
        assert ledger.db.execute('SELECT 1 FROM files WHERE path>? AND path<? LIMIT 1',
            (str(w.history)+'/',str(w.history)+'0')).fetchone() is None
        value=ledger.sample(resources=ledger.resources)
        assert value['state']=='complete'
        (tmp_path/'filesystem-work.json').write_text(json.dumps(ledger.sampling_work))
        assert ledger.sampling_work['consumed']<256
        assert visits==[] and stats==[]


def test_same_job_original_pin_and_highwater(entry_world):
    w=entry_world; retained=w.history/'retained'; retained.write_bytes(b'x'*4096)
    with w.job(1) as ledger:
        pin=ledger.get('inventory-pin'); baseline=ledger.baseline
        ledger.record_anonymous({(999,123,'planted'):32768})
        ledger._flush(); ledger.db.commit()
    with w.job(2) as advanced:
        assert int(advanced.get('inventory-pin'))>int(pin)
    with w.job(1) as ledger:
        assert ledger.get('inventory-pin')==pin and ledger.baseline==baseline
        assert ledger.db.execute('SELECT amount FROM growth WHERE dev=999 AND ino=123').fetchone()==(32768,)


def test_shared_overhead_is_local_and_closed_reopen_refuses(entry_world):
    w=entry_world
    with w.job(1) as ledger:
        entry=ledger.inventory_entry
        row=ledger.db.execute('SELECT base,amount FROM files WHERE path=?',(str(entry.coverage.path),)).fetchone()
        assert row is not None and row[0]==0 and row[1]>0
        info=allocation_lstat(entry.coverage.path)
        assert entry.inventory.inode(entry.number,(info.st_dev,info.st_ino,birth(info))) is None
        with pytest.raises(CoverageChanged,match='closed shared history reopened'):
            entry.coverage.begin('unexpected','unexpected',(w.history/'new',),route='fixture')


def test_actual_entry_does_not_accept_legacy_crossing(entry_world):
    w=entry_world
    with pytest.raises(CoverageChanged,match='legacy crossing'):
        with w.job(1) as ledger:
            ledger.inventory_entry.coverage.invalidate(w.control,key='legacy',reason='before effect')


def test_managed_worker_options_include_actual_entry():
    from lattice.installed_accounting import worker_options
    options=worker_options({},Path('/fixture/attempts/attempt'),0,role='supervisor',managed=True)
    assert callable(options['inventory_setup'])
    assert callable(options['installed_setup'])


def test_incomplete_promotion_retains_dirty_and_pointer(store):
    s=store; path=s.control/'retained'
    r=s.wc.begin('owner','owner',(path,),route='fixture')
    s.wc.closed(r,closure_ref='planted-closure')
    n=begin(s)
    s.inv.page(n,[(path,member(50))],cursor='',key='one')
    with pytest.raises(CoverageChanged,match='complete reconciliation'):
        s.inv.publish(n,complete=False)
    with reader(s) as db:
        assert db.execute("SELECT v FROM inv_meta WHERE k='published'").fetchone()==('0',)
        assert db.execute("SELECT state FROM wc_writers WHERE token='owner'").fetchone()==('closed',)


def test_actual_entry_replays_committed_unacknowledged_page(entry_world,monkeypatch):
    w=entry_world; (w.history/'retained').write_bytes(b'x')
    original=Inventory.page; cut=[]
    def page(self,*args,**kwargs):
        result=original(self,*args,**kwargs)
        if not cut:
            cut.append(True)
            raise OSError('planted loss after shared commit')
        return result
    monkeypatch.setattr(Inventory,'page',page)
    with pytest.raises(OSError,match='planted loss'):
        with w.job(1):
            pytest.fail('payload admitted before promotion recovery')
    monkeypatch.setattr(Inventory,'page',original)
    with w.job(1) as ledger:
        assert ledger.get('inventory-promotion')=='published'
        assert ledger.get('inventory-dispatch') is None
        assert ledger.sample(resources=ledger.resources)['state']=='complete'


def test_other_connection_reopen_invalidates_current_pin(entry_world):
    w=entry_world
    with pytest.raises(CoverageChanged,match='closed shared history reopened'):
        with w.job(1) as ledger:
            with closing(WriterCoverage(w.repo,w.control,ledger.lease)) as independent:
                independent.begin('independent','reopened',(w.history/'new',),route='fixture')
            ledger.sample(resources=ledger.resources)


def test_replay_after_invalidation_is_not_fresh(store):
    s=store; n=begin(s); records=[(s.control/'a',member(1))]
    s.inv.page(n,records,cursor='',key='one')
    s.wc.invalidate(s.control,key='late-crossing',reason='planted invalidation')
    with pytest.raises(CoverageChanged):
        s.inv.page(n,records,cursor='',key='one')
