"""Managed completion authority, original clocks and durable adoption.

Owner-loss exceptions model interrupted Python ownership, not killed processes.
The durability image advances only after its barrier returns; it does not model
kernel or drive cache guarantees.
"""
from contextvars import Context
import json
import os
from types import SimpleNamespace

import pytest
from lattice import backup_finalization as z, backup_repository as r
from lattice import backup_worker as w, finalization_tail as t
from lattice.native_settlement import source
from lifecycle_support import normal, f, no_execution, finish, disposal, write

pytestmark = pytest.mark.regression


def completing(tail):
    return (tail is not None and tail.path.name=='finalizer-tail.bin'
        and tail.body['phase']=='commit-pending'
        and (tail.body.get('result') or {}).get('success_published'))


@pytest.fixture(autouse=True)
def retain_fixture_bytes(disposal):
    yield


def test_complete_slot_stays_pending_during_sync(normal,monkeypatch):
    x=normal;original=t.sync_file;observed=[]
    def sync(fd):
        tail=t.current()
        if completing(tail):
            assert t.read(tail.path)['body']['phase'] in {'commit-pending','complete'}
            # Fresh context bypasses the owner's ContextVar and exercises the
            # real flock gate through supported receipt/status readers.
            assert Context().run(r.successful_receipt,x.request,x.home) is None
            status=Context().run(x.worker.status,x.job)
            assert status['state']!='complete'
            assert status['finalizer']['result'] is None
            observed.append(True)
        original(fd)
    monkeypatch.setattr(t,'sync_file',sync)
    assert finish(x)['success_published'] and observed
    assert r.successful_receipt(x.request,x.home)[1]==x.receipt


@pytest.mark.parametrize('fault',['sync','allocation'])
def test_failed_complete_commit_cannot_authorize_receipt(normal,monkeypatch,fault):
    x=normal;sync0=t.sync_file;allocation0=t.allocation;faulted=[]
    def sync(fd):
        tail=t.current()
        if fault=='sync' and completing(tail) and not faulted:
            faulted.append(True)
            assert t.read(tail.path)['body']['phase']=='commit-pending'
            raise OSError('planted final commit sync failure')
        sync0(fd)
    def allocation(info):
        tail=t.current()
        if (fault=='allocation' and completing(tail)
                and [info.st_dev,info.st_ino]==tail.body['arena_identity'] and not faulted):
            faulted.append(True)
            return tail.body['arena_charge']+4096
        return allocation0(info)
    monkeypatch.setattr(t,'sync_file',sync)
    monkeypatch.setattr(t,'allocation',allocation)
    with pytest.raises(OSError):finish(x)
    assert faulted and t.completed(x.home,x.attempt) is None
    assert r.successful_receipt(x.request,x.home) is None
    assert finish(x)['success_published']


@pytest.mark.parametrize('boundary',['ledger-ingestion','commit-sync'])
def test_original_measurement_clock_reaches_commit(normal,monkeypatch,boundary):
    x=normal;clock=[t.time.monotonic()];advanced=[]
    monkeypatch.setattr(t.time,'monotonic',lambda:clock[0])
    ingest0=t.Tail.ingest_ledger;sync0=t.sync_file
    def ingest(tail,path):
        value=ingest0(tail,path)
        if boundary=='ledger-ingestion' and not advanced:
            clock[0]+=7;advanced.append(True)
        return value
    def sync(fd):
        sync0(fd)
        tail=t.current()
        if boundary=='commit-sync' and completing(tail) and not advanced:
            clock[0]+=7;advanced.append(True)
    monkeypatch.setattr(t.Tail,'ingest_ledger',ingest)
    monkeypatch.setattr(t,'sync_file',sync)
    with pytest.raises(Exception,match='original measurement stale'):finish(x)
    assert advanced and r.successful_receipt(x.request,x.home) is None


def test_last_good_preserves_committed_selection_on_late_refusal(normal,monkeypatch):
    x=normal
    prior=dict(x.receipt,path='retained-prior',manifest_sha256='1'*64)
    write(x.root/'last-good.json',prior)
    promote0=w._promote
    def promote(root,request,receipt):
        value=promote0(root,request,receipt)
        assert w._committed_good(root)==prior
        write(x.attempt_home/'cancel.json',dict(requested=True))
        return value
    monkeypatch.setattr(w,'_promote',promote)
    with pytest.raises(Exception,match='changed or cancelled'):finish(x)
    assert w._committed_good(x.root)==prior
    assert r.successful_receipt(x.request,x.home) is None


def test_reader_rechecks_allocation_after_owner_loss(normal,monkeypatch):
    x=normal
    assert finish(x)['success_published']
    body=t.read(x.attempt_home/'finalizer-tail.bin')['body'];allocation0=t.allocation
    def allocation(info):
        if [info.st_dev,info.st_ino]==body['arena_identity']:
            return body['arena_charge']+4096
        return allocation0(info)
    monkeypatch.setattr(t,'allocation',allocation)
    with pytest.raises(OSError,match='allocation/identity differs'):
        r.successful_receipt(x.request,x.home)


def test_uncommitted_projection_does_not_order_later_candidate(normal):
    x=normal
    prior=dict(x.receipt,path='retained-prior',manifest_sha256='1'*64)
    pending=dict(x.receipt,path='provisional',sealed_epoch=10**15,
        managed_finalization=dict(home=str(x.home),attempt_id=x.attempt),previous_committed=prior)
    write(x.root/'last-good.json',pending)
    next_receipt=dict(x.receipt,path='next-eligible',manifest_sha256='2'*64)
    assert w._promote(x.root,x.request,next_receipt)
    assert w._committed_good(x.root)==next_receipt


def test_startup_contention_is_inside_finite_deadline(normal,monkeypatch):
    x=normal;clock=[0.0];calls=[]
    monkeypatch.setattr(z.time,'monotonic',lambda:clock[0])
    monkeypatch.setattr(z.time,'sleep',lambda delay:clock.__setitem__(0,clock[0]+delay))
    lock0=w._control_lock
    def lock(path):
        calls.append(path)
        if len(calls)<4:raise w.BackupJobActive('arm still reporting')
        return lock0(path)
    monkeypatch.setattr(w,'_control_lock',lock)
    fd=z._startup_gate(x.attempt_home/'finalizer.lock',1.0)
    os.close(fd)
    assert len(calls)==4 and 0<clock[0]<1
    monkeypatch.setattr(w,'_control_lock',lambda path:(_ for _ in ()).throw(w.BackupJobActive('held')))
    with pytest.raises(TimeoutError,match='startup deadline'):
        z._startup_gate(x.attempt_home/'finalizer.lock',clock[0]+0.2)


class OwnerLost(BaseException):
    """No Python rollback; models exposed bytes after abrupt owner loss."""


def lose_at(x, monkeypatch, boundary):
    write0=t.Tail._write;sync0=t.sync_file;fresh0=t.Tail.fresh
    hit=[]
    def write_slot(tail,raw,offset):
        if completing(tail) and boundary=='torn-acceptance' and b'"acceptance":' in raw:
            write0(tail,raw[:97],offset);hit.append(boundary)
            raise OwnerLost(boundary)
        write0(tail,raw,offset)
        if completing(tail) and boundary=='provisional-write' and b'"acceptance":' not in raw:
            hit.append(boundary);raise OwnerLost(boundary)
    def sync(fd):
        tail=t.current()
        if completing(tail):
            record=t.read(tail.path)
            if boundary=='publication-unacknowledged' and record['body']['phase']=='complete':
                hit.append(boundary);raise OwnerLost(boundary)
            sync0(fd)
            if boundary=='provisional-sync' and record['body']['phase']=='commit-pending':
                hit.append(boundary);raise OwnerLost(boundary)
            return
        sync0(fd)
    def fresh(tail):
        if completing(tail) and boundary=='acceptance-fence' and tail.sequence>0:
            # Only after the provisional save's sync/allocation validation.
            record=t.read(tail.path)
            if record['body']['phase']=='commit-pending' and record['body'].get('result'):
                hit.append(boundary);raise OwnerLost(boundary)
        return fresh0(tail)
    with monkeypatch.context() as m:
        m.setattr(t.Tail,'_write',write_slot)
        m.setattr(t,'sync_file',sync)
        m.setattr(t.Tail,'fresh',fresh)
        with pytest.raises(OwnerLost):finish(x)
    assert hit==[boundary]


@pytest.mark.parametrize('boundary',['provisional-write','provisional-sync','acceptance-fence','torn-acceptance'])
def test_hard_loss_requires_fresh_owner_acceptance(normal,monkeypatch,boundary):
    x=normal
    prior=dict(x.receipt,path='retained-prior',manifest_sha256='1'*64)
    write(x.root/'last-good.json',prior)
    lose_at(x,monkeypatch,boundary)
    before=(x.attempt_home/'finalizer-tail.bin').read_bytes()
    def forbidden_sync(fd):raise AssertionError('reader attempted to accept bytes by sync')
    with monkeypatch.context() as m:
        m.setattr(t,'sync_file',forbidden_sync)
        for _ in range(2):
            assert t.completed(x.home,x.attempt) is None
            assert r.successful_receipt(x.request,x.home) is None
            status=x.worker.status(x.job)
            assert status['state']!='complete' and status['finalizer']['result'] is None
            assert w._committed_good(x.root)==prior
        reopened=t.Tail(x.home,x.attempt)
        try:
            assert not reopened.committed and reopened.acceptance_started is None
            assert reopened.body['phase']=='commit-pending'
        finally:reopened.close()
    assert (x.attempt_home/'finalizer-tail.bin').read_bytes()==before
    accepts=[];accept0=t.Tail.accept
    def accept(tail,path):
        accepts.append(tail);return accept0(tail,path)
    monkeypatch.setattr(t.Tail,'accept',accept)
    assert finish(x)['success_published'] and accepts
    assert x.provider.calls==1 and r.successful_receipt(x.request,x.home)[1]==x.receipt


def test_recovery_reobserves_current_policy_instead_of_resetting_age(normal,monkeypatch):
    x=normal
    lose_at(x,monkeypatch,'provisional-sync')
    # A fresh owner cannot just resync the retained complete result. Current
    # observation is required and a current refusal must remain authoritative.
    def refuse(tail,path):raise OSError('planted current policy refusal')
    monkeypatch.setattr(t.Tail,'accept',refuse)
    with pytest.raises(OSError,match='current policy refusal'):finish(x)
    assert r.successful_receipt(x.request,x.home) is None
    assert x.worker.status(x.job)['finalizer']['result'] is None


@pytest.mark.parametrize('fault',['owner','cancel'])
def test_last_provisional_sync_cannot_bypass_current_exclusion_or_cancel(normal,monkeypatch,fault):
    x=normal;sync0=t.sync_file;changed=[]
    from lattice.repository_operation import OperationLease
    def sync(fd):
        sync0(fd)
        if completing(t.current()) and not changed:
            changed.append(True)
            if fault=='cancel':write(x.attempt_home/'cancel.json',dict(requested=True))
            else:
                def lost(lease,repository):raise OSError('planted changed exclusion')
                monkeypatch.setattr(OperationLease,'validate',lost)
    monkeypatch.setattr(t,'sync_file',sync)
    with pytest.raises(Exception,match='changed exclusion|changed or cancelled'):finish(x)
    assert changed and r.successful_receipt(x.request,x.home) is None


class DurabilityImage:
    """Independent volatile/durable storage seam, not a power-loss simulator.

    Ordinary writes remain visible. Only a returned barrier copies the arena
    into this oracle's durable image; exceptions leave that image untouched.
    """
    def __init__(self,x,monkeypatch):
        self.path=x.attempt_home/'finalizer-tail.bin'
        self.durable=self.path.read_bytes()
        self.mode='original-loss'
        self.calls=[]
        self.allocation_fault=False
        sync0=t.sync_file
        def sync(fd):
            info=os.fstat(fd);named=self.path.stat()
            if (info.st_dev,info.st_ino)!=(named.st_dev,named.st_ino):
                return sync0(fd)
            raw=self.path.read_bytes()
            if t.read(self.path)['body']['phase']=='complete':
                probe=os.open(self.path.parent/'finalizer.lock',os.O_RDONLY)
                try:
                    with pytest.raises(BlockingIOError):
                        t.fcntl.flock(probe,t.fcntl.LOCK_EX|t.fcntl.LOCK_NB)
                finally:os.close(probe)
                self.calls.append(self.mode)
                if self.mode in {'original-loss','replacement-loss'}:
                    raise OwnerLost(self.mode)
                if self.mode=='barrier-failure':
                    raise OSError('planted durable adoption barrier failure')
                if self.mode=='allocation-failure':
                    self.allocation_fault=True
            sync0(fd)
            self.durable=raw
        monkeypatch.setattr(t,'sync_file',sync)

    def durable_phase(self):
        # The storage oracle has no access to completed()/owner acknowledgments.
        records=[]
        for offset in (0,t.SLOT):
            try:records.append(json.loads(self.durable[offset:offset+t.SLOT].rstrip(b'\0')))
            except (ValueError,UnicodeError):continue  # Unwritten or torn slot.
        return max(records,key=lambda row:row['sequence'])['body']['phase']


def test_publication_loss_requires_durable_adoption_after_replacement_loss(normal,monkeypatch):
    x=normal
    prior=dict(x.receipt,path='retained-prior',manifest_sha256='1'*64)
    write(x.root/'last-good.json',prior)
    image=DurabilityImage(x,monkeypatch)
    with pytest.raises(OwnerLost,match='original-loss'):finish(x)
    before=(x.attempt_home/'finalizer-tail.bin').read_bytes()
    record=t.read(x.attempt_home/'finalizer-tail.bin')
    assert record['body']['phase']=='complete' and record['acceptance']
    assert image.durable_phase()=='commit-pending' and image.durable!=before
    def forbidden(*args,**kwargs):raise AssertionError('durable adoption rewrote or reaccepted history')
    monkeypatch.setattr(t.Tail,'accept',forbidden)
    monkeypatch.setattr(t.Tail,'_write',forbidden)
    retired=[]
    def retire(*args,**kwargs):
        assert image.durable==before and image.durable_phase()=='complete'
        retired.append(True)
        return dict(state='pending')
    monkeypatch.setattr(r,'retire_success',retire)
    # Lose two replacement owners through the actual finalizer entry. Neither
    # may acknowledge durability, rewrite a failure record or begin retirement.
    image.mode='replacement-loss'
    for _ in range(2):
        with pytest.raises(OwnerLost,match='replacement-loss'):z.main(x.home,x.attempt)
        assert image.durable_phase()=='commit-pending' and not retired
        assert (x.attempt_home/'finalizer-tail.bin').read_bytes()==before
    image.mode='barrier-failure'
    for consumer in (lambda:r.successful_receipt(x.request,x.home),
                     lambda:x.worker.status(x.job),lambda:x.worker.resume(x.job)):
        with pytest.raises(OSError,match='adoption barrier failure'):consumer()
    with pytest.warns(RuntimeWarning,match='candidate authority unavailable'):
        assert w._committed_good(x.root)==prior
    assert not retired and image.durable_phase()=='commit-pending'
    image.mode='success'
    result=z.main(x.home,x.attempt)
    assert result['success_published'] and retired==[True]
    assert image.calls[:3]==['original-loss','replacement-loss','replacement-loss']
    assert r.successful_receipt(x.request,x.home)[1]==x.receipt
    assert (x.attempt_home/'finalizer-tail.bin').read_bytes()==before
    assert t.read(x.attempt_home/'finalizer-tail.bin')['acceptance']==record['acceptance']
    assert x.provider.calls==1 and image.durable==before


def test_durable_adoption_allocation_failure_cannot_acknowledge_or_retire(normal,monkeypatch):
    x=normal;image=DurabilityImage(x,monkeypatch)
    with pytest.raises(OwnerLost):finish(x)
    before=image.path.read_bytes();record=t.read(image.path);allocation0=t.allocation
    def allocation(info):
        if image.allocation_fault and [info.st_dev,info.st_ino]==record['body']['arena_identity']:
            return record['body']['arena_charge']+4096
        return allocation0(info)
    monkeypatch.setattr(t,'allocation',allocation)
    monkeypatch.setattr(t.Tail,'accept',lambda *a:pytest.fail('accepted pair was reaccepted'))
    retired=[]
    monkeypatch.setattr(r,'retire_success',lambda *a,**kw:retired.append(True))
    image.mode='allocation-failure'
    # The API itself must reject, even without a downstream receipt recheck.
    with pytest.raises(OSError,match='allocation/identity differs'):t.completed(x.home,x.attempt)
    image.allocation_fault=False
    with pytest.raises(OSError,match='allocation/identity differs'):z.main(x.home,x.attempt)
    assert image.calls[-1]=='allocation-failure' and image.durable==before
    assert not retired and image.path.read_bytes()==before


@pytest.mark.parametrize('fault',['identity','publication'])
def test_durable_adoption_rejects_changed_bindings_before_barrier(normal,monkeypatch,fault):
    x=normal;image=DurabilityImage(x,monkeypatch)
    with pytest.raises(OwnerLost):finish(x)
    image.mode='success'
    if fault=='publication':
        outcome=z.source(x.attempt_home/'supervisor-outcome.json')[1]
        outcome['terminal']['state']='refused'
        write(x.attempt_home/'supervisor-outcome.json',outcome)
    else:
        record=t.read(image.path)
        named0=os.fstat
        def changed(fd):
            info=named0(fd)
            if [info.st_dev,info.st_ino]==record['body']['arena_identity']:
                fields=list(info);fields[1]+=1
                return os.stat_result(fields)
            return info
        monkeypatch.setattr(t.os,'fstat',changed)
    with pytest.raises(OSError,match='allocation/identity differs|publication authority changed'):
        r.successful_receipt(x.request,x.home)
    assert image.calls==['original-loss'] and image.durable_phase()=='commit-pending'


def test_accepted_adoption_flush_does_not_restart_original_measurements(normal,monkeypatch):
    x=normal
    lose_at(x,monkeypatch,'publication-unacknowledged')
    before=(x.attempt_home/'finalizer-tail.bin').read_bytes()
    clock=[t.time.monotonic()];sync0=t.sync_file;flushed=[]
    monkeypatch.setattr(t.time,'monotonic',lambda:clock[0])
    monkeypatch.setattr(t.Tail,'accept',lambda *a:pytest.fail('accepted pair was reaccepted'))
    def slow_sync(fd):
        sync0(fd);clock[0]+=7;flushed.append(True)
    monkeypatch.setattr(t,'sync_file',slow_sync)
    assert finish(x)['success_published'] and flushed
    assert (x.attempt_home/'finalizer-tail.bin').read_bytes()==before
    assert x.provider.calls==1


@pytest.mark.parametrize('fault',['missing-seal','bad-age','wrong-provisional'])
def test_coherent_complete_or_falsely_bound_seal_is_not_authority(normal,fault):
    x=normal
    assert finish(x)['success_published']
    path=x.attempt_home/'finalizer-tail.bin';record=t.read(path)
    if fault=='missing-seal':record.pop('acceptance')
    else:
        decision=record['acceptance']['body']
        if fault=='bad-age':decision['accepted_monotonic']=decision['started_monotonic']+7
        else:decision['provisional_sha256']='0'*64
        # Preserve internal checksums: rejection must come from the independent
        # age/pair relation, not an unrelated JSON/checksum failure.
        record['acceptance']['sha256']=t.digest(t.canonical(decision))
    fd=os.open(path,os.O_RDWR)
    try:os.pwrite(fd,t.canonical(record).ljust(t.SLOT,b'\0'),record['sequence']%2*t.SLOT)
    finally:os.close(fd)
    assert t.completed(x.home,x.attempt) is None
    assert r.successful_receipt(x.request,x.home) is None
    assert x.worker.status(x.job)['finalizer']['result'] is None


def test_actual_worker_resume_reaches_owner_acceptance_after_loss(normal,monkeypatch):
    x=normal
    lose_at(x,monkeypatch,'provisional-sync')
    calls=[]
    def bootstrap(argv,**kwargs):
        assert argv[:2]==['/bin/launchctl','bootstrap'] and kwargs['close_fds']
        calls.append(argv)
        return SimpleNamespace(returncode=0)
    monkeypatch.setattr(w.subprocess,'run',bootstrap)
    result=x.worker.resume(x.job)
    assert result['state']=='independent-finalizer-dispatched' and len(calls)==1
    assert r.successful_receipt(x.request,x.home) is None
    # The dispatch double must return before the separately owned entry runs;
    # running main recursively inside bootstrap would share the held locks.
    retired=[]
    monkeypatch.setattr(r,'retire_success',lambda *args,**kwargs:(retired.append(True) or dict(state='pending')))
    result=z.main(x.home,x.attempt)
    assert result['success_published'] and retired==[True]
    assert x.provider.calls==1 and r.successful_receipt(x.request,x.home)[1]==x.receipt


def test_publication_flush_failure_with_live_owner_withdraws_seal(normal,monkeypatch):
    x=normal;sync0=t.sync_file;failed=[]
    def sync(fd):
        tail=t.current()
        if completing(tail) and t.read(tail.path)['body']['phase']=='complete' and not failed:
            failed.append(True);raise OSError('planted acceptance publication flush failure')
        sync0(fd)
    with monkeypatch.context() as m:
        m.setattr(t,'sync_file',sync)
        with pytest.raises(OSError,match='publication flush failure'):finish(x)
    assert failed and t.completed(x.home,x.attempt) is None
    assert r.successful_receipt(x.request,x.home) is None
    assert finish(x)['success_published']


@pytest.mark.parametrize('fault',['cancelled','changed-outcome'])
def test_late_cancel_or_changed_outcome_never_authorizes_visible_success(normal,monkeypatch,fault):
    x=normal;original=r.record_success
    def record(*args):
        value=original(*args)
        if fault=='cancelled':write(x.attempt_home/'cancel.json',dict(requested_at='fixture'))
        else:
            path=x.attempt_home/'supervisor-outcome.json';out=source(path)[1]
            out['terminal']['state']='refused';write(path,out)
        return value
    monkeypatch.setattr(r,'record_success',record)
    with pytest.raises(Exception,match='changed or cancelled'):finish(x)
    assert r.successful_receipt(x.request,x.home) is None
    assert t.completed(x.home,x.attempt) is None

