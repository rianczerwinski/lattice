"""Prepared worker assembly and finite-finalizer tests; never executed here.

Native transport/OS qualification and anonymous-resource acquisition are outside
these assertions and are substituted explicitly. Real allocation, member,
coverage, SQLite-open, worker-supervisor and payload-close paths remain present.
"""
from contextlib import closing, nullcontext
from dataclasses import asdict
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import time
from types import SimpleNamespace

import pytest

from lattice import backup_worker as worker
from lattice import backup_repository as bridge
from lattice import installed_accounting as installed
from lattice.allocation_coverage import CoverageChanged
from lattice.backup_allocation import AllocationLedger, current
from lattice.backup_attribution import DOMAINS
from lattice.canonical import canonical_bytes
from lattice.finalization_tail import Tail
from lattice.native_settlement import source
from lattice.repository_operation import operation
from lattice.snapshot_capture import Capture, CaptureLimits
from lattice.snapshot_index import JobResources, DEFAULT_LIMITS
from lattice.snapshot_repository import RepositoryLimits, atomic


class ResourceFixture(JobResources):
    """Acquisition double only; inherited regressions own resource conformance."""
    def poll(self, *args, **kwargs):
        return None

    def sample(self):
        self.observed_start = self.last_sample = time.monotonic()
        self.anonymous_bytes = self.anonymous_allocated_bytes = 0
        self.anonymous_error = None
        self.anonymous_allocations = {}
        return 0


@pytest.fixture
def assembly(tmp_path, monkeypatch):
    repo, control, jobs, source_root = (tmp_path/name for name in ('repo','control','jobs','source'))
    for directory in (repo,control,jobs,source_root):
        directory.mkdir()
    job_id, attempt_id = 'a'*32, 'b'*32
    home = jobs/job_id
    attempt = home/'attempts'/attempt_id
    attempt.mkdir(parents=True)
    (home/'tmp').mkdir()
    with closing(sqlite3.connect(source_root/'lattice.sqlite3')) as db:
        db.execute('CREATE TABLE planted(value TEXT)')
    worker_fd = worker._control_lock(jobs/'worker.lock')
    request = dict(job_id=job_id,source=str(source_root),
        limits=asdict(worker.WorkerLimits(wall_seconds=600,max_volume_growth_bytes=1024**3)),
        capture_limits=asdict(CaptureLimits(deadline_seconds=600,min_free_bytes=0)),
        backend=dict(kind='restic-online-v1',repository=str(repo),control=str(control),
            kit=str(tmp_path/'kit'),repository_id='d'*64,limits=asdict(RepositoryLimits())),
        row_limits=asdict(DEFAULT_LIMITS),reason='synthetic',source_revision='fixture')
    worker._atomic(home/'request.json', request)
    with operation(repo) as lease:
        qualification = tmp_path/'qualification.json'
        package = Path(installed.__file__).parent
        domain = dict(repository=str(repo),repository_identity=list(lease.identity),
            control=str(control),control_identity=[control.stat().st_dev,control.stat().st_ino],
            worker_root=str(jobs),worker_identity=[os.fstat(worker_fd).st_dev,os.fstat(worker_fd).st_ino])
        document = dict(allocation_accounting=dict(contract_version=installed.CONTRACT,
            domain=domain,legacy_coexistence='all-relevant-launchers-mediated-or-excluded',
            sources={name+'.py':hashlib.sha256((package/(name+'.py')).read_bytes()).hexdigest()
                     for name in installed.SOURCES},closed_scopes=[]))
        qualification.write_bytes(canonical_bytes(document))
        reference = source(qualification)[0]
        worker._atomic(attempt/'launch.json', dict(lifetime_route='launchd-foreground-v1',
            operation_fd=lease.fd,attempt_id=attempt_id))
        worker._atomic(attempt/'dispatch-intent.json',{'fixture':'intent'})
        worker._atomic(attempt/'ownership-ack.json',{'fixture':'ack'})
        consumed=dict(intent_sha256=worker._digest(attempt/'dispatch-intent.json'),
            ack_sha256=worker._digest(attempt/'ownership-ack.json'))
        worker._atomic(attempt/'launch-consumed.json',consumed)
        worker._atomic(attempt/'caller-commit.json',consumed)
        worker._atomic(attempt/'finalizer-intent.json',dict(request=source(home/'request.json')[0],
            attempt_id=attempt_id,qualification=reference))
        # This test does not qualify Darwin descriptors or a launcher. The
        # source/domain extension below is validated by the actual qualifier.
        monkeypatch.setattr('lattice.launchd_backup.bound',lambda *a: ({},{}))
        monkeypatch.setattr('lattice.backup_finalization.recovery_dependencies',lambda *a: object())
        monkeypatch.setattr('lattice.recovered_quiescence._qualification',lambda *a: source(qualification)[0])
        monkeypatch.setattr('lattice.snapshot_index.JobResources',ResourceFixture)
        monkeypatch.setattr(worker,'JobResources',ResourceFixture)
        yield SimpleNamespace(repo=repo,control=control,jobs=jobs,home=home,attempt=attempt,
            request=request,lease=lease,worker_fd=worker_fd,qualification=qualification,document=document)
    os.close(worker_fd)


def test_actual_supervisor_installs_adapter_before_first_sample(assembly, monkeypatch):
    a=assembly
    instances=[]
    original=AllocationLedger.sample
    def sampled(ledger,*args,**kwargs):
        assert ledger.installed_accounting.role=='supervisor'
        assert ledger.member_accounting is not None
        assert ledger.recurring_retirement is not None
        instances.append(ledger.execution)
        return original(ledger,*args,**kwargs)
    monkeypatch.setattr(AllocationLedger,'sample',sampled)
    monkeypatch.setattr(worker,'_check_binding',lambda request: None)
    monkeypatch.setattr(worker,'_generation',lambda home: None)
    monkeypatch.setattr(worker.signal,'signal',lambda *args: None)
    monkeypatch.setattr(worker.os,'nice',lambda *args: None)
    monkeypatch.setattr(worker.os,'getpgrp',lambda:os.getpid())
    observation=dict(free_bytes=10**12,wal_bytes=0,errors={})
    monkeypatch.setattr(worker,'_observe_filesystem',lambda *args: dict(observation))
    monkeypatch.setattr('lattice.launchd_backup.cover_controls',lambda *args: None)
    monkeypatch.setattr('lattice.backup_repository.verify_receipt',lambda *args: None)
    monkeypatch.setattr('lattice.backup_finalization.stage_outcome',lambda *args: None)
    monkeypatch.setattr('lattice.backup_finalization.seal_supervisor_outcome',lambda *args: None)
    class Flight:
        pending=None
        def __init__(self,*args): pass
        def start(self,*args): pass
        def take(self): return None
        def close(self): pass
    monkeypatch.setattr(worker,'ObservationFlight',Flight)
    class Process:
        pid=12345
        returncode=0
        done=False
        def __init__(self):
            self.stdin=SimpleNamespace(write=self.release,flush=lambda:None,close=lambda:None)
        def release(self,raw): self.done=True
        def poll(self): return 0 if self.done else None
        def wait(self): return 0
        def terminate(self): self.done=True
        def kill(self): self.done=True
    process=Process()
    monkeypatch.setattr(worker.subprocess,'Popen',lambda *args,**kwargs: process)
    # The one gate-release iteration is synchronization, not a time assertion.
    monkeypatch.setattr(worker.time,'sleep',lambda *args:None)
    worker._atomic(a.attempt/'result.json',{'job_id':a.request['job_id']})
    worker._supervise(a.home,a.attempt.name,a.worker_fd,(a.lease.fd,),managed_operation_fd=a.lease.fd)
    status=source(a.home/'status.json')[1]
    assert instances and set(instances)=={'capture-'+a.request['job_id']}
    assert status['state']=='finalizing',status
    assert process.done


def test_actual_capture_entry_constructs_and_closes_incremental_payload(assembly, monkeypatch):
    a=assembly
    class Transport:
        def __init__(self,repository,kit,control,**kwargs):
            assert current().installed_accounting.role=='capture'
            self.path,self.control,self.limits=Path(repository),Path(control),kwargs['limits']
        def operation(self,lease): return nullcontext(lease)
    class Catalog:
        def __init__(self,repo): self.repo=repo
        def close(self): pass
    monkeypatch.setattr(bridge,'Repository',Transport)
    monkeypatch.setattr('lattice.repository_checkpoint.Checkpoints',Catalog)
    monkeypatch.setattr('lattice.launchd_backup.guardian',lambda *args: object())
    monkeypatch.setattr(AllocationLedger,'bind_native_guardian',lambda *args:None)
    roots=[]
    def produce(request,attempt,repo,store,lease):
        ledger=current()
        parent=a.control/('online-'+request['job_id']);parent.mkdir()
        capture=Capture(Path(request['source']),parent,None,CaptureLimits(**request['capture_limits']),
            DEFAULT_LIMITS,request['reason'],request['source_revision'],payload_scratch=repo.payload_scratch)
        try:
            root=capture.staging;roots.append(root)
            for i in range(32):
                atomic(root/('m'+str(i)),{'value':i})
            assert ledger.sample()['state']=='complete'
            # Actual atomic publication must leave no per-member watches or
            # shared registrations after committed member settlement.
            assert not ledger.db.execute("SELECT 1 FROM state WHERE k>=? AND k<? LIMIT 1",
                ('watch:'+str(root)+'/', 'watch:'+str(root)+'0')).fetchone()
            assert not ledger.member_accounting.owner(root/'missing') is None
        finally:
            capture.db.close()
        return {'synthetic':'payload-result'}
    monkeypatch.setattr(bridge,'_capture_owned',produce)
    monkeypatch.setattr(bridge,'generation',lambda request:roots[0])
    # Execute without relying on a fabricated native receipt or success claim.
    result=bridge.capture(a.request,a.attempt,inherited_fds=(a.worker_fd,a.lease.fd),managed_operation_fd=a.lease.fd)
    assert result['synthetic']=='payload-result'
    dbpath=a.control/('allocation-capture-'+a.request['job_id'])/'ledger.sqlite3'
    with closing(sqlite3.connect(dbpath.as_uri()+'?mode=ro',uri=True)) as db:
        assert db.execute('SELECT state FROM member_roots').fetchall()==[('closed',)]
        assert db.execute('SELECT 1 FROM member_effects LIMIT 1').fetchone() is None
    with closing(sqlite3.connect((a.control/'payload-scratch.sqlite3').as_uri()+'?mode=ro',uri=True)) as db:
        assert db.execute('SELECT ready FROM roots WHERE kind=?',('capture',)).fetchall()==[(1,)]


def test_source_domain_and_legacy_dispositions_are_enforced(assembly):
    a=assembly
    resources=ResourceFixture(directory=a.home/'tmp',max_spool_bytes=1024**3)
    ledger=AllocationLedger(a.control/'allocation-test',roots={a.repo:'native-repository',a.control:'control',a.home:'control'},
        excluded=(a.control/'allocation-test',),volatile_roots=(a.home,),execution='test',lease=a.lease,repository=a.repo)
    try:
        while not ledger.inventory_step(): pass
        q=installed.InstalledQualifier(ledger,a.request,a.attempt,a.worker_fd,role='capture')
        assert q.validate(dict(q._binding(a.control/'x'),kind='unrecognized'),a.lease) is False
        document=json.loads(a.qualification.read_bytes())
        document['allocation_accounting']['sources']['backup_allocation.py']='0'*64
        a.qualification.write_bytes(canonical_bytes(document))
        with pytest.raises(CoverageChanged,match='source changed'):
            installed.InstalledQualifier(ledger,a.request,a.attempt,a.worker_fd,role='capture')
        a.qualification.write_bytes(canonical_bytes(a.document))
        document=json.loads(a.qualification.read_bytes())
        document['allocation_accounting']['legacy_coexistence']='old-unmediated-launcher'
        a.qualification.write_bytes(canonical_bytes(document))
        with pytest.raises(CoverageChanged,match='legacy writer'):
            installed.InstalledQualifier(ledger,a.request,a.attempt,a.worker_fd,role='capture')
        ledger.bind_resources(resources)
        with resources.activate(),installed.legacy_setup(ledger):
            with closing(sqlite3.connect((a.control/'allocation-inventory/ledger.sqlite3').as_uri()+'?mode=ro',uri=True)) as db:
                assert db.execute("SELECT scope FROM wc_barriers WHERE key LIKE 'unmediated-worker:%'").fetchall()
    finally:
        ledger.close()


def test_finalizer_growth_union_is_bounded_above_8192_payload_inodes(assembly, monkeypatch):
    a=assembly
    home=a.control/('allocation-capture-'+a.request['job_id']);home.mkdir()
    path=home/'ledger.sqlite3'
    count,amount=8200,4096
    with closing(sqlite3.connect(path)) as db:
        db.executescript('CREATE TABLE state(k TEXT PRIMARY KEY,v TEXT); CREATE TABLE totals(domain TEXT PRIMARY KEY,growth INTEGER); CREATE TABLE growth(domain TEXT,dev INTEGER,ino INTEGER,birth TEXT,amount INTEGER,PRIMARY KEY(dev,ino,birth));')
        db.executemany('INSERT INTO state VALUES(?,?)',[('phase','sealed'),('baseline','f'*64),
            ('config',json.dumps(dict(execution='capture-'+a.request['job_id']))),('control_highwater','0')])
        db.executemany('INSERT INTO growth VALUES(?,?,?,?,?)',(('control',99,i,'born',amount) for i in range(count)))
        db.executemany('INSERT INTO totals VALUES(?,?)',((domain,count*amount if domain=='control' else 0) for domain in DOMAINS))
        db.commit()
    tail=Tail(a.home,a.attempt.name)
    try:
        overlap=json.dumps([99,7,'born'],separators=(',',':'))
        extra=json.dumps([98,6,'late'],separators=(',',':'))
        tail.body['members']={overlap:dict(amount=amount+128,base=0,domain='control'),
            extra:dict(amount=256,base=0,domain='control')}
        assert tail.ingest_ledger(home)
        assert len(tail.body['members'])==2
        assert tail.total()==count*amount+tail.body['arena_charge']+128+256
        assert tail.ingest_ledger(home)
        assert tail.total()==count*amount+tail.body['arena_charge']+128+256
        with closing(sqlite3.connect(path)) as db:
            db.execute("UPDATE totals SET growth=growth-1 WHERE domain='control'");db.commit()
        with pytest.raises(OSError,match='growth decreased'):
            tail.ingest_ledger(home)
    finally:
        tail.close()


def test_preopen_observes_hot_family_before_sqlite_open(assembly, monkeypatch):
    a=assembly
    ledger=AllocationLedger(a.control/'allocation-open',roots={a.repo:'native-repository',a.control:'control'},
        excluded=(a.control/'allocation-open',),execution='open',lease=a.lease,repository=a.repo)
    target=a.control/'planted.sqlite3'
    journal=Path(str(target)+'-journal')
    try:
        while not ledger.inventory_step(): pass
        journal.write_bytes(b'planted hot journal allocation')
        original=sqlite3.connect
        observations=[]
        def opening(path,*args,**kwargs):
            if Path(path)==target:
                with closing(original((ledger.home/'ledger.sqlite3').as_uri()+'?mode=ro',uri=True)) as independent:
                    rows=independent.execute('SELECT base,amount FROM files WHERE path=?',(str(journal),)).fetchall()
                    assert rows and rows[0][0]==0 and rows[0][1]>0
                    assert independent.execute('SELECT v FROM state WHERE k=?',('watch:'+str(journal),)).fetchone()
                observations.append(str(path))
                # Model recovery discarding a journal after the pre-open oracle.
                # No real hot SQLite recovery is claimed by this test.
                journal.write_bytes(b'')
            return original(path,*args,**kwargs)
        monkeypatch.setattr(sqlite3,'connect',opening)
        from lattice.snapshot_index import job_connect
        with ledger.activate(),closing(job_connect(target,spool=True)):
            pass
        assert observations==[str(target)]
        assert ledger.db.execute('SELECT growth FROM totals WHERE domain=?',('control',)).fetchone()[0]>0
    finally:
        ledger.close()


def test_closed_history_removes_tree_watches_before_complete_sample(assembly, monkeypatch):
    from lattice.allocation_coverage import WriterCoverage
    from lattice.allocation_retirement import RecurringRetirement
    a=assembly
    archive=a.control/'historical'
    archive.mkdir()
    # Existing B5 tests cover 8200 directories; this exercises the independent
    # watch frontier with >8192 actual flat payload members instead.
    for i in range(8200):
        (archive/str(i)).touch()
    ledger=AllocationLedger(a.control/'allocation-history',roots={a.repo:'native-repository',a.control:'control'},
        excluded=(a.control/'allocation-history',),execution='history',lease=a.lease,repository=a.repo,max_entries=256)
    try:
        while not ledger.inventory_step(): pass
        ledger.put('watch:'+str(archive),json.dumps(dict(domain='control',tree=True)))
        ledger.db.commit()
        with closing(WriterCoverage(a.repo,a.control,a.lease,observer=ledger)) as coverage:
            class ClosedFixture:
                # Synthetic lifecycle only; this is not production admission.
                def closed_scope(self,scope,lease):
                    self.binding=dict(scope=str(scope),barriers=adapter._barriers(str(scope)),code='fixture')
                    return self.binding
                def validate(self,binding,lease): return binding==self.binding
            q=ClosedFixture()
            adapter=RecurringRetirement(ledger,coverage,q)
            ledger.recurring_retirement=adapter
            baseline=ledger.baseline
            adapter.start(archive)
            for _ in range(10000):
                if adapter.step(archive): break
            else:
                pytest.fail('bounded adoption did not finish')
            assert ledger.db.execute('SELECT 1 FROM state WHERE k=?',('watch:'+str(archive),)).fetchone() is None
            actual=Path.lstat
            def observed(path,*args,**kwargs):
                assert path==archive or not path.is_relative_to(archive),'ordinary sample revisited certified descendants'
                return actual(path,*args,**kwargs)
            monkeypatch.setattr(Path,'lstat',observed)
            for _ in range(2):
                sample=ledger.sample()
                assert sample['state']=='complete'
                assert sample['sampling_work']['consumed']<256
            assert ledger.baseline==baseline
    finally:
        ledger.close()
