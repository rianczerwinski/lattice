"""Transition/route tests; disposal records actions, never removes fixture bytes."""
from contextlib import closing
from dataclasses import asdict
import hashlib
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from types import SimpleNamespace
import uuid

import pytest

from lattice import backup_repository as bridge, backup_worker as worker
from lattice import payload_scratch as payload
from lattice.canonical import canonical_bytes
from lattice.repository_operation import operation
from lattice.snapshot_repository import atomic, document, Repository, RepositoryLimits, identity, sha


ROOT = os.environ.get('LIFECYCLE_TEST_HOME')
JOB = 'e'*32


@pytest.fixture
def sandbox(tmp_path):
    home = (Path(ROOT) if ROOT else tmp_path) / uuid.uuid4().hex
    home.mkdir(parents=True)
    return home


@pytest.fixture(autouse=True)
def no_deletion(monkeypatch, tmp_path):
    def forbidden(*args, **kwargs):
        raise AssertionError('physical disposal requires explicit parent permission')
    with monkeypatch.context() as guard:
        guard.setattr(os, 'unlink', forbidden)
        guard.setattr(os, 'rmdir', forbidden)
        yield


def scope(home, lease, key='backup-job'):
    return payload.PayloadScratch(home/'repository',home/'control',key,{'request':'planted-request'},lease)


def environment(home):
    for name in ('repository','control'):
        (home/name).mkdir()


def authority(scratch):
    return {'outcome':'success','binding':{'request':'planted-request'},
        **{k:sha(k.encode()) for k in ('receipt_sha256','request_sha256','repository_id','snapshot','checkpoint_sha256')}}


def stage(scratch, name='one', ready=True):
    path = scratch.control/('batch-'+name)/'stage'
    path.parent.mkdir()
    assert scratch.claim(path,'stage')
    assert not path.exists()
    path.mkdir();scratch.created(path)
    (path/'payload').write_bytes(b'independently verified canonical bytes')
    if ready:
        scratch.ready(path)
    return path


def test_success_boundary_restart_and_failure_evidence(sandbox):
    environment(sandbox)
    calls=[]
    with operation(sandbox/'repository') as lease:
        with closing(scope(sandbox,lease)) as s:
            good=stage(s); failed=stage(s,'failed',ready=False)
            candidate=good/'.staging-candidates';candidate.mkdir();(candidate/'failed.tmp').write_bytes(b'failure evidence')
            with pytest.raises(OSError,match='successful owner receipt'):
                s.retire(dispose=lambda *v:calls.append(v))
            assert calls == []
            bad=authority(s);bad['outcome']='pending'
            with pytest.raises(OSError,match='exact successful'):
                s.authorize(bad)
            s.authorize(authority(s))
            def interrupt(path,directory):
                calls.append((path,directory))
                raise RuntimeError('crash before retirement checkpoint')
            with pytest.raises(RuntimeError,match='crash'):
                s.retire(dispose=interrupt)
            assert s.status()['state']=='pending'
        with closing(scope(sandbox,lease)) as s:
            result=s.retire(dispose=lambda *v:calls.append(v))
            assert result['state']=='retired'
            assert result['retained_unqualified_roots']==1
            assert all(path == good/'payload' for path,_ in calls)
            before=list(calls);s.retire(dispose=lambda *v:calls.append(v));assert calls==before
    assert (failed/'payload').exists() and (candidate/'failed.tmp').exists()


def test_unclassified_outside_and_redirected_refuse(sandbox):
    environment(sandbox)
    with operation(sandbox/'repository') as lease, closing(scope(sandbox,lease)) as s:
        old=s.control/'batch-old'/'stage';old.mkdir(parents=True);(old/'keep').write_text('old')
        assert s.claim(old,'stage') is False
        s.created(old);s.ready(old)
        outside=sandbox/'outside';outside.mkdir()
        with pytest.raises((OSError,ValueError)):
            s.claim(outside,'stage')
        redirected=s.control/'batch-redirected';redirected.symlink_to(outside,target_is_directory=True)
        with pytest.raises(OSError):
            s.claim(redirected/'stage','stage')
        good=stage(s)
        (good/'redirect').symlink_to(outside,target_is_directory=True)
        s.authorize(authority(s));calls=[]
        with pytest.raises(OSError,match='redirected or special'):
            s.retire(dispose=lambda *v:calls.append(v))
        assert calls==[] and (old/'keep').read_text()=='old'


def test_plan_replacement_and_missing_after_unlink_are_distinct(sandbox):
    environment(sandbox)
    with operation(sandbox/'repository') as lease, closing(scope(sandbox,lease)) as s:
        good=stage(s);s.authorize(authority(s));s.retire(max_paths=0,dispose=lambda *v:None)
        original=good/'payload';retained=sandbox/'retained-before-unlink';original.rename(retained)
        original.write_bytes(b'replacement')
        with pytest.raises(OSError,match='replaced'):
            s.retire(dispose=lambda *v:None)
        original.rename(sandbox/'retained-replacement')
        # An exact preplanned missing path is the crash-after-unlink case.
        assert s.retire(dispose=lambda *v:None)['state']=='retired'
        assert retained.exists()


def test_capture_metadata_and_work_survive(sandbox):
    environment(sandbox)
    with operation(sandbox/'repository') as lease, closing(scope(sandbox,lease)) as s:
        parent=s.control/'online-job';parent.mkdir()
        root=parent/('.lattice-online-'+'a'*32)
        s.claim(root,'capture');root.mkdir();s.created(root)
        for name in ('snapshot.json','inventory.jsonl','lattice.sqlite3'):
            (root/name).write_text(name)
        work=root.with_name(root.name+'.work');work.mkdir();(work/'state.sqlite3').write_text('census')
        s.ready(root);s.authorize(authority(s));calls=[]
        s.retire(dispose=lambda *v:calls.append(v))
        assert calls==[(root/'lattice.sqlite3',False)]
        assert (work/'state.sqlite3').read_text()=='census'


def worker_fixture(sandbox):
    environment(sandbox)
    control=sandbox/'control';home=sandbox/'jobs'/JOB;home.mkdir(parents=True)
    attempt='a'*32;(home/'attempts'/attempt).mkdir(parents=True)
    backend={'kind':bridge.KIND,'repository':str(sandbox/'repository'),'control':str(control),'repository_id':'1'*64}
    request={'backend':backend,'job_id':JOB,'source':str(sandbox/'missing-original-source')}
    result={'snapshot':'2'*64,'checkpoint_sha256':'3'*64,'repository_verified':True,'lattice_semantics_verified':True}
    (control/('checkpoint-'+JOB)).mkdir();atomic(control/('checkpoint-'+JOB)/'result.json',result)
    independent={'native_checkpoint_sha256':'3'*64,'result':{'manifest_sha256':'4'*64}}
    receipt={'backend':backend,'job_id':JOB,'path':'restic:'+'2'*64,'repository_snapshot':'2'*64,
             'checkpoint_sha256':'3'*64,'independent_validation':independent,'sealed_epoch':1}
    atomic(home/'request.json',request);atomic(home/'attempts'/attempt/'result.json',receipt)
    atomic(home/'attempts'/attempt/'launch.json',{'lifetime_route':None})
    atomic(home/'attempts'/attempt/'independent-validation.json',{'state':'complete','conclusion':independent})
    atomic(home/'status.json',{'state':'orphaned','attempt_id':attempt})
    atomic(home.parent/'active.json',{'job_id':JOB})
    return request,home,attempt


def test_ack_loss_then_source_free_completed_resume_and_status(sandbox,monkeypatch):
    request,home,attempt=worker_fixture(sandbox)
    with operation(sandbox/'repository') as lease:
        with closing(payload.PayloadScratch(sandbox/'repository',sandbox/'control','backup-'+JOB,bridge.payload_binding(request),lease)) as s:
            good=stage(s)
        assert bridge.retire_success(request,home,lease) is None
        assert (good/'payload').exists()
        success=bridge.record_success(request,home,attempt)
        assert success['request_sha256']==sha((home/'request.json').read_bytes())
    original=payload.PayloadScratch.retire;calls=[]
    monkeypatch.setattr(payload.PayloadScratch,'retire',lambda self,**kw:original(self,**kw,dispose=lambda *v:calls.append(v)))
    monkeypatch.setattr(worker.BackupWorker,'_launch',lambda *a,**k:pytest.fail('completed job repeated capture'))
    controller=worker.BackupWorker(home.parent)
    controller.resume(JOB)
    status=controller.status(JOB)
    assert status['state']=='complete' and status['publication']['repository_snapshot']=='2'*64
    assert status['payload_retirement']['state']=='retired'
    assert calls==[(good/'payload',False)]
    controller.resume(JOB);assert calls==[(good/'payload',False)]
    assert not Path(request['source']).exists()


@pytest.mark.parametrize('field',['snapshot','checkpoint_sha256','receipt_sha256','request_sha256','repository_id'])
def test_success_binding_corruption_refuses(sandbox,field):
    request,home,attempt=worker_fixture(sandbox)
    bridge.record_success(request,home,attempt)
    value=document(home/'native-success.json');value[field]='f'*64;atomic(home/'native-success.json',value)
    with pytest.raises(OSError,match='successful worker receipt differs'):
        bridge.successful_receipt(request,home)


def test_unqualified_root_cannot_acknowledge(sandbox):
    request,home,attempt=worker_fixture(sandbox)
    p=sandbox/'control'/('checkpoint-'+JOB)/'result.json';v=document(p);v['repository_verified']=False;atomic(p,v)
    with pytest.raises(OSError,match='publication receipt mismatch'):
        bridge.record_success(request,home,attempt)
    assert not (home/'native-success.json').exists()


def test_missing_launch_cannot_acknowledge_payload_success(sandbox):
    request,home,attempt=worker_fixture(sandbox)
    launch=home/'attempts'/attempt/'launch.json'
    launch.rename(launch.with_name('retained-launch.json'))
    with pytest.raises(FileNotFoundError):
        bridge.record_success(request,home,attempt)
    assert not (home/'native-success.json').exists()


def test_managed_launch_requires_its_independent_finalizer(sandbox):
    request,home,attempt=worker_fixture(sandbox)
    atomic(home/'attempts'/attempt/'launch.json',{'lifetime_route':'launchd-foreground-v1'})
    with pytest.raises(OSError,match='managed success requires accounted independent finalizer'):
        bridge.record_success(request,home,attempt)
    assert not (home/'native-success.json').exists()


class RecordedRepository(Repository):
    """Native model for route assertions only; real admission/readback logic runs."""
    def __init__(self, home):
        self.path,self.control=home/'repository',home/'control'
        self.repository_id='1'*64;self.limits=RepositoryLimits(min_free_bytes=1)
        self._operation=self._lock=None;self.cancel=self.fault=None
        self.native_route_required=False  # Modeled ordinary route; no managed-lifecycle claim.
        self.metrics={'admitted_files':0,'admitted_bytes':0,'readback_bytes':0}
        self.native={};self.uploads=0;self.reads=0
    def snapshots(self,tag):
        return [{'id':k} for k,v in self.native.items() if v[0]==tag]
    def run(self,args,*,cwd=None,output_limit=None):
        if args[0]=='backup':
            self.uploads+=1
            snapshot=sha(str(self.uploads).encode())
            self.native[snapshot]=(args[args.index('--tag')+1],{p.name:p.read_bytes() for p in cwd.iterdir() if p.is_file()})
            out=self.control/('summary'+str(self.uploads));atomic(out,{'message_type':'summary','snapshot_id':snapshot})
            return out
        assert args[0]=='restore'
        self.reads+=1;target=Path(args[args.index('--target')+1])
        for name,raw in self.native[args[1]][1].items():(target/name).write_bytes(raw)
    def dump(self,snapshot,relative,*,max_bytes=None):
        out=self.control/('dump-'+uuid.uuid4().hex);out.write_bytes(self.native[snapshot][1][relative]);return out


def test_admission_keeps_independent_readback_and_exact_resume(sandbox,monkeypatch):
    environment(sandbox);repo=RecordedRepository(sandbox)
    calls=[];retire=payload.PayloadScratch.retire
    monkeypatch.setattr(payload.PayloadScratch,'retire',lambda self,**kw:retire(self,**kw,dispose=lambda *v:calls.append(v)))
    source=sandbox/'source';source.write_bytes(b'planted canonical payload')
    expected=identity(source)
    with repo.operation() as lease, closing(scope(sandbox,lease)) as s:
        repo.payload_scratch=s
        receipt=repo.admit('unit',{'p':(source,*expected)},operation_lease=lease)
        assert repo.uploads==1 and repo.reads==1
        assert s.db.execute('SELECT kind,ready FROM roots ORDER BY kind').fetchall()==[('readback',1),('stage',1)]
        # Simulate physical retirement by moving exact payload roots to retained evidence.
        s.authorize(authority(s))
        s.retire()
        stagepath=repo.control/'batch-unit'/'stage';stagepath.rename(sandbox/'retired-stage')
        source.rename(sandbox/'retired-source')
        assert repo.admit('unit',{'p':(source,*expected)},operation_lease=lease)==receipt
        assert repo.uploads==1 and repo.reads==1
        assert any(p.name=='p' for p,d in calls)


def test_scrub_success_retires_only_after_admitted_resolution(sandbox,monkeypatch):
    from lattice.repository_verification import Scrubber
    environment(sandbox);repo=RecordedRepository(sandbox)
    db=sqlite3.connect(sandbox/'coverage.sqlite3')
    db.executescript('CREATE TABLE coverage(snapshot TEXT PRIMARY KEY,bytes INTEGER,last_verified REAL,checked_bytes INTEGER,error TEXT); CREATE TABLE scrub_imported(snapshot TEXT PRIMARY KEY);')
    store=SimpleNamespace(repo=repo,db=db)
    scrub=Scrubber.__new__(Scrubber);scrub.store,scrub.repo=store,repo
    monkeypatch.setattr(scrub,'status',lambda:{'checked':True})
    calls=[];original=payload.PayloadScratch.retire
    monkeypatch.setattr(payload.PayloadScratch,'retire',lambda self,**kw:original(self,**kw,dispose=lambda *v:calls.append(v)))
    source=sandbox/'input';source.write_bytes(b'planted')
    with repo.operation() as lease:
        admitted=repo.admit('initial',{'data':(source,*identity(source))},operation_lease=lease)
        native=admitted['snapshot'];db.execute('INSERT INTO coverage VALUES(?,?,0,0,NULL)',(native,7));db.commit()
        intent={'contract_version':'LatticeScrubIntent/1.0','repository_id':repo.repository_id,
                'snapshot':native,'byte_count':7,'check_id':'b'*32,'checker_sha256':'c'*64}
        original_admit=repo.admit
        def failing(*a,**k):raise OSError('resolution acknowledgment failed')
        monkeypatch.setattr(repo,'admit',failing)
        with pytest.raises(OSError,match='acknowledgment'):
            scrub._check('d'*64,intent)
        assert calls==[]
        reads=repo.reads
        monkeypatch.setattr(repo,'admit',original_admit)
        assert scrub._check('d'*64,intent)==7
        # The target wasn't reread: only the new native resolution gets readback.
        assert repo.reads==reads+1 and calls
        assert db.execute('SELECT last_verified,checked_bytes FROM coverage').fetchone()[1]==7
        old=list(calls)
        state={'intents':{'d'*64:intent},'resolved':{'d'*64:document(repo.control/('scrub-resolution-'+'b'*32+'.json'))}}
        scrub.retire_resolved(state)
        assert calls==old and repo.reads==reads+1
    db.close()


def test_capture_classifies_before_directory_creation(sandbox,monkeypatch):
    from lattice.snapshot_capture import Capture, CaptureLimits
    from lattice.snapshot_index import InventoryLimits
    # Creation hook is the seam; census cleanup is outside this no-delete test.
    monkeypatch.setattr(Capture, 'reconcile', lambda self: None)
    environment(sandbox);source=sandbox/'source';source.mkdir();(source/'lattice.sqlite3').write_bytes(b'')
    home=sandbox/'control'/'online-job';home.mkdir()
    with operation(sandbox/'repository') as lease, closing(scope(sandbox,lease)) as s:
        calls=[];original=s.claim
        def claim(path,kind):
            assert not path.exists();calls.append((path,kind));return original(path,kind)
        s.claim=claim
        current=Capture(source,home,None,CaptureLimits(min_free_bytes=1),InventoryLimits(),'test',None,payload_scratch=s)
        try:
            assert calls==[(current.staging,'capture')]
            assert s.db.execute('SELECT dev,ino,ready FROM roots').fetchone()==(*((current.staging.stat().st_dev,current.staging.stat().st_ino)),0)
        finally:
            current.db.close()
        # Ordinary Backup/5 still creates no disposable classification.
        old=Capture(source,home,None,CaptureLimits(min_free_bytes=1),InventoryLimits(),'legacy',None)
        old.db.close();assert len(calls)==1


def test_native_dump_success_and_failure_classification(sandbox,monkeypatch):
    from lattice import snapshot_repository as native
    environment(sandbox);repo=RecordedRepository(sandbox)
    repo.binary=sandbox/'synthetic-restic';repo.kit=sandbox/'synthetic-kit';repo.inherited_fds=();repo.commands=0
    spawn = subprocess.Popen

    def launch(_command, **kwargs):
        roots = scratch.db.execute("SELECT ready FROM roots WHERE kind='dump'").fetchall()
        assert len(roots) == repo.commands
        assert roots.count((0,)) == 1
        status = 0 if repo.commands == 1 else 1
        child = (
            "import os, sys; os.write(1, b'synthetic dump'); "
            "os.write(2, b'synthetic diagnostic'); sys.exit(int(sys.argv[1]))"
        )
        return spawn([sys.executable, "-B", "-c", child, str(status)], **kwargs)

    monkeypatch.setattr(native.subprocess, "Popen", launch)
    with repo.operation() as lease, closing(scope(sandbox,lease)) as scratch:
        repo.payload_scratch=scratch
        first=Repository.run(repo,['dump','2'*64,'/payload'])
        with pytest.raises(native.NativeCommandFailure):
            Repository.run(repo,['dump','2'*64,'/payload'])
        roots=scratch.db.execute('SELECT path,ready FROM roots ORDER BY ready DESC').fetchall()
        assert roots[0]==(str(first.relative_to(repo.control)),1) and roots[1][1]==0
        scratch.authorize(authority(scratch));calls=[]
        scratch.retire(dispose=lambda *v:calls.append(v))
        assert calls==[(first,False)]
        for name, ready in roots:
            output = repo.control / name
            assert output.read_bytes() == b"synthetic dump"
            assert output.with_name("stderr").read_bytes() == b"synthetic diagnostic"
            result = document(output.with_name("result.json"))
            assert result["returncode"] == (0 if ready else 1)
            assert result["settled"] is True


def test_successor_submit_uses_native_root_after_payload_retirement(sandbox,monkeypatch):
    request,home,attempt=worker_fixture(sandbox)
    bridge.record_success(request,home,attempt)
    with operation(sandbox/'repository') as lease, closing(payload.PayloadScratch(sandbox/'repository',sandbox/'control','backup-'+JOB,bridge.payload_binding(request),lease)) as s:
        path=stage(s)
    original=payload.PayloadScratch.retire;calls=[]
    monkeypatch.setattr(payload.PayloadScratch,'retire',lambda self,**kw:original(self,**kw,dispose=lambda *v:calls.append(v)))
    controller=worker.BackupWorker(home.parent);controller.resume(JOB)
    path.rename(sandbox/'retained-retired-stage')
    source=sandbox/'next-source';source.mkdir();(source/'lattice.sqlite3').write_bytes(b'')
    backend={**request['backend'],'baseline':'2'*64}
    monkeypatch.setattr(bridge,'bind',lambda *a,**k:backend)
    launches=[];monkeypatch.setattr(controller,'_launch',lambda *a,**k:launches.append((a,k)))
    job=controller.submit(source,limits=worker.WorkerLimits(wall_seconds=30),capture_limits=worker.CaptureLimits(min_free_bytes=1),
        reason='warm successor',backend=backend,consumer={'independent':'required'})
    assert job != JOB and len(launches)==1
    assert worker._read(controller.home(job)/'request.json')['backend']['baseline']=='2'*64
    assert not path.exists() and controller.status(JOB)['state']=='complete'


def test_cleanup_error_remains_visible_without_erasing_success(sandbox,monkeypatch):
    request,home,attempt=worker_fixture(sandbox);bridge.record_success(request,home,attempt)
    with operation(sandbox/'repository') as lease, closing(payload.PayloadScratch(sandbox/'repository',sandbox/'control','backup-'+JOB,bridge.payload_binding(request),lease)) as s:
        path=stage(s)
    monkeypatch.setattr(payload.PayloadScratch,'retire',lambda *a,**k:(_ for _ in ()).throw(OSError('disposal unavailable')))
    controller=worker.BackupWorker(home.parent);controller.resume(JOB)
    status=controller.status(JOB)
    assert status['state']=='complete' and status['payload_retirement']['state']=='pending'
    assert 'disposal unavailable' in status['payload_retirement']['error']
    assert (path/'payload').exists()


def test_operation_lease_required_for_retirement(sandbox):
    environment(sandbox)
    with operation(sandbox/'repository') as lease:
        s=scope(sandbox,lease);stage(s);s.authorize(authority(s))
    try:
        with pytest.raises(OSError):
            s.retire(dispose=lambda *a:pytest.fail('retired outside exclusion'))
    finally:s.close()


def test_closed_scope_cannot_allocate_and_deadline_keeps_frontier(sandbox,monkeypatch):
    environment(sandbox)
    with operation(sandbox/'repository') as lease, closing(scope(sandbox,lease)) as s:
        root=stage(s);s.authorize(authority(s))
        assert s.retire(max_seconds=0,dispose=lambda *a:pytest.fail('deadline ignored'))['state']=='pending'
        fresh=s.control/('readback-'+'a'*32)
        with pytest.raises(OSError,match='closed to new allocation'):
            s.claim(fresh,'readback')
        assert not fresh.exists()
        calls=[];assert s.retire(dispose=lambda *v:calls.append(v))['state']=='retired'
        assert calls==[(root/'payload',False)]


def test_operator_reports_completed_retirement_without_recapture(sandbox,monkeypatch):
    from lattice import backup_operator as operator
    request,home,attempt=worker_fixture(sandbox)
    from lattice.native_settlement import source as admission_reference

    kit = sandbox / "kit"
    kit.mkdir()
    binary = kit / "restic"
    binary.write_bytes(b"identity fixture, never executed")
    atomic(kit / "recovery.json", {
        "repository_id": request["backend"]["repository_id"],
        "binary_sha256": sha(binary.read_bytes()),
    })
    backend = {
        "kind": bridge.KIND,
        "repository": request["backend"]["repository"],
        "control": request["backend"]["control"],
        "kit": str(kit),
    }
    qualification = sandbox / "closure-qualification.json"
    atomic(qualification, {
        "contract_version": "IsolatedClosureExperiment/1",
        "allocation_accounting": {},
    })
    reference, _ = admission_reference(qualification)
    config = {
        "contract_version": "BackupOperator/1.0",
        "source": request["source"],
        "control_root": str(home.parent),
        "reason": "retained retirement fixture",
        "worker_limits": {"wall_seconds": 30},
        "capture_limits": {"min_free_bytes": 1},
        "max_age_seconds": 3600,
        "volume_reservation_required": False,
        "backend": backend,
        "closure_qualification": str(qualification),
    }
    config_path = sandbox / "operator.json"
    atomic(config_path, config)
    _, config = operator.configuration(config_path)
    request.update(
        backend=bridge.bind(backend, Path(request["source"]), select_baseline=False),
        code=worker._code(),
        python={"executable": sys.executable, "version": sys.version, "sqlite": sqlite3.sqlite_version},
        consumer={
            "contract_version": "BackupOperatorRequest/1.0",
            "configuration": config,
            "closure_qualification": reference,
            "external_bindings": {str(qualification): reference["sha256"]},
        },
    )
    receipt_path = home / "attempts" / attempt / "result.json"
    receipt = document(receipt_path)
    receipt["backend"] = request["backend"]
    atomic(receipt_path, receipt)
    atomic(home / "request.json", request)
    bridge.record_success(request, home, attempt)

    monkeypatch.setattr(worker.BackupWorker, "_launch", lambda *a, **k: pytest.fail("completed operator job recaptured"))
    result = operator.resume(home.parent, JOB)
    assert result["control_root"] == str(home.parent)
    assert result["state"] == "complete"
    assert result["payload_retirement"]["state"] == "retired"
    assert not Path(request["source"]).exists()
