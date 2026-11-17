"""H6 source availability at the real dispatch/qualifier/recovery boundary.

Only OS observation is substituted, at provider/verifier methods. Runtime,
request/launch/backend validation, qualification, locks and H6 assembly are real.
The verifier stops the test before any closure acceptance or success authority.
"""
from contextlib import closing
from dataclasses import asdict
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import sys
import time
from types import SimpleNamespace

import pytest

from lattice import backup_worker as worker, backup_repository as bridge
from lattice import installed_accounting as installed, launchd_backup as dispatch
from lattice import recovered_quiescence as recovery, launchd_closure as closure
from lattice.allocation_members import MemberAccounting
from lattice.backup_allocation import AllocationLedger
from lattice.canonical import canonical_bytes
from lattice.native_settlement import source
from lattice.repository_operation import operation
from lattice.snapshot_repository import RepositoryLimits


def write(path, body):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(canonical_bytes(body))


@pytest.fixture
def retained(tmp_path, monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError('H6 attempted redispatch or external execution')
    monkeypatch.setattr(worker.BackupWorker, '_launch', forbidden)
    monkeypatch.setattr(bridge, 'capture', forbidden)
    monkeypatch.setattr(dispatch.LaunchdAdapter, 'launch', forbidden)
    monkeypatch.setattr(dispatch.subprocess, 'run', forbidden)
    monkeypatch.setattr(dispatch.subprocess, 'Popen', forbidden)
    repo, control, jobs, src, kit = (tmp_path/n for n in ('repo','control','jobs','source','kit'))
    for p in (repo,control,jobs,src,kit):
        p.mkdir()
    with closing(sqlite3.connect(src/'lattice.sqlite3')) as db:
        db.execute('CREATE TABLE original(value TEXT)')
    # A local inert binary is hashed by the real backend validator, never run.
    (kit/'restic').write_bytes(b'inert boundary fixture; never executed\n')
    write(kit/'recovery.json',dict(repository_id='c'*64,
        binary_sha256=worker._digest(kit/'restic')))
    external=tmp_path/'operator-binding';external.write_bytes(b'immutable operator bytes')
    job, aid = 'a'*32, 'b'*32
    home=jobs/job;attempt=home/'attempts'/aid;attempt.mkdir(parents=True)
    (home/'tmp').mkdir()
    request=dict(job_id=job,source=str(src),source_identity=worker._input_identity(src),
        code=worker._code(),python=dict(executable=sys.executable,version=sys.version,sqlite=sqlite3.sqlite_version),
        backend=bridge.bind(dict(kind=bridge.KIND,repository=str(repo),control=str(control),kit=str(kit),
            limits=asdict(RepositoryLimits())),src,select_baseline=False),
        limits=dict(max_volume_growth_bytes=1024**3,rss_freshness_seconds=6.0),
        consumer=dict(external_bindings={str(external):worker._digest(external)}))
    write(home/'request.json',request)
    request_ref=source(home/'request.json')[0]
    write(attempt/'launch.json',dict(attempt_id=aid,lifetime_route=dispatch.ROUTE,
        request_sha256=request_ref['sha256']))
    (attempt/'job.plist').write_bytes(b'bound inert dispatch definition; never submitted\n')
    write(attempt/'dispatch-intent.json',dict(contract_version=dispatch.CONTRACT,route=dispatch.ROUTE,
        attempt_id=aid,job_id=job,home=str(home),request_sha256=request_ref['sha256'],
        launch_sha256=worker._digest(attempt/'launch.json'),definition_sha256=worker._digest(attempt/'job.plist'),
        python_sha256=worker._digest(Path(sys.executable).resolve())))
    write(home/'status.json',dict(state='refused',attempt_id=aid,reason='retained unknown execution'))
    scope=control/'unresolved-native';scope.mkdir();payload=scope/'partial';payload.write_bytes(b'initial')
    ledger_home=control/('allocation-capture-'+job)
    roots={repo:'native-repository',control:'control',jobs:'control'}
    qualification=tmp_path/'synthetic-qualification.json'
    # Both actual production implementation identities are bound by the real
    # qualification reader. This planted document grants no OS qualification.
    with recovery.worker_ownership(jobs/'worker.lock') as owner, operation(repo) as lease:
        package=Path(installed.__file__).resolve().parent
        domain=dict(repository=str(repo),repository_identity=list(lease.identity),control=str(control),
            control_identity=[control.stat().st_dev,control.stat().st_ino],worker_root=str(jobs),
            worker_identity=owner.identity)
        write(qualification,dict(contract_version=recovery.QUALIFICATION,state='qualified',platform=sys.platform,
            recovery_contract=recovery.CONTRACT,route=bridge.KIND,properties=sorted(recovery.REQUIRED_PROPERTIES),
            provider=closure.LaunchdClosureProvider.identity,verifier=closure.DarwinClosureVerifier.identity,
            proof_limit='Synthetic input; actual OS observer/verifier are replaced only at their invocation boundary.',
            allocation_accounting=dict(contract_version=installed.CONTRACT,domain=domain,
                legacy_coexistence='all-relevant-launchers-mediated-or-excluded',closed_scopes=[],
                sources={n+'.py':hashlib.sha256((package/(n+'.py')).read_bytes()).hexdigest() for n in installed.SOURCES})))
        reference=source(qualification)[0]
        write(attempt/'finalizer-intent.json',dict(request=request_ref,attempt_id=aid,qualification=reference))
        with closing(AllocationLedger(ledger_home,roots=roots,excluded=(ledger_home,),volatile_roots=(home,),
                execution='capture-'+job,lease=lease,repository=repo,persistent_journal=True)) as ledger:
            while not ledger.inventory_step():
                pass
            # Exercise bound() unpatched with a valid source before removing it.
            assert dispatch.bound(home,aid)[1]==request
            qualifier=installed.InstalledQualifier(ledger,request,attempt,owner.fd,role='capture')
            MemberAccounting(ledger,qualifier)
            baseline=ledger.baseline
            key='native:command:'+'e'*32
            registration=dict(home=str(scope),scopes=[str(scope)],attempt_id=aid,
                execution=ledger.execution,baseline=baseline,command_state='intent',registration_id='e'*32)
            ledger.put('native_attempt',aid)
            ledger.put(key,json.dumps(registration))
            ledger.put('command-lineage:'+aid,json.dumps(dict(attempt=aid,count=0,head=None)))
            ledger.db.commit()
    payload.write_bytes(b'positive retained partial bytes\n'*256)
    return SimpleNamespace(**locals())


class VerifierBoundaryReached(Exception):
    pass


@pytest.mark.parametrize('availability',['unavailable','replaced'])
def test_h6_reaches_provider_and_verifier_without_source_or_redispatch(retained,monkeypatch,availability):
    a=retained;reached=[]
    original_status=(a.home/'status.json').read_bytes()
    a.src.rename(a.tmp_path/'retained-offline-source')
    if availability=='replaced':
        a.src.mkdir()
        with closing(sqlite3.connect(a.src/'lattice.sqlite3')) as db:
            db.execute('CREATE TABLE replacement(value TEXT)')
    def observe(provider,binding,ownership):
        reached.append('provider')
        assert binding['baseline']==a.baseline and binding['predecessor']['attempt_id']==a.aid
        assert binding['request']==a.request_ref
        return dict(contract_version=recovery.CONTRACT,binding_sha256=recovery.digest(recovery.canonical(binding)),
            ownership=ownership,qualification=a.reference,started_monotonic=time.monotonic(),finished_monotonic=time.monotonic(),
            writer_coverage='complete',descriptor_coverage='complete',unknown_holders=[],remaining_writers=[],
            closed_registrations=[k for k,_ in binding['registrations']],closed_scopes=recovery._scopes(binding),current_rss_bytes=123)
    def verify(verifier,evidence,binding,ownership):
        reached.append('verifier')
        assert evidence['qualification']==a.reference
        raise VerifierBoundaryReached('No OS closure is accepted by this test')
    monkeypatch.setattr(closure.LaunchdClosureProvider,'observe',observe)
    monkeypatch.setattr(closure.DarwinClosureVerifier,'verify',verify)
    error=None
    with recovery.worker_ownership(a.jobs/'worker.lock') as owner, operation(a.repo) as lease:
        from lattice.backup_finalization import recovery_dependencies
        try:
            recovery.recover_before_dispatch(a.home,a.request,owner,lease,
                dependencies=recovery_dependencies(a.home,a.reference))
        except (OSError,VerifierBoundaryReached) as exc:
            error=exc
    assert reached==['provider','verifier'], f'H6 must reach provider/verifier without live source; reached={reached}, error={error!r}'
    assert isinstance(error,VerifierBoundaryReached)
    assert (a.home/'status.json').read_bytes()==original_status
    assert not (a.home/'recovered-quiescence-ack.json').exists()
    assert not (a.home/'native-success.json').exists()
    with closing(sqlite3.connect((a.ledger_home/'ledger.sqlite3').as_uri()+'?mode=ro',uri=True)) as db:
        assert db.execute('SELECT v FROM state WHERE k=?',(a.key,)).fetchone() is not None
        assert db.execute("SELECT v FROM state WHERE k='baseline'").fetchone()[0]==a.baseline
        assert db.execute('SELECT base,amount FROM files WHERE path=?',(str(a.payload),)).fetchone()[1]>=a.payload.stat().st_size


@pytest.mark.parametrize('role',['capture','supervisor'])
def test_live_writer_roles_still_require_source(retained,role):
    a=retained
    a.src.rename(a.tmp_path/'retained-offline-source')
    with recovery.worker_ownership(a.jobs/'worker.lock') as owner, operation(a.repo) as lease:
        with closing(AllocationLedger(a.ledger_home,roots=a.roots,excluded=(a.ledger_home,),volatile_roots=(a.home,),
                execution='capture-'+a.job,lease=lease,repository=a.repo,persistent_journal=True)) as ledger:
            with pytest.raises(FileNotFoundError):
                installed.InstalledQualifier(ledger,a.request,a.attempt,owner.fd,role=role)


@pytest.mark.parametrize('fault,diagnostic',[
    ('definition','immutable request/runtime/definition'),
    ('runtime','code/runtime binding'),
    ('backend','retained repository backend binding'),
    ('external','operator external binding'),
    ('qualification','closure qualification'),
    ('worker','live worker exclusion'),
])
def test_finalizer_source_exception_preserves_other_checks(retained,fault,diagnostic):
    a=retained
    a.src.rename(a.tmp_path/'retained-offline-source')
    # Each fault is introduced after the valid capture qualifier has accepted.
    if fault=='definition':
        (a.attempt/'job.plist').write_bytes(b'changed definition')
    elif fault=='runtime':
        a.request['code']={}
        write(a.home/'request.json',a.request)
        launch=source(a.attempt/'launch.json')[1];launch['request_sha256']=worker._digest(a.home/'request.json')
        write(a.attempt/'launch.json',launch)
        intent=source(a.attempt/'dispatch-intent.json')[1]
        intent.update(request_sha256=worker._digest(a.home/'request.json'),launch_sha256=worker._digest(a.attempt/'launch.json'))
        write(a.attempt/'dispatch-intent.json',intent)
    elif fault=='backend':
        settings=json.loads((a.kit/'recovery.json').read_bytes());settings['repository_id']='d'*64
        write(a.kit/'recovery.json',settings)
    elif fault=='external':
        a.external.write_bytes(b'changed operator bytes')
    elif fault=='qualification':
        document=json.loads(a.qualification.read_bytes());document['state']='unqualified'
        write(a.qualification,document)
    with recovery.worker_ownership(a.jobs/'worker.lock') as owner, operation(a.repo) as lease:
        with closing(AllocationLedger(a.ledger_home,roots=a.roots,excluded=(a.ledger_home,),volatile_roots=(a.home,),
                execution='capture-'+a.job,lease=lease,repository=a.repo,persistent_journal=True)) as ledger:
            fd=owner.fd
            if fault=='worker':
                fd=os.open(a.external,os.O_RDWR)
            try:
                with pytest.raises(OSError,match=diagnostic):
                    installed.InstalledQualifier(ledger,a.request,a.attempt,fd,role='finalizer')
            finally:
                if fd!=owner.fd:
                    os.close(fd)
