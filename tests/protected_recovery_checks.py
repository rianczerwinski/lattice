"""Small actual catalog/constructor/subprocess checks with a synthetic native body."""
from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
ROOT = ROOT/'source' if (ROOT/'source/lattice').is_dir() else ROOT
HELPERS = Path(os.environ.get('LATTICE_RESTORE_HELPERS',str(ROOT/'helpers'))).resolve(strict=True)
sys.path[:0] = [str(ROOT),str(HELPERS)]
from lattice import installed_accounting
from lattice.production_writer_boundary import MARKER, _document, _identity
from lattice.protected_recovery import recovery_scope
from lattice.restore_custody import KEY, inherited
from lattice.snapshot_repository import Repository, RepositoryLimits
from shared23 import SharedCatalog
from accounting22 import Inventory
from assembly23 import InheritedOwnership


def save(p,x):
    from lattice.canonical import canonical_bytes
    p.write_bytes(canonical_bytes(x))


def attach(spec):
    item=inherited(required=True)
    cat=SharedCatalog(**spec,lease=InheritedOwnership(spec['root'],item,inherited))
    monitor=SimpleNamespace(inventory=cat,ownership_fds=(item['fd'],),check=lambda:None,job=SimpleNamespace(max_spool_bytes=65536))
    return cat,monitor


@contextmanager
def scenario(root,monkeypatch,required=1,external=False,native_body=None):
    root.mkdir(exist_ok=True)
    paths={k:root/k for k in ('repository','kit','control','worker_root')}
    if external:paths['repository']=root.parent/(root.name+'-external-repository')
    for p in paths.values():p.mkdir()
    (paths['repository']/'locks').mkdir()
    (paths['worker_root']/'worker.lock').touch()
    events=root/'events';events.mkdir()
    binary=paths['kit']/'restic'
    binary.write_text('#!'+sys.executable+'\n'+f'''
import json,os,sys,time
from pathlib import Path
args=sys.argv[6:]
assert args==['cat','config'], 'unqualified native operation reached dispatch'
Path({str(events)!r},str(os.getpid())).write_text('active')
deadline=time.monotonic()+3
while len(list(Path({str(events)!r}).iterdir()))<{required}:
    assert time.monotonic()<deadline, 'concurrent recovery was serialized'
    time.sleep(.01)
print(json.dumps(dict(id='a'*64)))
''')
    if native_body is not None:binary.write_text('#!'+sys.executable+'\n'+native_body)
    binary.chmod(0o700)
    save(paths['kit']/'recovery.json',dict(repository_id='a'*64,binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest()))
    source=root/'source';source.mkdir()
    config=dict(source=str(source),backend=dict(kind='restic-online-v1',**{k:str(paths[k]) for k in ('repository','kit','control')}),
        control_root=str(paths['worker_root']),closure_qualification=str(root/'admission.json'),writer_boundary=str(paths['worker_root']/MARKER))
    config_path=root/'operator.json';save(config_path,config)
    required_names={n+'.py' for n in installed_accounting.SOURCES}|{'production_writer_boundary.py','backup_operator.py','scheduled_settings.py','backup_integrity.py','allocation_retirement.py','backup_worker.py','launchd_backup.py','backup_finalization.py','installed_accounting.py'}
    domain=dict(repository=str(paths['repository']),repository_identity=_identity(paths['repository']),
        control=str(paths['control']),control_identity=_identity(paths['control']),worker_root=str(paths['worker_root']),worker_identity=_identity(paths['worker_root']/'worker.lock',file=True))
    boundary=dict(mutation_boundary='all-supported-writers-before-effect',threat_model='cooperative-supported-launchers',
        runtime=str(Path(sys.prefix).parent.resolve()),package=str(ROOT/'lattice'),
        configuration=_document(config_path)[0],paths={k:dict(path=str(v),identity=_identity(v)) for k,v in paths.items()},
        sources={n:hashlib.sha256((ROOT/'lattice'/n).read_bytes()).hexdigest() for n in required_names})
    save(root/'admission.json',dict(contract_version='LatticeQuiescenceQualification/1.0',state='qualified',allocation_accounting=dict(domain=domain,supported_writers=boundary)))
    for p in paths.values():save(p/MARKER,dict(qualification=_document(root/'admission.json')[0]))
    request=dict(operator_config=dict(path=str(config_path),sha256=_document(config_path)[0]['sha256']),
        source_root=str(source),recovery_reference='restic:'+'b'*64,repository_id='a'*64,
        kit_manifest=dict(path=str(paths['kit']/'recovery.json'),sha256=_document(paths['kit']/'recovery.json')[0]['sha256']),
        raw_root=str(root/'raw'),restored_root=str(root/'restored'),evidence_root=str(root/'evidence'))
    request_path=root/'request.json';save(request_path,request)
    lease_path=root/'volume-lease';save(lease_path,dict(volume=root.stat().st_dev,owner='synthetic',plannedBytes=65536,reserveBytes=0,admittedFreeBytes=65536))
    fd=os.open(lease_path,os.O_RDWR);fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
    info=os.fstat(fd);item=dict(fd=fd,path=str(lease_path),device=info.st_dev,inode=info.st_ino)
    monkeypatch.setenv(KEY,json.dumps(item));monkeypatch.setenv('LATTICE_GUARDIAN_PID',str(os.getpgrp()))
    monkeypatch.setenv('LATTICE_RESTORE_FOREGROUND','1')
    index=root/'immutable-index.jsonl';index.write_text('')
    inventory=Inventory(root,index);inventory.sample()
    cat=SharedCatalog(root/'catalog',root=root,index=index,execution=str(root/'resource-admission.json'),lease=InheritedOwnership(root,item,inherited),baseline=inventory,lock_roots=(paths['repository']/'locks',) if external else ())
    monitor=SimpleNamespace(inventory=cat,ownership_fds=(fd,),check=lambda:None,job=SimpleNamespace(max_spool_bytes=65536))
    plan_path=root/'plan.json'
    save(plan_path,dict(action='native-restore',request=dict(path=str(request_path),sha256=_document(request_path)[0]['sha256']),
        package={'lattice.'+n:dict(path=str(ROOT/'lattice'/(n+'.py')),sha256=hashlib.sha256((ROOT/'lattice'/(n+'.py')).read_bytes()).hexdigest()) for n in installed_accounting.SOURCES}))
    resource_path=root/'resource-admission.json'
    save(resource_path,dict(plan_sha256=_document(plan_path)[0]['sha256'],unit='native-restore',shared_catalog=cat.spec(),monitored_ceiling=65536))
    spec=dict(request_reference=_document(request_path)[0],action='native-restore',authority=dict(plan=_document(plan_path)[0],admission=_document(resource_path)[0]))
    try:yield SimpleNamespace(root=root,paths=paths,cat=cat,monitor=monitor,spec=spec,fd=fd,request=request,request_path=request_path)
    finally:cat.close();os.close(fd)


def construct(s):
    return Repository(*(s.paths[k] for k in ('repository','kit','control')),limits=RepositoryLimits(min_free_bytes=1),inherited_fds=(s.fd,))


def test_actual_constructor_marked_control_and_native_body(tmp_path,monkeypatch):
    with scenario(tmp_path,monkeypatch) as s:
        with recovery_scope(s.cat,s.monitor,**s.spec) as coverage:
            repo=construct(s)
            assert repo.repository_id=='a'*64
            assert len(list((s.root/'events').iterdir()))==1
            rows=list(s.cat.db.execute("SELECT k FROM state WHERE k LIKE 'watch:%'"))
            assert any('/native-' in r[0] for r in rows), 'native output missing durable shared registration'
            original_popen=subprocess.Popen
            def prohibited(*args,**kwargs):
                pytest.fail('recovery coverage bypass reached prohibited native dispatch')
            monkeypatch.setattr(subprocess,'Popen',prohibited)
            with pytest.raises(OSError,match='native mutation'):
                repo.run(['backup','--json'])
            monkeypatch.setattr(subprocess,'Popen',original_popen)
            assert len(list((s.root/'events').iterdir()))==1,'recovery role dispatched a writer'
            with pytest.raises(OSError,match='outside admitted'):
                coverage.begin('route:test','x',(s.paths['repository']/'config',),route='repository.atomic')


@pytest.mark.parametrize('mode',['missing','stale','wrong-domain'])
def test_invalid_coverage_refuses_before_dispatch(tmp_path,monkeypatch,mode):
    with scenario(tmp_path,monkeypatch) as s:
        if mode=='missing':
            with pytest.raises(OSError,match='unmediated'):
                construct(s)
        elif mode=='stale':
            s.request_path.write_text(s.request_path.read_text()+' ')
            with pytest.raises(OSError,match='request changed'):
                with recovery_scope(s.cat,s.monitor,**s.spec):construct(s)
        else:
            with recovery_scope(s.cat,s.monitor,**s.spec):
                with pytest.raises(OSError,match='entry domain differs'):
                    Repository(s.paths['repository'],s.paths['kit'],s.root/'other-control',inherited_fds=(s.fd,))
        assert not list((s.root/'events').iterdir()), 'invalid coverage reached native dispatch'
        assert not list(s.paths['control'].glob('native-*')), 'invalid coverage allocated native control'


def test_two_recoveries_with_existing_repository_exclusion(tmp_path,monkeypatch):
    with scenario(tmp_path,monkeypatch,required=2) as s:
        # Independent exclusive repository owner remains live throughout both
        # reads. Acquiring a mutation lease here must fail, never serialize.
        excluded=os.open(s.paths['repository'],os.O_RDONLY|os.O_DIRECTORY)
        fcntl.flock(excluded,fcntl.LOCK_EX|fcntl.LOCK_NB)
        code='import sys;sys.path[:0]='+repr([str(ROOT),str(HELPERS),str(ROOT/'tests')])+'''
from protected_recovery_checks import attach
from recovery_coverage23 import install
import writer22
from lattice.snapshot_repository import Repository,RepositoryLimits
'''+f'''
cat,monitor=attach({s.cat.spec()!r})
writer22._ACTIVE=monitor
install({s.spec!r})
Repository({str(s.paths['repository'])!r},{str(s.paths['kit'])!r},{str(s.paths['control'])!r},limits=RepositoryLimits(min_free_bytes=1),inherited_fds=({s.fd},))
cat.close()
'''
        procs=[]
        try:
            for _ in range(2):procs.append(subprocess.Popen([sys.executable,'-I','-B','-c',code],pass_fds=(s.fd,),stdout=subprocess.PIPE,stderr=subprocess.PIPE))
            results=[p.communicate(timeout=6) for p in procs]
            assert [p.returncode for p in procs]==[0,0], 'concurrent recovery refused or acquired repository mutation lease: '+repr(results)
            assert len(list((s.root/'events').iterdir()))==2,'concurrent recovery did not dispatch both readers'
        finally:
            for p in procs:
                if p.poll() is None:p.kill();p.wait()
            os.close(excluded)


@pytest.mark.parametrize('action',['native-restore','native-verify','native-continue'])
def test_supervision_installs_bound_role_before_child_prefix(tmp_path,monkeypatch,action):
    import restore23
    from lattice.allocation_retirement import _ACTIVE
    from lattice import backup_operator
    with scenario(tmp_path,monkeypatch) as s:
        plan_path=Path(s.spec['authority']['plan']['ref'])
        resource_path=Path(s.spec['authority']['admission']['ref'])
        plan=json.loads(plan_path.read_bytes());plan['action']=action
        scopes=[str(s.root/'provider-home')] if action=='native-continue' else []
        plan['provider_scopes']=scopes;save(plan_path,plan)
        resource=json.loads(resource_path.read_bytes());resource['unit']=action
        resource['plan_sha256']=_document(plan_path)[0]['sha256'];save(resource_path,resource)
        authority=dict(plan=_document(plan_path)[0],admission=_document(resource_path)[0])
        children=SimpleNamespace(catalog=s.cat,lease=inherited(required=True),owned_fds=(s.fd,))
        supervisor=restore23.RestoreSupervision(children,s.monitor,s.request_path,action=action,provider_scopes=scopes,recovery_authority=authority)
        monkeypatch.setattr(backup_operator,'configuration',lambda path:(None,_document(path)[1]))
        try:
            supervisor.prepare(s.request_path,s.request,dict(operator_config=Path(s.request['operator_config']['path'])))
            assert _ACTIVE.get().action==action,'recovery coverage missing before protected writes'
            assert 'recovery_coverage23' in supervisor.recovery_prefix()
            assert supervisor.service_prefix().index('recovery_coverage23') < supervisor.service_prefix().index('install_provider')
            # The control marker must remain immutable; no broad native watch.
            assert s.cat.get('watch:'+str(s.paths['control'])) is None
        finally:
            if supervisor.recovery_context is not None:supervisor.recovery_context.__exit__(None,None,None)
