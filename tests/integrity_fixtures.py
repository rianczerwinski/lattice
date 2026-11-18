"""Shared tiny protected-domain fixture using delivered package mechanics."""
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
from lattice import installed_accounting
from lattice.production_writer_boundary import MARKER, _document, _identity
from lattice.restore_custody import KEY, inherited
from lattice.allocation_runtime.shared23 import SharedCatalog
from lattice.allocation_runtime.accounting22 import Inventory
from lattice.allocation_runtime.assembly23 import InheritedOwnership

def save(p,x):
    from lattice.canonical import canonical_bytes
    p.write_bytes(canonical_bytes(x))


@contextmanager
def scenario(root,monkeypatch,required=1,external=False,native_body=None,prepare=None):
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
    if prepare is not None:prepare(paths)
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
        source_root=str(source),recovery_reference='restic:'+'b'*64,repository_id=json.loads((paths['kit']/'recovery.json').read_bytes())['repository_id'],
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


