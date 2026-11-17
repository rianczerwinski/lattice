"""Bounded local process fixtures. No service, provider or Restic is executed."""
from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from types import SimpleNamespace

SOURCE = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(SOURCE), os.environ.get('LATTICE_RESTORE_HELPERS',str(SOURCE/'helpers')), str(SOURCE/'ops')]
import lease21
import qualify_restore_native as native
import restore23
from lattice.restore_custody import KEY, inherited


def save(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True)+'\n')


def wait_for(path, seconds=5):
    end = time.monotonic()+seconds
    while time.monotonic() < end:
        if path.exists():
            return True
        time.sleep(.02)
    return False


def setup(root):
    os.environ['LATTICE_GUARDIAN_PID'] = str(os.getpgrp())
    item = inherited(required=True)
    private = root/'private'
    private.mkdir(exist_ok=True)
    fd = os.open(private, os.O_RDONLY|os.O_DIRECTORY)
    fcntl.flock(fd, fcntl.LOCK_EX|fcntl.LOCK_NB)
    return item, fd


def catalog(root, item, domain=None):
    from accounting22 import Inventory
    from shared23 import SharedCatalog
    from assembly23 import InheritedOwnership
    index=root/'immutable-index.jsonl'
    index.write_text('')
    baseline=Inventory(domain or root,index)
    baseline.sample()
    return SharedCatalog(root/'catalog', root=domain or root,index=index,execution=str(root),
        lease=InheritedOwnership(domain or root,item,lease21.inherited),baseline=baseline)


class BoundaryChildren:
    """Substitute installed import/bootstrap and accounting only.

    The real adapter constructs argv/environment/descriptors. Real Popen and
    Completion retain the process/group/lock boundaries under assessment.
    """
    def __init__(self, root, item, private_fd, inventory, bootstrap=''):
        self.catalog, self.lease = inventory, item
        self.owned_fds = (private_fd,)
        self.root, self.bootstrap = root, bootstrap
        self.completions={}

    def launch(self, command, *, allocation_scopes, **kwargs):
        from lifecycle23 import Completion
        command=list(command)
        command[4] = 'import sys;sys.path[:0]='+repr([str(SOURCE),os.environ.get('LATTICE_RESTORE_HELPERS',str(SOURCE/'helpers')),str(SOURCE/'ops'),str(SOURCE/'tests')])+'\n'+self.bootstrap+command[4]
        home=self.root/('completion-'+str(len(self.completions)))
        self.catalog.watch(home,tree=True)
        completion=Completion(self.catalog,home,os.getpgrp())
        home.mkdir()
        process=subprocess.Popen(command,**kwargs)
        completion.started(process)
        self.completions[process]=completion
        return process

    def finish(self, process):
        self.completions[process].finish(process)

    def stop(self, process):
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=2)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=2)


def supervision(root, item, private_fd, inventory, action, files, bootstrap=''):
    request=root/'request.json'
    request.write_text('{}')
    children=BoundaryChildren(root,item,private_fd,inventory,bootstrap)
    monitor=SimpleNamespace(inventory=inventory,check=lambda:None)
    value=restore23.RestoreSupervision(children,monitor,request,action=action,provider_scopes=(root/'provider-home',))
    # Output registration is tested by the retained adapter checks. These cases
    # isolate live inheritance/lifetime from immutable membership preparation.
    value.files=files
    value.evidence=root
    value.prepared=True
    return value


def cli(root):
    item,private_fd=setup(root)
    inventory=catalog(root,item)
    repo,kit,control=(root/name for name in ('repo','kit','control'))
    for path in (repo,kit,control):
        path.mkdir()
    executable=kit/'restic'
    # This local executable implements only the constructor's `cat config`.
    # Its allocating descendant carries the inherited reservation, then exits
    # on an explicit file gate (with an unconditional bounded escape).
    code='''import json,os,sys,time
from pathlib import Path
fd=int(sys.argv[1]);root=Path(sys.argv[2]);os.fstat(fd)
target=os.fork()
if target==0:
    payload=bytearray(1024*1024)
    (root/'descendant.json').write_text(json.dumps(dict(pid=os.getpid(),pgid=os.getpgrp(),fd=fd)))
    end=time.monotonic()+10
    while not (root/'release').exists() and time.monotonic()<end:time.sleep(.02)
    os._exit(0)
print(json.dumps(dict(id='a'*64)),flush=True)
'''
    executable.write_text('#!'+sys.executable+'\nimport sys\nsys.argv='+repr(['fixture',str(item['fd']),str(root)])+'\n'+code)
    executable.chmod(0o700)
    import hashlib
    from lattice.canonical import canonical_bytes
    (kit/'recovery.json').write_bytes(canonical_bytes(dict(binary_sha256=hashlib.sha256(executable.read_bytes()).hexdigest(),repository_id='a'*64)))
    runtime=root/'runtime'
    (runtime/'.venv/bin').mkdir(parents=True)
    python=runtime/'.venv/bin/python'
    python.write_text('#!'+sys.executable+'\nimport os,sys\nos.execv('+repr(sys.executable)+',['+repr(sys.executable)+',*sys.argv[1:]])\n')
    python.chmod(0o700)
    operator=root/'operator.json'
    # Settings/catalog selection are outside this custody case. The actual CLI
    # parser, handler, repository_store and Repository constructor remain real.
    bootstrap='''import lattice.backup_recovery as recovery
recovery.settings=lambda **kw: {'backend': '''+repr(dict(kind='restic-online-v1',repository=str(repo),kit=str(kit),control=str(control),limits=dict(min_free_bytes=1,command_seconds=5)))+'''}
recovery.limits=lambda op:(None,None)
def stop_at_native_selection(*args,**kwargs):raise RuntimeError('synthetic boundary after constructor')
recovery.native_candidate=stop_at_native_selection
'''
    files=dict(installed_lattice=Path(sys.executable),runtime_manifest=runtime/'runtime.json',operator_config=operator)
    owner=supervision(root,item,private_fd,inventory,'native-restore',files,bootstrap)
    request=dict(recovery_reference='restic:'+'b'*64,restored_root=str(root/'restored'),raw_root=str(root/'raw'))
    error=None
    try:
        owner.run_json(native.restore_command(request,files),environment={**os.environ,'LATTICE_DATA_DIR':str(root/'source')})
    except BaseException as exc:
        error=repr(exc)
    finally:
        inventory.close()
        os.close(private_fd)
    return dict(error=error,descendant_ready=wait_for(root/'descendant.json',.5),
                request=request,source=str(SOURCE))


def provider(root):
    item,private_fd=setup(root)
    inventory=catalog(root,item)
    runtime=root/'runtime'
    (runtime/'.venv/bin').mkdir(parents=True)
    python=runtime/'.venv/bin/python'
    python.write_text('#!'+sys.executable+'\nimport os,sys\nos.execv('+repr(sys.executable)+',['+repr(sys.executable)+',*sys.argv[1:]])\n')
    python.chmod(0o700)
    files=dict(runtime_manifest=runtime/'runtime.json',retirement_config=root/'retirement.json')
    # Execute the actual private_server prefix and provider hook. Replace only
    # the ASGI application's body; no socket or service is started.
    bootstrap='''from pathlib import Path
from types import SimpleNamespace
import custody_worker as fixture
import writer22
item=fixture.inherited(required=True)
root=Path('''+repr(str(root))+''')
private_fd='''+str(private_fd)+'''
inventory=fixture.catalog(root/'service-accounting',item,domain=root)
writer22._ACTIVE=SimpleNamespace(inventory=inventory,ownership_fds=(item['fd'],private_fd),check=lambda:None)
'''
    (root/'service-accounting').mkdir()
    owner=supervision(root,item,private_fd,inventory,'native-continue',files,bootstrap)
    original=owner.children.launch
    provider_code='''import os,time,json
from pathlib import Path
root=Path('''+repr(str(root))+''')
os.fstat('''+str(item['fd'])+''')
(root/'provider-started.json').write_text(json.dumps(dict(pid=os.getpid(),pgid=os.getpgrp())))
end=time.monotonic()+10
while not (root/'allocate-provider').exists() and time.monotonic()<end:time.sleep(.02)
payload=bytearray(32*1024*1024)
(root/'provider-ready.json').write_text(json.dumps(dict(pid=os.getpid(),pgid=os.getpgrp(),bytes=len(payload))))
end=time.monotonic()+8
while not (root/'release-provider').exists() and time.monotonic()<end:time.sleep(.02)
'''
    descendant_code='''import os,time,json
os.close(1);os.close(2)
from pathlib import Path
root=Path('''+repr(str(root))+''')
os.fstat('''+str(item['fd'])+''')
(root/'provider-descendant.json').write_text(json.dumps(dict(pid=os.getpid(),pgid=os.getpgrp())))
end=time.monotonic()+8
while not (root/'release-descendant').exists() and time.monotonic()<end:time.sleep(.02)
'''
    fault='import os,sys,time; from pathlib import Path; os.spawnv(os.P_NOWAIT,sys.executable,[sys.executable,"-I","-B","-c",'+repr(descendant_code)+']); root=Path('+repr(str(root))+'); end=time.monotonic()+5\nwhile not (root/"provider-descendant.json").exists() and time.monotonic()<end:time.sleep(.02)\n'
    service_code='''from lattice.execution import process as transport
import subprocess,sys,os,json,time
from pathlib import Path
root=Path('''+repr(str(root))+''')
env=dict(os.environ,CODEX_HOME=str(root/'provider-home'))
with transport._owned_process([sys.executable,'-I','-B','-c','''+repr(provider_code)+'''],has_input=False,cwd=root,env=env) as (proc,stop):
    proc.communicate(timeout=10)
# A direct provider exit must not settle its surviving allocating descendant.
fault='''+repr(fault)+'''
refused=False
try:
    with transport._owned_process([sys.executable,'-I','-B','-c',fault],has_input=False,cwd=root,env=env) as (proc,stop):
        proc.communicate(timeout=5)
except RuntimeError as exc:
    refused='descendants not settled' in str(exc)
(root/'provider-settlement.json').write_text(json.dumps(dict(refused=refused)))
'''
    # os.spawnv inherits only descriptors marked inheritable in the synthetic
    # provider. Popen(pass_fds=...) marks those descriptors for this exec.
    def launch(command, **kwargs):
        command=list(command)
        prefix=owner.service_prefix()
        assert command[4].startswith(prefix), 'private startup omitted provider hook'
        command[4]=prefix+service_code
        return original(command,**kwargs)
    owner.children.launch=launch
    process=native.private_server(dict(source_root=str(root/'source'),restored_root=str(root/'restored')),files,dict(runtime_id='synthetic'),0,root,supervision=owner)
    from group_observation17 import GroupMonitor
    from group_observation17 import observe_group
    monitor=None
    observation=None
    completed=False
    try:
        # Cold isolated imports can outlast the former 12-second startup bound.
        # Inspect readiness independently: a late start must not be hidden by a
        # short-circuited `started and wait_for(...)` result.
        started=wait_for(root/'provider-started.json',24)
        baseline=observe_group(os.getpgrp())
        if baseline['errors']:
            raise RuntimeError('provider fixture baseline unavailable: '+repr(baseline['errors']))
        rss_limit=sum(row['rss_bytes'] for row in baseline['processes'])+16*1024**2
        monitor=GroupMonitor(os.getpgrp(),time.monotonic(),rss_limit,cadence=.02)
        (root/'allocate-provider').touch()
        ready=wait_for(root/'provider-ready.json')
        refusal=None
        end=time.monotonic()+3
        while time.monotonic()<end:
            refusal=monitor.tick(time.monotonic()) or refusal
            observation=monitor.status(time.monotonic())
            rows=observation.get('processes') or []
            child=json.loads((root/'provider-ready.json').read_bytes()) if ready else {}
            if refusal and any(p['pid']==child.get('pid') and p['rss_bytes']>=24*1024**2 for p in rows):
                break
            time.sleep(.02)
        (root/'release-provider').touch()
        settled=wait_for(root/'provider-settlement.json',8)
        process.wait(timeout=5)
        outcome=dict(started=started,ready=ready,settled=settled,refusal=refusal,observation=observation,
            baseline=baseline,rss_limit=rss_limit,
            provider=json.loads((root/'provider-ready.json').read_bytes()) if ready else None,
            settlement=json.loads((root/'provider-settlement.json').read_bytes()) if settled else None,
            returncode=process.returncode)
        try:
            owner.stop_server(process)
        except RuntimeError as exc:
            outcome['server_refused']='descendants not settled' in str(exc)
        else:
            outcome['server_refused']=False
        completed=True
        return outcome
    finally:
        (root/'allocate-provider').touch()
        (root/'release-provider').touch()
        if not completed:
            (root/'release-descendant').touch()
        owner.children.stop(process)
        if monitor is not None:
            monitor.close()
        inventory.close()
        os.close(private_fd)


def main():
    unit,root=sys.argv[1],Path(sys.argv[2])
    try:
        result=globals()[unit](root)
        save(root/'worker-result.json',result)
    except BaseException as exc:
        import traceback
        save(root/'worker-failure.json',dict(error=repr(exc),traceback=traceback.format_exc()))
        raise


if __name__=='__main__':
    main()
