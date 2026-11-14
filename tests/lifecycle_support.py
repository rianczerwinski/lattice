"""Shared synthetic lifecycle facts; no platform or installed qualification.

The real ledger, locks, finalizer, publication readers and catalog run below.
Only closure observation, receipt readback and external dispatch are doubles.
SQLite journals are retained and payload removal changes visibility only.
"""
from contextlib import closing
import copy
import json
import os
from pathlib import Path
import sqlite3
import sys
import time
from types import SimpleNamespace

import pytest

from lattice import backup_allocation as a, backup_finalization as z
from lattice import backup_worker as w, backup_repository as r
from lattice import payload_retirement as p, payload_scratch as s
from lattice import finalization_tail as t, recovered_quiescence as q
from lattice.repository_operation import operation
from lattice.native_settlement import source


_EFFECT_GUARDS = 0
_BLOCKED = {'os.remove', 'os.rmdir', 'subprocess.Popen', 'os.system', 'os.fork',
    'os.forkpty', 'os.posix_spawn', 'os.exec', 'os.kill', 'os.killpg',
    'socket.connect', 'socket.bind', 'socket.getaddrinfo', 'ctypes.dlopen'}


def _audit_effect(event, arguments):
    if _EFFECT_GUARDS and event in _BLOCKED:
        raise AssertionError('synthetic lifecycle test prohibited effect: '+event)


sys.addaudithook(_audit_effect)


@pytest.fixture
def no_execution(monkeypatch):
    """Deny external effects even through references saved before patching."""
    global _EFFECT_GUARDS
    _EFFECT_GUARDS += 1
    def forbidden(*args, **kwargs):
        raise AssertionError('synthetic lifecycle test attempted external execution')
    monkeypatch.setattr(w.subprocess, 'Popen', forbidden)
    monkeypatch.setattr(w.subprocess, 'run', forbidden)
    monkeypatch.setattr(w.BackupWorker, '_launch', forbidden)
    monkeypatch.setattr(os, 'kill', forbidden)
    monkeypatch.setattr(os, 'killpg', forbidden)
    monkeypatch.setattr(a, 'native_unlinked', forbidden)
    monkeypatch.setattr(a, 'native_group_absent', forbidden)
    try:
        yield
    finally:
        _EFFECT_GUARDS -= 1


def write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(q.canonical(value))

class Provider:
    identity = 'synthetic-provider-only:not-platform-qualification'
    def __init__(self):
        self.calls = 0
        self.mutate = lambda value: None
    def observe(self, binding, ownership):
        self.calls += 1
        value = dict(contract_version=q.CONTRACT, binding_sha256=q.digest(q.canonical(binding)),
            ownership=copy.deepcopy(ownership), qualification=self.qualification,
            started_monotonic=time.monotonic(), finished_monotonic=time.monotonic(),
            writer_coverage='complete', descriptor_coverage='complete',
            unknown_holders=[], remaining_writers=[],
            closed_registrations=[key for key, _ in binding['registrations']],
            closed_scopes=q._scopes(binding), current_rss_bytes=12345)
        self.mutate(value)
        return value

class Verifier:
    identity = 'separate-synthetic-facts-verifier:not-platform-qualification'
    def __init__(self):
        self.calls = 0
        self.live_holders = []
    def verify(self, evidence, binding, ownership):
        self.calls += 1
        # Independent fixture facts, not a second endorsement of provider flags.
        return not self.live_holders and evidence['ownership']['challenge'] == ownership['challenge']

@pytest.fixture
def f(tmp_path, disposal):
    repo, control, root = [tmp_path/name for name in ('repository', 'control', 'worker')]
    repo.mkdir(); control.mkdir(); root.mkdir()
    worker = w.BackupWorker(root)
    job, attempt = 'a'*32, 'b'*32
    home = worker.home(job); home.mkdir()
    request = dict(job_id=job, backend=dict(kind='restic-online-v1', repository=str(repo),
        repository_id='c'*64, control=str(control)))
    write(home/'request.json', request)
    write(root/'active.json', dict(job_id=job))
    status = dict(state='refused', attempt_id=attempt, refusal='historical resource observation gap',
        resource_observation=dict(started_monotonic=1, finished_monotonic=2, rss_peak_bytes=7654321),
        uncertain_effects=['native command result not durably known'], latest_durable_checkpoint='preserved')
    write(home/'status.json', status)
    write(home/'checkpoint.json', dict(completed=['sealed-image','copied-rows'], pending='native-publication'))
    ledger_home = control/('allocation-capture-'+job)
    with operation(repo) as lease:
        with closing(a.AllocationLedger(ledger_home, roots={repo:'native-repository',control:'control',root:'control'},
                execution='capture-'+job, lease=lease, repository=repo, excluded=(ledger_home,))) as ledger:
            while not ledger.inventory_step():
                pass
            guardian = dict(contract_version='LatticeImportGuardian/1.0', settlement_id=attempt,
                execution=ledger.execution, baseline=ledger.baseline, pgid=4321,
                importer_pid=4322,parent_pid=1,supervision=str(control/'supervision.json'))
            ledger.native_guardian = guardian
            ledger.put('native_attempt', attempt)
            # A pre-existing completed round is planted independently. Recovery
            # must append to its chain without changing its bytes or count.
            previous = q.canonical(dict(command='already completed', checkpoint='sealed-image')).decode()
            prior = dict(attempt=attempt,count=1,head=q.digest(previous.encode()))
            ledger.db.execute('INSERT INTO command_history VALUES(?,?,?)',('prior',attempt,previous))
            ledger.put('command-lineage:'+attempt,json.dumps(prior))
            command_home = control/'command-output'
            token = ledger.native_intent(command_home,command={'arguments':['never-executed-fixture']})
            command_home.mkdir()
            output = command_home/'output'; output.write_bytes(b'x'*4096)
            with ledger.observation(), ledger.serialized():
                ledger._closed_measurement([command_home])
            # Persist a measured anonymous maximum. Its holder no longer exists;
            # current closure must not subtract this historical charge.
            ledger._charge_anonymous({(123,456,'known-birth'):99999},'native-temporary')
            ledger.put('resources:historical', json.dumps(dict(started_monotonic=1,sampled_monotonic=2)))
            ledger.db.commit()
            baseline = ledger.baseline
    write(home/'attempts'/attempt/'launch.json', dict(attempt_id=attempt,
        request_sha256=q.digest((home/'request.json').read_bytes()), native_guardian=guardian,
        resume='exact-retained-generation', native_takeover=None))
    (ledger_home/'observation.json').write_bytes(b'original unhealthy telemetry\n')
    # Late filesystem writes were not observed by the dead owner.
    output.write_bytes(b'y'*24576)
    appended = repo/'new-pack'; appended.write_bytes(b'n'*16384)
    provider, verifier = Provider(), Verifier()
    qualification = tmp_path/'synthetic-qualification-input.json'
    write(qualification,dict(contract_version=q.QUALIFICATION,state='qualified',platform=q.sys.platform,
        route='restic-online-v1', recovery_contract=q.CONTRACT, properties=sorted(q.REQUIRED_PROPERTIES),
        provider=provider.identity,verifier=verifier.identity,
        proof_limit='Planted synthetic input only; grants no production qualification.'))
    ref = q.source(qualification)[0];provider.qualification=ref
    deps = q.RecoveryDependencies(provider,verifier,ref)
    value = SimpleNamespace(**locals())
    value.original = {str(p):p.read_bytes() for p in [home/'status.json', home/'checkpoint.json',
        home/'request.json', home/'attempts'/attempt/'launch.json', ledger_home/'observation.json']}
    return value

@pytest.fixture
def normal(f,monkeypatch,request):
    x=f
    x.request['environment']={}
    x.request.update(limits=dict(max_volume_growth_bytes=getattr(request,'param',128*1024**2),max_rss_bytes=None,wall_seconds=30),
        capture_limits=dict(min_free_bytes=0))
    src=x.tmp_path/'source';src.mkdir();(src/'lattice.sqlite3').write_bytes(b'fixture')
    x.request.update(source=str(src),source_identity=w._input_identity(src))
    write(x.home/'request.json',x.request)
    attempt=x.home/'attempts'/x.attempt
    launch=source(attempt/'launch.json')[1]
    launch.update(request_sha256=q.digest((x.home/'request.json').read_bytes()),lifetime_route='launchd-foreground-v1')
    write(attempt/'launch.json',launch)
    with monkeypatch.context() as startup:
        startup.setattr(w.subprocess,'run',lambda *args,**kwargs:SimpleNamespace(returncode=0))
        z.arm(x.home,x.attempt,None)
    receipt=dict(job_id=x.job,checkpoint_sha256='e'*64,repository_snapshot='d'*64,
        path='restic:'+'d'*64,manifest_sha256='f'*64,source_identity=x.request['source_identity'],
        independent_validation=dict(native_checkpoint_sha256='e'*64))
    write(attempt/'result.json',receipt)
    write(attempt/'independent-validation.json',dict(state='complete',conclusion=receipt['independent_validation']))
    monkeypatch.setattr(r,'verify_receipt',lambda *args:None)
    monkeypatch.setattr(z,'recovery_dependencies',lambda *args:x.deps)
    monkeypatch.setattr(w,'_check_runtime_binding',lambda *args:None)
    z.stage_outcome(x.home,x.attempt,receipt,0)
    z.seal_supervisor_outcome(x.home,x.attempt,dict(state='finalizing',returncode=0,failure=None))
    x.receipt=receipt;x.attempt_home=attempt
    return x

def finish(x):
    # Mirror the installed finalizer's exact exclusion order and active owner.
    gate=w._control_lock(x.attempt_home/'finalizer.lock')
    tail=None
    try:
        tail=t.Tail(x.home,x.attempt)
        with q.worker_ownership(x.root/'worker.lock') as ownership,operation(x.repo) as lease,tail.activate():
            from lattice import backup_finalization as z
            return z._finish_owned(x.home,x.attempt,None,ownership,lease,tail)
    finally:
        if tail is not None:tail.close()
        os.close(gate)

@pytest.fixture
def disposal(monkeypatch, no_execution):
    """Logical unlink visibility without any destructive filesystem syscall."""
    removed, calls = set(), []
    stat0, iterdir0 = os.stat, Path.iterdir
    connect0=sqlite3.connect
    class SetupConnection(sqlite3.Connection):
        # Fixture construction is outside the retirement claim. Retain its
        # SQLite journals too; Python unlink doubles cannot intercept SQLite C.
        def execute(self,sql,*args,**kwargs):
            return super().execute(sql.replace('journal_mode=DELETE','journal_mode=PERSIST'),*args,**kwargs)
        def executescript(self,sql):
            return super().executescript(sql.replace('journal_mode=DELETE','journal_mode=PERSIST'))
    def connect(path,*args,**kwargs):
        if 'factory' in kwargs:
            return connect0(path,*args,**kwargs)  # Actual CatalogConnection stays real.
        db=connect0(path,*args,factory=SetupConnection,**kwargs)
        if not (kwargs.get('uri') and 'mode=ro' in str(path)):
            db.execute('PRAGMA journal_mode=PERSIST')
            db.execute('PRAGMA journal_size_limit=-1')
        return db
    monkeypatch.setattr(sqlite3,'connect',connect)
    hook = [lambda name:None]
    def identity(name,fd=None):
        info=stat0(name,dir_fd=fd,follow_symlinks=False)
        return info.st_dev,info.st_ino
    def stat(name,*args,**kwargs):
        info=stat0(name,*args,**kwargs)
        if (info.st_dev,info.st_ino) in removed:
            raise FileNotFoundError(str(name))
        return info
    def dispose(name,*,dir_fd=None):
        # The double protects all Python deletion calls, but the duplicate
        # oracle concerns only the application's exact planned payload effect.
        # Keep fixture scaffolding; only the named planned payload is hidden.
        if Path(name).name!='payload.db':
            return
        key=identity(name,dir_fd)
        assert key not in removed, 'duplicate destructive effect'
        removed.add(key);calls.append(str(name));hook[0](str(name))
    def iterdir(path):
        for child in iterdir0(path):
            if identity(child) not in removed:
                yield child
    monkeypatch.setattr(os,'stat',stat)
    monkeypatch.setattr(os,'unlink',dispose)
    monkeypatch.setattr(os,'remove',dispose)
    monkeypatch.setattr(os,'rmdir',dispose)
    monkeypatch.setattr(Path,'iterdir',iterdir)
    return calls,removed,hook

@pytest.fixture
def ready(normal,disposal,monkeypatch):
    x=normal
    with operation(x.repo) as lease:
        with closing(s.PayloadScratch(x.repo,x.control,'backup-'+x.job,r.payload_binding(x.request),lease)) as scratch:
            root=x.control/('online-'+x.job)/('.lattice-online-'+'1'*32)
            root.parent.mkdir()
            assert scratch.claim(root,'capture')
            root.mkdir(parents=True)
            for name in ('snapshot.json','inventory.jsonl','payload.db'):
                (root/name).write_bytes(b'retained fixture '+name.encode())
            (root/'.staging-candidates').mkdir()
            (root/'.staging-candidates'/'diagnostic').write_bytes(b'useful failed candidate')
            scratch.created(root);scratch.ready(root)
        # A second successful scope must never participate in this receipt.
        with closing(s.PayloadScratch(x.repo,x.control,'backup-other',{'other':'binding'},lease)) as other:
            otherroot=x.control/'online-other'/('.lattice-online-'+'2'*32)
            otherroot.parent.mkdir()
            assert other.claim(otherroot,'capture')
            otherroot.mkdir(parents=True);(otherroot/'other-payload').write_bytes(b'other run')
            other.created(otherroot);other.ready(otherroot)
            other.db.execute('UPDATE scopes SET authority=? WHERE id=?',(b'{"outcome":"success"}','backup-other'));other.db.commit()
    finish(x)
    x.payload_root=root;x.otherroot=otherroot;x.disposal=disposal
    x.closed_tail=(x.attempt_home/'finalizer-tail.bin').read_bytes()
    x.protected=(x.home/'native-success.json').read_bytes(),(x.root/'last-good.json').read_bytes()
    x.child_calls=[]
    def child_double(argv,**kwargs):
        assert argv[1:4]==['-B','-m','lattice.payload_retirement']
        assert kwargs['pass_fds']==tuple(map(int,argv[5:7])) and kwargs['close_fds'] is True
        assert kwargs['env']==x.request['environment'] and kwargs['timeout']==p.MAX_SECONDS+30
        x.child_calls.append((argv,kwargs))
        try:
            value=p.child(Path(argv[4]),int(argv[5]),int(argv[6]),resume=argv[7]=='resume');code=0
        except Exception as error:
            value=dict(state='pending',error=dict(type=type(error).__name__,message=str(error)));code=75
        return SimpleNamespace(returncode=code,stdout=json.dumps(value).encode())
    monkeypatch.setattr(w.subprocess,'run',child_double)
    return x

def retire(x):
    with q.worker_ownership(x.root/'worker.lock') as owner,operation(x.repo) as lease:
        return r.retire_success(x.request,x.home,lease,worker_fd=owner.fd)

def assert_protected(x):
    assert (x.attempt_home/'finalizer-tail.bin').read_bytes()==x.closed_tail
    assert ((x.home/'native-success.json').read_bytes(),(x.root/'last-good.json').read_bytes())==x.protected
    assert r.successful_receipt(x.request,x.home)[1]==x.receipt
    assert (Path(x.request['source'])/'lattice.sqlite3').read_bytes()==b'fixture'

