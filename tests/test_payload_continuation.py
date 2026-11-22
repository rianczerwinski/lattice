"""Real lifecycle/scheduler/catalog flow with recording-only disposal."""
import ast
import asyncio
from contextlib import asynccontextmanager, closing
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import threading
from types import SimpleNamespace

import pytest

from test_payload_lifecycle import sandbox, no_deletion, worker_fixture, stage, JOB
from lattice import backup_repository as bridge, backup_worker as worker
from lattice import payload_retirement as scheduling
from lattice import payload_scratch as payload
from lattice.maintenance import PublicationOwners
from lattice.repository_operation import operation


def prepared(home, count=1):
    request, job, attempt = worker_fixture(home)
    with operation(home/'repository') as lease, closing(payload.PayloadScratch(
            home/'repository', home/'control', 'backup-'+JOB, bridge.payload_binding(request), lease)) as scratch:
        root = stage(scratch)
        for n in range(count-1):
            (root/('entry-%05d'%n)).write_bytes(b'planted disposable bytes')
    # Intentionally leave catalog authorization absent: acknowledgment survived
    # but the foreground retirement call did not run before interruption.
    bridge.record_success(request, job, attempt)
    return request, job, root


def config_for(home, request):
    return {'contract_version':'BackupOperator/1.0', 'source':request['source'],
        'control_root':str(home/'jobs'), 'reason':'scheduled-daily',
        'worker_limits':{'wall_seconds':30}, 'capture_limits':{'min_free_bytes':1},
        'max_age_seconds':3600, 'volume_reservation_required':True,
        'backend':{k:v for k,v in request['backend'].items() if k!='repository_id'} | {'kit':str(home/'unused-kit')}}


def installed(home, request):
    runtime = home/'runtime'; component = runtime/'scheduled-backup'/'planted'
    component.mkdir(parents=True); (runtime/'.venv/bin').mkdir(parents=True)
    for path in (runtime/'runtime.json', runtime/'.venv/bin/python', component/'lattice_backup.py', component/'storage.py'):
        path.write_text('synthetic bound runtime input')
    worker._atomic(component/'operator.json', config_for(home, request))
    receipt = {'contract_version':'LatticeScheduledComponents/1.0', 'runtime':str(runtime),
        'data_root':request['source'], 'generation':'planted',
        'runtime_manifest_sha256':worker._digest(runtime/'runtime.json'),
        'interpreter_sha256':worker._digest(runtime/'.venv/bin/python'),
        'files':{name:worker._digest(component/name) for name in ('lattice_backup.py','storage.py','operator.json')}}
    worker._atomic(runtime/'scheduled-backup.json', receipt)


def lifecycle(home, owners, configuration=None):
    """Execute the actual server lifespan body without opening a service/DB."""
    tree = ast.parse(Path(scheduling.__file__).with_name('server.py').read_text())
    create = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name=='create_app')
    body = next(n for n in create.body if isinstance(n, ast.AsyncFunctionDef) and n.name=='lifespan')
    async def nothing(): pass
    namespace = {'__package__':'lattice', 'asynccontextmanager':asynccontextmanager, 'FastAPI':object,
        'asyncio':asyncio, 'config':SimpleNamespace(data_root=home/'missing-original-source', retirement_configuration=configuration),
        'store':SimpleNamespace(publication_owners=owners), 'recovery':{},
        'Maintenance':lambda store:SimpleNamespace(held=lambda:False), 'reconcile_runtime':nothing,
        'supervisor':SimpleNamespace(_ensure_recovery_worker=lambda:None, dispatch_pending=nothing, stop=nothing),
        'run_supervisor':SimpleNamespace(shutdown_for_restart=nothing), 'service_lock':SimpleNamespace(release=lambda:None)}
    exec(compile(ast.Module(body=[body], type_ignores=[]), '<actual-server-lifespan>', 'exec'), namespace)
    return namespace['lifespan']


def process_flow(home, mode):
    # This process has no disposal authority; fail before any physical removal.
    def forbidden(*a, **kw): raise AssertionError('physical deletion prohibited')
    os.unlink = os.rmdir = forbidden
    sys.prefix = str(home/'runtime/.venv')
    records = home/('events-'+mode+'.jsonl')
    def record(value):
        with records.open('a') as out:
            out.write(json.dumps(value)+'\n')
            # The injected interruption occurs at a yield, after the catalog
            # commits its unit. Sync the complete evidence batch there, rather
            # than charging a disk barrier to every synthetic disposed file.
            if 'yield' in value or 'complete' in value:
                out.flush();os.fsync(out.fileno())
    original = payload.PayloadScratch.retire
    def recording(self, **kw):
        before=self.status()
        result=original(self, **kw, dispose=lambda p,d:record({'disposed':str(p)}))
        record({'before':before, 'after':result, 'limits':kw})
        return result
    payload.PayloadScratch.retire=recording
    original_asyncio=scheduling.asyncio
    owners=PublicationOwners()
    async def run():
        complete=asyncio.Event()
        app=SimpleNamespace(state=SimpleNamespace())
        async def yielded(delay):
            # Independent acquisition proves the unit released exclusion BEFORE
            # yielding, and independent event-loop work is able to run.
            with operation(home/'repository'): pass
            status=dict(app.state.payload_retirement.status)
            record({'yield':delay,'status':status})
            assert delay>0
            if mode=='interrupt' and status['state']=='pending':
                os._exit(75)
            if status['state']=='idle': complete.set()
            await asyncio.sleep(0.001)
        scheduling.asyncio=SimpleNamespace(**{name:getattr(original_asyncio,name) for name in
            ('create_task','to_thread','get_running_loop','shield','CancelledError')}, sleep=yielded)
        async with lifecycle(home, owners)(app):
            assert app.state.payload_retirement.status['state']=='starting', 'readiness waited for cleanup'
            assert app.state.payload_retirement.task is not None, 'service omitted continuation launch'
            # Deadlock guard only; throughput is not the lifecycle contract.
            await asyncio.wait_for(complete.wait(), timeout=120)
        record({'complete':True, 'owners':owners.snapshot()})
    asyncio.run(run())


def test_scheduled_large_retirement_resumes_automatically_in_fresh_process(sandbox):
    request, job, root = prepared(sandbox, 4301)
    installed(sandbox, request)
    for mode, expected in [('interrupt',75),('resume',0)]:
        result=subprocess.run([sys.executable,'-B',__file__,str(sandbox),mode],
            capture_output=True,text=True,timeout=150)
        assert result.returncode==expected, result.stdout+result.stderr
        if mode=='interrupt':
            with closing(sqlite3.connect(sandbox/'control/payload-scratch.sqlite3')) as db:
                before=db.execute('SELECT count(*) FROM paths').fetchone()[0]
                assert 1 < before <= 4097
            assert worker.BackupWorker(sandbox/'jobs').status(JOB)['state']=='complete'
    interrupted=[json.loads(line) for line in (sandbox/'events-interrupt.jsonl').read_text().splitlines()]
    assert interrupted[-1]['status']['progress']['planned_paths']==before
    events=[json.loads(line) for line in (sandbox/'events-resume.jsonl').read_text().splitlines()]
    units=[e for e in events if 'after' in e]
    assert units[0]['before']['planned_paths']==before
    assert units[-1]['after']['state']=='retired'
    # Check durable frontier movement and continuity, independently of how many
    # units this machine needs. Keep real cooperative time and entry limits.
    for unit in units:
        previous, current = unit['before'], unit['after']
        planned = current['planned_paths']-previous['planned_paths']
        settled = current['settled_paths']-previous['settled_paths']
        finished = previous['unplanned_roots']-current['unplanned_roots']
        assert planned >= 0 and settled >= 0 and finished >= 0
        assert current['error'] is None
    assert any(e['after'] != e['before'] for e in units)
    assert all(right['before']==left['after'] for left,right in zip(units,units[1:]))
    assert all(e['limits']=={'max_seconds':1,'max_plan_entries':4096,'max_paths':4096} for e in units)
    assert all(e['after']['planned_paths']-e['before']['planned_paths']<=4096 for e in units)
    assert all(e['after']['settled_paths']-e['before']['settled_paths']<=4096 for e in units)
    actual=[e['disposed'] for e in events if 'disposed' in e]
    expected={str(p) for p in root.iterdir()}
    assert len(actual)==len(set(actual))==4301 and set(actual)==expected
    status=worker.BackupWorker(sandbox/'jobs').status(JOB)
    assert status['state']=='complete' and status['payload_retirement']['state']=='retired'
    assert events[-1]['complete'] and not events[-1]['owners']
    assert worker._read(sandbox/'control/scheduled-retirement.json')['state']=='idle'
    assert not Path(request['source']).exists()
    assert len(list(root.iterdir()))==4301, 'instrumentation must preserve physical bytes'


def test_contention_defers_without_erasing_success(sandbox, monkeypatch):
    request, job, root=prepared(sandbox)
    config=config_for(sandbox,request)
    monkeypatch.setattr(payload.PayloadScratch,'retire',lambda *a,**kw:pytest.fail('lease bypassed'))
    with operation(sandbox/'repository'):
        assert scheduling.advance(config)['state']=='contended'
    assert worker.BackupWorker(sandbox/'jobs').status(JOB)['state']=='complete'


def test_failure_rotates_to_healthy_scrub_and_remains_visible(sandbox, monkeypatch):
    from test_payload_lifecycle import scope, authority
    request, job, root=prepared(sandbox)
    config=config_for(sandbox,request)
    (root/'unexpected').symlink_to(sandbox/'repository')
    with operation(sandbox/'repository') as lease, closing(scope(sandbox,lease,'scrub-healthy')) as scratch:
        stage(scratch,'healthy');scratch.authorize(authority(scratch))
    original=payload.PayloadScratch.retire;calls=[]
    monkeypatch.setattr(payload.PayloadScratch,'retire',lambda self,**kw:original(self,**kw,dispose=lambda *v:calls.append(v)))
    first=scheduling.advance(config)
    assert first['state']=='failed' and 'redirected or special' in first['progress']['error']
    second=scheduling.advance(config,first['scope'])
    assert second['scope']=='scrub-healthy' and second['progress']['state']=='retired'
    assert len(calls)==1
    status=worker.BackupWorker(sandbox/'jobs').status(JOB)
    assert status['state']=='complete' and status['payload_retirement']['error']


def test_awaiting_success_never_disposes(sandbox, monkeypatch):
    request, job, root=prepared(sandbox)
    (job/'native-success.json').rename(job/'retained-unacknowledged.json')
    monkeypatch.setattr(payload.PayloadScratch,'retire',lambda *a,**kw:pytest.fail('unacknowledged payload retired'))
    result=scheduling.advance(config_for(sandbox,request))
    assert result['progress']['state']=='awaiting-success'


def test_receipt_wait_uses_idle_cadence_and_resumes_on_success(sandbox, monkeypatch):
    from test_payload_lifecycle import authority, scope

    request, job, waiting = prepared(sandbox)
    receipt = job / 'native-success.json'
    delayed_receipt = receipt.rename(job / 'retained-unacknowledged.json')
    with operation(sandbox / 'repository') as lease, closing(scope(sandbox, lease, 'scrub-healthy')) as scratch:
        healthy = stage(scratch, 'healthy')
        scratch.authorize(authority(scratch))
    config_path = sandbox / 'operator.json'
    worker._atomic(config_path, config_for(sandbox, request))
    original = payload.PayloadScratch.retire
    effects = []
    monkeypatch.setattr(payload.PayloadScratch, 'retire',
                        lambda self, **limits: original(self, **limits, dispose=lambda path, _: effects.append(path)))

    async def run():
        owners = PublicationOwners()
        service = SimpleNamespace(state=SimpleNamespace())
        finished = asyncio.Event()
        observations = []

        async def yielded(delay):
            status = service.state.payload_retirement.status
            observations.append((status['state'], status.get('scope'), delay, list(effects)))
            if status.get('scope') == 'scrub-healthy':
                delayed_receipt.rename(receipt)
            if status['state'] == 'idle':
                finished.set()
            await asyncio.sleep(0)

        monkeypatch.setattr(scheduling, 'asyncio', SimpleNamespace(**{name: getattr(asyncio, name) for name in
            ('create_task', 'to_thread', 'get_running_loop', 'shield', 'CancelledError')}, sleep=yielded))
        async with lifecycle(sandbox, owners, config_path)(service):
            await asyncio.wait_for(finished.wait(), timeout=10)
        assert observations == [
            ('awaiting-success', 'backup-' + JOB, scheduling.IDLE_SECONDS, []),
            ('pending', 'scrub-healthy', scheduling.YIELD_SECONDS, [healthy / 'payload']),
            ('pending', 'backup-' + JOB, scheduling.YIELD_SECONDS, [healthy / 'payload', waiting / 'payload']),
            ('idle', None, scheduling.IDLE_SECONDS, [healthy / 'payload', waiting / 'payload']),
        ]

    asyncio.run(run())


def test_shutdown_does_not_wait_for_unit_and_keeps_actual_ownership(sandbox, monkeypatch):
    entered=threading.Event(); release=threading.Event(); settled=threading.Event()
    def slow(config, after):
        entered.set()
        assert release.wait(10)
        settled.set()
        return {'state':'idle'}
    monkeypatch.setattr(scheduling,'installed_configuration',lambda _, configuration=None: {})
    monkeypatch.setattr(scheduling,'advance',slow)
    async def run():
        owners=PublicationOwners(); loop=scheduling.RetirementLoop(sandbox,owners)
        loop.start()
        try:
            assert await asyncio.to_thread(entered.wait,5)
            await asyncio.wait_for(loop.stop(),timeout=0.5)
            assert owners.snapshot()==('payload-retirement',)
        finally:
            release.set()
        assert await asyncio.to_thread(settled.wait,5)
        for _ in range(10):
            await asyncio.sleep(0)
            if not owners.snapshot():break
        assert not owners.snapshot()
    asyncio.run(run())


def test_legacy_configuration_never_opens_repository(monkeypatch):
    monkeypatch.setattr(scheduling,'operation',lambda *a:pytest.fail('legacy opened repository'))
    assert scheduling.advance({'backend':{'kind':'backup-v5'}})=={'state':'disabled'}


def test_maintenance_hold_prevents_new_units(monkeypatch, sandbox):
    monkeypatch.setattr(scheduling,'advance',lambda *a:pytest.fail('retirement crossed maintenance hold'))
    loop=scheduling.RetirementLoop(sandbox,PublicationOwners(),held=lambda:True)
    assert loop._advance({},'')=={'state':'held'}


def test_installed_binding_failure_is_not_disabled(sandbox, monkeypatch):
    request, job, root=prepared(sandbox);installed(sandbox,request)
    monkeypatch.setattr(sys,'prefix',str(sandbox/'runtime/.venv'))
    (sandbox/'runtime/scheduled-backup/planted/operator.json').write_text('{}')
    with pytest.raises(RuntimeError,match='component identity differs'):
        scheduling.installed_configuration(Path(request['source']))
    (sandbox/'runtime/scheduled-backup.json').rename(sandbox/'runtime/retained-receipt.json')
    with pytest.raises(OSError,match='not a regular non-symlink file'):
        scheduling.installed_configuration(Path(request['source']))


def test_changed_success_authority_refuses_disposal(sandbox, monkeypatch):
    request, job, root=prepared(sandbox)
    success=worker._read(job/'native-success.json');success['snapshot']='f'*64
    worker._atomic(job/'native-success.json',success)
    monkeypatch.setattr(payload.PayloadScratch,'retire',lambda *a,**kw:pytest.fail('invalid authority retired payload'))
    result=scheduling.advance(config_for(sandbox,request))
    assert result['state']=='failed' and 'successful worker receipt differs' in result['progress']['error']


def test_explicit_configuration_refuses_foreign_source(sandbox, monkeypatch):
    request, job, root=prepared(sandbox)
    config=config_for(sandbox,request)
    path=sandbox/'operator.json';worker._atomic(path,config)
    from lattice import scheduled_settings
    monkeypatch.setattr(scheduled_settings,'resolve',lambda **kw:pytest.fail('private configuration read installed settings'))
    assert scheduling.installed_configuration(Path(request['source']),path)==config
    with pytest.raises(ValueError,match='source differs'):
        scheduling.installed_configuration(sandbox/'foreign-source',path)


def test_service_lifespan_routes_explicit_retirement_configuration(sandbox, monkeypatch):
    request, job, root=prepared(sandbox)
    config=config_for(sandbox,request)
    path=sandbox/'operator.json';worker._atomic(path,config)
    from lattice import scheduled_settings
    monkeypatch.setattr(scheduled_settings,'resolve',lambda **kw:pytest.fail('private lifecycle read installed settings'))
    observed=[];entered=threading.Event()
    def advance(value,after):
        observed.append(value);entered.set();return {'state':'idle'}
    monkeypatch.setattr(scheduling,'advance',advance)
    async def run():
        owners=PublicationOwners();app=SimpleNamespace(state=SimpleNamespace())
        async with lifecycle(sandbox,owners,path)(app):
            assert await asyncio.to_thread(entered.wait,5), app.state.payload_retirement.status
        assert observed==[config]
    asyncio.run(run())


if __name__=='__main__':
    process_flow(Path(sys.argv[1]),sys.argv[2])
