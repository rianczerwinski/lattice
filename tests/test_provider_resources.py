"""Bounded provider catch-up: custody, fair scheduling and measured contention."""
import asyncio
import hashlib
import json
import os
import resource
import sys
import threading
import time
from pathlib import Path
from types import ModuleType

import pytest

from lattice import blob_store
from lattice.observations import ObservationStore
from lattice.supervisor import ExecutionSupervisor
from test_provider_evidence import prepared, event_payloads


@pytest.mark.oracle
@pytest.mark.parametrize('failure', [False, True])
def test_resource_bulk_barrier_precedes_ledger(lattice_env, tmp_path, monkeypatch, failure):
    store = lattice_env['store']; obs = ObservationStore(store)
    _, attempt, _, _ = prepared(lattice_env, tmp_path)
    raw = b''.join(json.dumps({'type':'turn.started', 'n':n}).encode()+b'\n' for n in range(96))
    obs.append(attempt, 'stdout', raw, index=False)
    original = blob_store.sync_checkpoint; barriers = []
    admitted = store._event
    def barrier(root, files, directories):
        assert not event_payloads(store, attempt, 'attempt.observation')
        with store._connect() as conn:
            conn.execute('PRAGMA busy_timeout=0'); conn.execute('BEGIN IMMEDIATE'); conn.rollback()
        assert all(path.is_file() for path in files)
        if failure:
            raise OSError('planted grouped publication failure')
        original(root, files, directories)
        barriers.append(len(files))
    def event(conn, **kwargs):
        if kwargs['event_type']=='attempt.observation':
            assert barriers, 'observation admitted before grouped durability barrier'
        return admitted(conn, **kwargs)
    monkeypatch.setattr(blob_store, 'sync_checkpoint', barrier)
    monkeypatch.setattr(store, '_event', event)
    if failure:
        with pytest.raises(OSError, match='planted grouped'):
            obs.reindex(attempt, 'stdout')
        assert not event_payloads(store, attempt, 'attempt.observation')
        assert obs.bytes(attempt,'stdout')==raw
        monkeypatch.setattr(blob_store, 'sync_checkpoint', original)
        # Linked objects from the failed barrier must be synchronized on retry.
        monkeypatch.setattr(store, '_event', admitted)
        obs.reindex(attempt, 'stdout')
    else:
        obs.reindex(attempt, 'stdout')
        assert barriers == [96]
    records = event_payloads(store, attempt, 'attempt.observation')
    assert len(records)==96
    assert b''.join(store.blobs.get(r['sha256']) for r in records)==raw


@pytest.mark.contract
def test_resource_bulk_limits_and_cancellation(lattice_env, monkeypatch):
    blobs=lattice_env['store'].blobs
    consumed=[]
    def many():
        for n in range(10000):
            consumed.append(n); yield b'x'
    with pytest.raises(ValueError, match='quantum'):
        blobs.put_many(many())
    assert len(consumed)==129
    with pytest.raises(ValueError,match='quantum'):
        blobs.put_many([b'x'*(300*1024),b'y'])
    cancelled=threading.Event();written=[];original=os.write
    def write(fd,data):
        result=original(fd,data);written.append(result)
        if len(written)==3: cancelled.set()
        return result
    with monkeypatch.context() as patch:
        patch.setattr(os,'write',write)
        assert blobs.put_many([str(n).encode() for n in range(20)],cancel_event=cancelled) is None
    assert len(written)==3
    assert len(blobs.put_many([str(n).encode() for n in range(20)]))==20


@pytest.mark.contract
@pytest.mark.parametrize('route',['bytes','file'])
def test_resource_existing_put_does_not_assume_durable_link(lattice_env, tmp_path, monkeypatch, route):
    blobs=lattice_env['store'].blobs;content=b'linked by another publisher'
    path=blobs.path_for(hashlib.sha256(content).hexdigest())
    path.parent.mkdir(parents=True,exist_ok=True);path.write_bytes(content)
    seen=[];original=blob_store.sync_checkpoint
    def barrier(root,files,directories):
        assert path in files;seen.append(True)
        return original(root,files,directories)
    monkeypatch.setattr(blob_store,'sync_checkpoint',barrier)
    if route=='bytes':
        assert blobs.put(content)==path.name
    else:
        source=tmp_path/'streamed-object';source.write_bytes(content)
        assert blobs.put_file(source)==(path.name,len(content))
    assert seen==[True]


@pytest.mark.asyncio
@pytest.mark.oracle
async def test_resource_single_worker_fair_bounded_overflow(monkeypatch):
    from lattice.maintenance import PublicationOwners
    rows=[{'cursor':n,'attempt_id':str(n)} for n in range(1,81)]
    class Store:
        def __init__(self):
            self.publication_owners = PublicationOwners()
        def observation_attempt_page(self,cursor=0,*,limit=32,through_rowid=None):
            assert limit<=32
            return [r for r in rows if cursor<r['cursor']<=through_rowid][:limit]
        def _connect(self):
            from contextlib import contextmanager
            @contextmanager
            def connection():
                class Conn:
                    def execute(self,*args): return self
                    def fetchone(self): return [len(rows)]
                yield Conn()
            return connection()
    supervisor=ExecutionSupervisor(Store());supervisor._recovery_loop=asyncio.get_running_loop()
    visits=[];threads=set();counts={};finished=threading.Event()
    def work(identity,**kwargs):
        threads.add(threading.get_ident());visits.append(identity)
        counts[identity]=counts.get(identity,0)+1
        # Continued hot arrivals must not starve discovery of overflow work.
        supervisor._schedule_observation('1')
        if len(counts)>=80 and all(counts.get(str(n),0)>=2 for n in range(1,81)):
            finished.set();supervisor._recovery_stop.set()
        return counts[identity]<2
    monkeypatch.setattr(supervisor,'_index_terminal_attempt',work)
    for n in range(1,81):supervisor._schedule_observation(str(n))
    supervisor._ensure_recovery_worker()
    try:
        assert await asyncio.to_thread(finished.wait,12)
        await asyncio.shield(supervisor._recovery_work)
        assert len(threads)==1
        assert supervisor.observation_work_status()['queue_highwater']<=32
        assert max(visits.index(str(n)) for n in range(1,81))<200
        assert supervisor.observation_work_status()['failures']==0
    finally:
        await supervisor.stop()


@pytest.mark.oracle
def test_resource_publication_contention_sample(lattice_env,tmp_path,monkeypatch):
    """Same scheduler-independent quantum loop before/after publication change."""
    from contextlib import contextmanager
    store=lattice_env['store'];obs=ObservationStore(store)
    baseline=os.environ.get('PROVIDER_RESOURCE_BASELINE')=='1'
    if baseline:
        home=Path(__file__).resolve().parents[1]/'dev/integration-evidence/resources/input'
        for module_name,filename,attribute,target in [
            ('lattice._old_resource_observations','lattice/observations.py','reindex',ObservationStore),
            ('lattice._old_resource_blobs','lattice/blob_store.py','put',blob_store.BlobStore)]:
            module=ModuleType(module_name);module.__package__='lattice'
            exec(compile((home/filename).read_bytes(),str(home/filename),'exec'),module.__dict__)
            cls=module.__dict__[target.__name__]
            monkeypatch.setattr(target,attribute,getattr(cls,attribute))
    from lattice.contracts import ProjectCreate
    attempts=[]
    for n in range(2):
        project=store.create_project(ProjectCreate(title=f'Resource producer {n}',purpose='Synthetic contention sample'))
        attempts.append(prepared({**lattice_env,'project':project},tmp_path/str(n),conversation_key=f'resource-producer-{n}')[1])
    fixture=(Path(__file__).parent/'fixtures/provider-partial-messages.jsonl').read_bytes().splitlines(keepends=True)
    raws=[b''.join(fixture[:256]),b''.join(fixture[256:512])]
    def stats(values):
        values=sorted(values)
        return {'samples':len(values),'p95_ms':1000*values[min(len(values)-1,int(.95*len(values)))], 'max_ms':1000*max(values)} if values else {'samples':0}
    stop=threading.Event();latencies=[];waits=[];idle=[];syncs=[];barriers=[];quantum_times=[]
    original_sync=os.fsync;original_barrier=blob_store.sync_checkpoint
    def fsync(fd): syncs.append(1);return original_sync(fd)
    def barrier(*args): barriers.append(1);return original_barrier(*args)
    monkeypatch.setattr(os,'fsync',fsync);monkeypatch.setattr(blob_store,'sync_checkpoint',barrier)
    def foreground():
        while not stop.is_set():
            start=time.perf_counter()
            with store.transaction() as conn:
                waits.append(time.perf_counter()-start)
                conn.execute('SELECT 1').fetchone()
            latencies.append(time.perf_counter()-start)
            stop.wait(.005)
    worker=threading.Thread(target=foreground);worker.start()
    time.sleep(.25);idle.extend(latencies);latencies.clear();waits.clear();syncs.clear();barriers.clear()
    start=time.perf_counter();producer_errors=[];scheduler=[];scheduler_status=[]
    def producer(identity,raw):
        try:
            # Actual finite local pipes, with concurrent catch-up.
            import subprocess,sys
            peer=subprocess.Popen([sys.executable,'-c',f'import os;os.write(1,{raw!r})'],stdout=subprocess.PIPE)
            while chunk:=peer.stdout.read(8192):
                obs.append(identity,'stdout',chunk,index=False)
                if scheduler:scheduler[0]._schedule_observation(identity)
            assert peer.wait()==0
        except BaseException as error: producer_errors.append(repr(error))
    producers=[threading.Thread(target=producer,args=pair) for pair in zip(attempts,raws)]
    for thread in producers:thread.start()
    visits=[]
    try:
        if os.environ.get('PROVIDER_RESOURCE_SCHEDULER')=='1':
            async def shared():
                supervisor=ExecutionSupervisor(store)
                supervisor.boot_id='test-boot'
                supervisor._recovery_loop=asyncio.get_running_loop()
                scheduler.append(supervisor)
                original_index=ObservationStore.reindex
                def index(self,*args,**kwargs):
                    begun=time.perf_counter()
                    try:return original_index(self,*args,**kwargs)
                    finally:quantum_times.append(time.perf_counter()-begun);visits.append(args[0])
                monkeypatch.setattr(ObservationStore,'reindex',index)
                supervisor._recovery_scan=True
                supervisor._ensure_recovery_worker()
                try:
                    while any(t.is_alive() for t in producers) or not all(obs.index_status(a)['state']=='complete' for a in attempts):
                        assert time.perf_counter()-start<25,'bounded shared sample did not finish'
                        await asyncio.sleep(.01)
                    await supervisor.wait_observation_idle()
                    scheduler_status.append(supervisor.observation_work_status())
                finally:await supervisor.stop()
            asyncio.run(shared())
        else:
            while True:
                for identity in attempts:
                    qstart=time.perf_counter();obs.reindex(identity,'stdout',max_lines=32,max_bytes=256*1024)
                    quantum_times.append(time.perf_counter()-qstart);visits.append(identity)
                    time.sleep(.01)
                if not any(thread.is_alive() for thread in producers) and all(obs.index_status(a)['state']=='complete' for a in attempts):break
                assert time.perf_counter()-start<25,'bounded sample did not finish'
    finally:
        failure=sys.exception()
        loop_seconds=time.perf_counter()-start
        exit_counts={'quanta_completed':len(quantum_times),'python_fsync_calls':len(syncs),
                     'grouped_publication_calls':len(barriers)}
        try:
            for thread in producers:thread.join(5)
            stop.set();worker.join(5)
        finally:
            cleanup_failure=sys.exception()
            # Reporting must survive the watchdog and preserve the original
            # exception. Full byte/record verification still follows this stage.
            print('RESOURCE_SAMPLE_EXIT='+json.dumps({
                'stage':'sample-loop-exit','loop_failed':failure is not None,
                'loop_failure_type':type(failure).__name__ if failure is not None else None,
                'cleanup_failure_type':type(cleanup_failure).__name__ if cleanup_failure is not None and cleanup_failure is not failure else None,
                'loop_seconds':loop_seconds,'total_seconds':time.perf_counter()-start,
                'counts_at_loop_exit':exit_counts,'expected_input_bytes':sum(map(len,raws)),
                'completed_quantum_times':stats(quantum_times),
                'foreground_idle':stats(idle),'foreground_loaded_after_cleanup':stats(latencies),
                'writer_wait_after_cleanup':stats(waits),'producer_errors':producer_errors,
                'producer_threads_alive':sum(thread.is_alive() for thread in producers),
                'foreground_thread_alive':worker.is_alive(),
                'verification':'Full byte and record assertions have not run at this stage',
            },sort_keys=True),flush=True)
    seconds=time.perf_counter()-start
    assert not producer_errors,producer_errors
    assert [obs.bytes(a,'stdout') for a in attempts]==raws
    records=[event_payloads(store,a,'attempt.observation') for a in attempts]
    assert [len(r) for r in records]==[256,256]
    report={'baseline_publication':baseline,'shared_scheduler':bool(scheduler),'scheduler_status':scheduler_status,'seconds':seconds,'admitted_bytes':sum(map(len,raws)), 'indexed_records':512,
            'indexed_bytes':sum(obs.index_status(a)['indexed_bytes'] for a in attempts),'remaining_bytes':sum(obs.index_status(a)['admitted_bytes']-obs.index_status(a)['indexed_bytes'] for a in attempts),
            'failed_attempts':sum(obs.index_status(a)['state']=='failed' for a in attempts),'lines_per_second':512/seconds,
            'python_fsync_calls':len(syncs),'grouped_publication_calls':len(barriers),'foreground_idle':stats(idle),
            'foreground_loaded':stats(latencies),'writer_wait':stats(waits),'quanta':len(visits),'max_quantum_seconds':max(quantum_times),
            'rss_max_native_units':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'rss_units':'bytes on macOS; KiB on Linux',
            'limits':'two finite 256-line local producers; Python synchronization excludes SQLite internal sync; descriptive sample, no hard latency/IO/CPU guarantee'}
    print('RESOURCE_SAMPLE='+json.dumps(report,sort_keys=True))


def test_resource_sample_failure_retains_measurements(lattice_env,tmp_path,monkeypatch,capsys):
    monkeypatch.delenv('PROVIDER_RESOURCE_BASELINE',raising=False)
    monkeypatch.delenv('PROVIDER_RESOURCE_SCHEDULER',raising=False)
    # Durability is outside this reporting claim; keep the real local pipes,
    # store and cleanup while avoiding extra synchronization in the fault case.
    monkeypatch.setattr(os,'fsync',lambda _fd:None)
    def fail(*_args,**_kwargs):
        raise RuntimeError('planted resource sample failure')
    monkeypatch.setattr(ObservationStore,'reindex',fail)
    with pytest.raises(RuntimeError,match='planted resource sample failure'):
        test_resource_publication_contention_sample(lattice_env,tmp_path,monkeypatch)
    output=capsys.readouterr().out
    reports=[json.loads(line.split('=',1)[1]) for line in output.splitlines() if line.startswith('RESOURCE_SAMPLE_EXIT=')]
    assert len(reports)==1,'failed resource sample lost its exit measurements'
    report=reports[0]
    assert report['loop_failed'] is True and report['loop_failure_type']=='RuntimeError'
    assert report['counts_at_loop_exit']['quanta_completed']==0
    assert report['expected_input_bytes']>0 and report['loop_seconds']>=0
    assert report['total_seconds']>=report['loop_seconds']
    assert 'samples' in report['foreground_loaded_after_cleanup']
    assert 'samples' in report['writer_wait_after_cleanup']
    assert 'RESOURCE_SAMPLE=' not in output,'failed sample claimed full verification'


@pytest.mark.oracle
def test_resource_distinct_request_identity_control(lattice_env,tmp_path):
    store=lattice_env['store']
    values=[prepared(lattice_env,tmp_path/str(n),conversation_key=f'identity-control-{n}') for n in range(2)]
    assert values[0][0]!=values[1][0] and values[0][1]!=values[1][1]
    with store._connect() as conn:
        rows=list(conn.execute("SELECT idempotency_key,request_sha256 FROM conversation_mutations WHERE scope='conversation-create' ORDER BY idempotency_key"))
    assert [r[0] for r in rows]==['identity-control-0','identity-control-1']
    assert rows[0][1]!=rows[1][1]


@pytest.mark.oracle
def test_resource_streamed_legacy_retry_without_channel_materialization(lattice_env,tmp_path,monkeypatch):
    from lattice.store import LatticeConflict
    store=lattice_env['store'];obs=ObservationStore(store)
    _,attempt,root,_=prepared(lattice_env,tmp_path,legacy=True,runs_dir=store.config.runs)
    raw=b'\x00\xffpinned binary'*70000
    (root/'stdout.log').write_bytes(raw)
    store.reconcile_orphans('resource-next-boot')
    monkeypatch.setattr(obs,'bytes',lambda *args: (_ for _ in ()).throw(AssertionError('whole channel read')))
    original=store.blobs.get
    pinned=obs.legacy_recovery_status(attempt)['sources']['stdout']['sha256']
    monkeypatch.setattr(store.blobs,'get',lambda digest: (_ for _ in ()).throw(AssertionError('whole pin read')) if digest==pinned else original(digest))
    steps=obs.legacy_recovery_steps(attempt);progress=[]
    for item in steps:
        progress.append(item)
        assert item.get('bytes',0)<=256*1024
        if item['phase']=='admitting-suffix':break
    steps.close()
    assert obs.legacy_recovery_status(attempt)['state']=='pending'
    first=event_payloads(store,attempt,'attempt.chunk')
    assert len(first)==1 and first[0]['byte_count']==256*1024
    (root/'stdout.log').write_bytes(raw+b'future tail')
    obs.recover_legacy(attempt)
    assert obs.legacy_recovery_status(attempt)['state']=='completed'
    actual=ObservationStore(store).bytes(attempt,'stdout')
    assert actual==raw
    assert all(p['byte_count']<=256*1024 for p in event_payloads(store,attempt,'attempt.chunk'))


@pytest.mark.asyncio
@pytest.mark.oracle
async def test_resource_start_ready_during_source_pinning(lattice_env,tmp_path,monkeypatch):
    from lattice.conversation_service import ConversationService
    store=lattice_env['store'];obs=ObservationStore(store)
    identity,attempt,root,_=prepared(lattice_env,tmp_path,legacy=True,runs_dir=store.config.runs)
    (root/'stdout.log').write_bytes(b'{"type":"turn.started"}\n')
    entered=threading.Event();release=threading.Event();original=ObservationStore._prepare_legacy_recovery_steps
    def prepare(self,identity):
        if identity==attempt:
            entered.set();assert release.wait(8)
        return (yield from original(self,identity))
    monkeypatch.setattr(ObservationStore,'_prepare_legacy_recovery_steps',prepare)
    supervisor=ExecutionSupervisor(store)
    try:
        await asyncio.wait_for(supervisor.start(),2)
        assert await asyncio.to_thread(entered.wait,2)
        assert store.get_attempt(attempt)['state']=='running'
        assert any(b['code']=='execution_active' for b in ConversationService(store).preview(identity)['blockers'])
        # Pinning is outside writer exclusion and leaves unrelated work usable.
        with store.transaction() as conn:conn.execute('SELECT 1')
        release.set();await asyncio.wait_for(supervisor.wait_observation_idle(),8)
        assert obs.legacy_recovery_status(attempt)['state']=='completed'
        assert store.get_attempt(attempt)['state']=='orphaned'
        assert obs.bytes(attempt,'stdout')==b'{"type":"turn.started"}\n'
    finally:
        release.set();await supervisor.stop()


@pytest.mark.oracle
def test_resource_channel_cursor_seeks_avoid_other_channel_history(lattice_env,tmp_path,monkeypatch):
    from contextlib import contextmanager
    store=lattice_env['store'];obs=ObservationStore(store)
    _,attempt,_,_=prepared(lattice_env,tmp_path)
    obs.append(attempt,'stdout',b'{}\n',index=False)
    obs.append(attempt,'stderr',b'diagnostic',index=False)
    original=store._event
    with store.transaction() as conn:
        latest=obs._latest_event(conn,attempt,'attempt.chunk')
        payload=latest['payload']
        for n in range(4000):
            original(conn,project_id=lattice_env['project']['project_id'],event_type='attempt.chunk',subject_type='attempt',subject_id=attempt,
                     payload={**payload,'offset':(n+1)*10})
    steps=[];connect=store._connect
    @contextmanager
    def measured():
        with connect() as conn:
            count=[0]
            def tick():count[0]+=1;return 0
            conn.set_progress_handler(tick,1)
            try:yield conn
            finally:steps.append(count[0])
    monkeypatch.setattr(store,'_connect',measured)
    obs.index_status(attempt,'stdout')
    obs.index_status(attempt,'sidecar:absent')
    assert max(steps)<1000,steps
    # Cursors are bound to immutable row type/channel; corruption cannot create
    # an accepted frontier or silently infer absence.
    with store.transaction() as conn:
        original(conn,project_id=lattice_env['project']['project_id'],event_type='attempt.chunk',subject_type='attempt',subject_id=attempt,
                 payload={**payload,'channel_cursors':{'stdout':latest['seq']}})
    with pytest.raises(Exception,match='cursor disagrees'):obs.index_status(attempt,'stdout')


@pytest.mark.oracle
def test_resource_absent_pin_rejects_nonempty_prefix_with_empty_latest_chunk(lattice_env,tmp_path):
    store=lattice_env['store'];obs=ObservationStore(store)
    _,attempt,root,_=prepared(lattice_env,tmp_path,legacy=True,runs_dir=store.config.runs)
    # Journal creation supplies an empty stdout file; retain it under another
    # name so this case reaches an actual absent-source recovery receipt.
    (root/'stdout.log').rename(root/'fixture-supplied-stdout.log')
    assert not (root/'stdout.log').exists()
    obs.append(attempt,'stdout',b'prior',index=False)
    obs.append(attempt,'stdout',b'',index=False)
    store.reconcile_orphans('absent-source-boot')
    assert obs.legacy_recovery_status(attempt)['sources']['stdout']['absent']
    with pytest.raises(Exception,match='absent pinned source'):obs.recover_legacy(attempt)
    assert obs.bytes(attempt,'stdout')==b'prior'
    assert obs.legacy_recovery_status(attempt)['state']=='failed'
