"""Exact-byte and scheduler oracles for incomplete-tail scanner continuations."""
import asyncio
import hashlib
import inspect
import json
import os
import threading
from pathlib import Path

import pytest

from lattice import LatticeStore
from lattice.contracts import DraftCreate, AttemptState
from lattice.observations import ObservationStore
from lattice.store import LatticeConflict
from lattice.supervisor import ExecutionSupervisor
from lattice.execution.provider_evidence import CONTRACT


def prepared(env, label='a'):
    store=env['store']
    draft=store.create_draft(DraftCreate(project_id=env['project']['project_id'],actor_binding={'kind':'direct'},prompt=label,route=env['route']))
    invocation=env['lattice'].seal(draft['draft_id'])
    attempt=store.create_attempt(invocation['invocation_id'],'scan-'+label,'old-boot',9999999999)
    identity=attempt['attempt_id']
    store.mark_attempt_running(identity)
    store.finish_attempt(identity,state=AttemptState.interrupted,failure_kind='fixture')
    request=store.blobs.put(b'{}')
    with store.transaction() as conn:
        store._event(conn,project_id=env['project']['project_id'],event_type='attempt.journal',subject_type='attempt',subject_id=identity,payload={
            'path':'unused','request_ref':'lattice:blob/'+request,'evidence_contract':CONTRACT,
            'channels':{'stdout':{'role':'provider-output','parser':'provider-jsonl','stream_id':'fixture'}}})
    return identity


def events(store, attempt):
    with store._connect() as conn:
        return [json.loads(row[0]) for row in conn.execute("SELECT payload_json FROM events WHERE subject_type='attempt' AND subject_id=? AND event_type='attempt.observation' ORDER BY seq",(attempt,))]


def drain(steps, limit=10000):
    values=[]
    try:
        for _ in range(limit):
            try: values.append(next(steps))
            except StopIteration as done: return values, done.value
        pytest.fail('scanner failed to settle within fixture budget')
    finally:
        steps.close()


class ReadMeter:
    """Observe actual source read syscalls, independently of reported progress."""
    def __init__(self, monkeypatch, root):
        self.reads=[]
        original=os.fdopen
        meter=self
        class Traced:
            def __init__(self, stream): self.stream=stream
            def __enter__(self): return self
            def __exit__(self,*args): return self.stream.__exit__(*args)
            def __getattr__(self,name): return getattr(self.stream,name)
            def read(self,n=-1):
                value=self.stream.read(n);meter.reads.append(len(value));return value
        def opened(fd,*args,**kwargs):
            stream=original(fd,*args,**kwargs)
            # Only unbuffered source descriptors belong to the scanner.
            return Traced(stream) if kwargs.get('buffering')==0 else stream
        monkeypatch.setattr(os,'fdopen',opened)


@pytest.mark.oracle
def test_prefix_yields_actual_bytes_and_exact_lf_record(lattice_env, monkeypatch):
    store=lattice_env['store'];obs=ObservationStore(store);attempt=prepared(lattice_env)
    text='café\u2028'+('x'*210)
    raw=json.dumps({'type':'assistant','message':{'content':text}},ensure_ascii=False).encode()
    splits=[raw[:31],raw[31:108],raw[108:]]
    for part in splits: obs.append(attempt,'stdout',part,index=False)
    meter=ReadMeter(monkeypatch,store.config.blobs)
    steps=obs.reindex_steps(attempt,'stdout',max_bytes=17,max_lines=32)
    visits=[]
    while True:
        before=sum(meter.reads)
        try: step=next(steps)
        except StopIteration as done:
            assert sum(meter.reads)-before<=17
            assert done.value=={'work_remaining':False};break
        consumed=sum(meter.reads)-before
        assert consumed<=17
        assert consumed==step['bytes']
        visits.append(step)
        assert events(store,attempt)==[]
    assert len(visits)>10 and sum(meter.reads)==2*len(raw)
    assert obs.index_status(attempt)['state']=='pending'
    assert obs.index_status(attempt)['indexed_bytes']==0
    # A later LF uses the same format, bytes and normalized fact as before.
    obs.append(attempt,'stdout',b'\n',index=False)
    values,done=drain(obs.reindex_steps(attempt,'stdout',max_bytes=19))
    found=events(store,attempt)
    assert len(found)==1
    assert found[0]['sha256']==hashlib.sha256(raw+b'\n').hexdigest()
    assert store.blobs.get(found[0]['sha256'])==raw+b'\n'
    assert found[0]['framing']=='json-object'
    assert found[0]['records']==[{'kind':'message','role':'assistant','text':text}]
    assert found[0]['offset']==0 and found[0]['end_offset']==len(raw)+1
    assert obs.index_status(attempt)['state']=='complete'


@pytest.mark.oracle
@pytest.mark.parametrize('damage',['hash','mid-scan','missing'])
def test_corrupt_extent_refuses_before_any_line_publication(lattice_env, monkeypatch, damage):
    store=lattice_env['store'];obs=ObservationStore(store);attempt=prepared(lattice_env)
    raw=b'{"type":"turn.started"}\n'+b'padding'*25
    obs.append(attempt,'stdout',raw,index=False)
    path=store.blobs.path_for(hashlib.sha256(raw).hexdigest())
    steps=obs.reindex_steps(attempt,'stdout',max_bytes=13)
    if damage=='hash': path.write_bytes(raw[:-1]+b'!')
    elif damage=='missing': path.rename(path.with_suffix('.withheld'))
    else:
        while next(steps)['phase']!='scanning': pass
        path.write_bytes(raw[:-1]+b'!')
    with pytest.raises((OSError,LatticeConflict)):
        drain(steps)
    assert events(store,attempt)==[]
    assert obs.index_status(attempt)['indexed_bytes']==0


@pytest.mark.oracle
@pytest.mark.parametrize('framing,raw,records',[
    ('unparsed',b'\xffoops\n',[]),
    ('nonobject',b'[1,2]\n',[]),
    ('json-object',b'{"type":"turn.started"}\n',[{'kind':'lifecycle','detail':{'type':'turn.started'}}]),
])
def test_framing_and_sync_response_unchanged(lattice_env, framing, raw, records):
    store=lattice_env['store'];obs=ObservationStore(store);attempt=prepared(lattice_env)
    obs.append(attempt,'stdout',raw,index=False)
    status=obs.reindex(attempt,'stdout',max_bytes=3)
    assert status==obs.index_status(attempt)
    found=events(store,attempt)
    assert found[0]['framing']==framing and found[0]['records']==records
    assert found[0]['sha256']==hashlib.sha256(raw).hexdigest()


@pytest.mark.oracle
def test_interrupt_then_new_operator_uses_raw_without_duplicate_events(lattice_env):
    store=lattice_env['store'];obs=ObservationStore(store);attempt=prepared(lattice_env)
    first=b'{"type":"turn.started"}\n'
    second=b'{"type":"assistant","message":{"content":"'+b'x'*110+b'"}}\n'
    obs.append(attempt,'stdout',first,index=False)
    obs.reindex(attempt,'stdout')
    admitted=events(store,attempt)
    obs.append(attempt,'stdout',second,index=False)
    steps=obs.reindex_steps(attempt,'stdout',max_bytes=11)
    step=next(steps)
    if step['phase']=='metadata': step=next(steps)
    assert step['bytes']==11
    steps.close()
    # A fresh Store/scanner has no in-memory continuation cursor or spool.
    replacement=ObservationStore(LatticeStore(lattice_env['config']))
    drain(replacement.reindex_steps(attempt,'stdout',max_bytes=11))
    found=events(store,attempt)
    assert found[0]==admitted[0] and len(found)==2
    assert found[1]['sha256']==hashlib.sha256(second).hexdigest()
    drain(replacement.reindex_steps(attempt,'stdout',max_bytes=11))
    assert events(store,attempt)==found


@pytest.mark.oracle
def test_external_frontier_progress_discards_private_scanner(lattice_env):
    store=lattice_env['store'];obs=ObservationStore(store);attempt=prepared(lattice_env)
    raw=b'{"type":"turn.started"}\n'*3
    obs.append(attempt,'stdout',raw,index=False)
    steps=obs.reindex_steps(attempt,'stdout',max_bytes=7)
    next(steps)
    ObservationStore(store).reindex(attempt,'stdout')
    with pytest.raises(StopIteration) as stopped: next(steps)
    assert stopped.value.value=={'work_remaining':True}
    assert len(events(store,attempt))==3


@pytest.mark.oracle
def test_existing_object_limit_precedes_spool_write_and_allows_boundary(lattice_env, monkeypatch):
    import lattice.execution.process as limits
    import lattice.observations as implementation
    store=lattice_env['store'];obs=ObservationStore(store)
    limit=47;monkeypatch.setattr(limits,'MAX_MODEL_OUTPUT_BYTES',limit)
    real=implementation.tempfile.TemporaryFile;spools=[]
    class Spool:
        def __init__(self): self.inner=real();self.highwater=0;spools.append(self)
        def __enter__(self): return self
        def __exit__(self,*args): return self.inner.__exit__(*args)
        def __getattr__(self,name): return getattr(self.inner,name)
        def write(self,raw):
            assert self.inner.tell()+len(raw)<=limit
            n=self.inner.write(raw);self.highwater=max(self.highwater,self.inner.tell());return n
    monkeypatch.setattr(implementation.tempfile,'TemporaryFile',lambda **kwargs:Spool())
    okay=prepared(lattice_env,'okay')
    # Total extent exceeds the line limit, while each supported line fits.
    obs.append(okay,'stdout',b' '*46+b'\n'+b' '*46+b'\n',index=False)
    drain(obs.reindex_steps(okay,'stdout',max_bytes=9))
    assert len(events(store,okay))==2 and max(x.highwater for x in spools)==47
    bad=prepared(lattice_env,'too-large')
    obs.append(bad,'stdout',b'x'*48,index=False)
    with pytest.raises(LatticeConflict,match='supported object limit'):
        drain(obs.reindex_steps(bad,'stdout',max_bytes=9))
    assert events(store,bad)==[] and obs.index_status(bad)['state']=='pending'
    assert obs.bytes(bad,'stdout')==b'x'*48


@pytest.mark.asyncio
@pytest.mark.oracle
async def test_scheduler_fairness_tail_eof_and_later_lf(lattice_env, monkeypatch):
    import lattice.supervisor as implementation
    monkeypatch.setattr(implementation,'INDEX_QUANTUM_BYTES',13)
    store=lattice_env['store'];obs=ObservationStore(store)
    large=prepared(lattice_env,'large');peer=prepared(lattice_env,'peer')
    prefix=b'{"type":"assistant","message":{"content":"'+b'x'*120+b'"}}'
    obs.append(large,'stdout',prefix,index=False)
    obs.append(peer,'stdout',b'{"type":"turn.started"}\n',index=False)
    supervisor=ExecutionSupervisor(store)
    visits=[];peer_before_large_settled=[]
    original=supervisor._index_terminal_attempt
    def quantum(attempt):
        visits.append(attempt)
        assert len(visits)<500, 'idle tail self-scheduled without new bytes'
        value=original(attempt)
        if events(store,peer) and obs.index_status(large)['indexed_bytes']==0 and large in supervisor._index_steps:
            peer_before_large_settled.append(True)
        return value
    monkeypatch.setattr(supervisor,'_index_terminal_attempt',quantum)
    try:
        supervisor._schedule_observation(large)
        supervisor._schedule_observation(peer)
        supervisor._ensure_recovery_worker()
        await asyncio.wait_for(supervisor.wait_observation_idle(),30)
        assert peer_before_large_settled
        assert events(store,peer) and not events(store,large)
        assert obs.index_status(large)['state']=='pending'
        assert not supervisor._index_steps
        count=len(visits)
        await asyncio.sleep(.03)
        assert len(visits)==count and supervisor._recovery_queue.qsize()==0
        obs.append(large,'stdout',b'\n',index=False)
        supervisor._schedule_observation(large)
        supervisor._ensure_recovery_worker()
        await asyncio.wait_for(supervisor.wait_observation_idle(),30)
        assert obs.index_status(large)['state']=='complete'
        assert len(events(store,large))==1
        assert events(store,large)[0]['sha256']==hashlib.sha256(prefix+b'\n').hexdigest()
        assert not supervisor._index_steps
    finally:
        supervisor._recovery_stop.set()
        await supervisor.stop()


@pytest.mark.asyncio
@pytest.mark.oracle
async def test_failed_internal_scanner_continuation_settles_then_explicit_retry(lattice_env, monkeypatch):
    import lattice.supervisor as implementation
    monkeypatch.setattr(implementation,'INDEX_QUANTUM_BYTES',13)
    store=lattice_env['store'];obs=ObservationStore(store);attempt=prepared(lattice_env)
    raw=b'{"type":"turn.started"}\n'
    obs.append(attempt,'stdout',raw,index=False)
    path=store.blobs.path_for(hashlib.sha256(raw).hexdigest())
    supervisor=ExecutionSupervisor(store);visits=[]
    original=supervisor._index_terminal_attempt
    def quantum(identity):
        visits.append(identity)
        assert len(visits)<12,'failed internal continuation restarted its census'
        if len(visits)==2: path.write_bytes(raw[:-1]+b'!')
        return original(identity)
    monkeypatch.setattr(supervisor,'_index_terminal_attempt',quantum)
    try:
        supervisor._schedule_observation(attempt);supervisor._ensure_recovery_worker()
        await asyncio.wait_for(supervisor.wait_observation_idle(),5)
        assert obs.index_status(attempt)['state']=='failed'
        assert not supervisor._index_steps and not supervisor._recovery_scan
        assert not events(store,attempt)
        path.write_bytes(raw)
        monkeypatch.setattr(supervisor,'_index_terminal_attempt',original)
        supervisor._schedule_observation(attempt);supervisor._ensure_recovery_worker()
        await asyncio.wait_for(supervisor.wait_observation_idle(),5)
        assert obs.index_status(attempt)['state']=='complete'
        assert len(events(store,attempt))==1
        assert supervisor.startup_recovery_history
    finally:
        supervisor._recovery_stop.set();await supervisor.stop()


@pytest.mark.asyncio
@pytest.mark.oracle
async def test_stop_closes_retained_spool_and_leaves_restart_authority(lattice_env,monkeypatch):
    import lattice.supervisor as implementation
    monkeypatch.setattr(implementation,'INDEX_QUANTUM_BYTES',7)
    store=lattice_env['store'];obs=ObservationStore(store);attempt=prepared(lattice_env)
    raw=b'{"type":"turn.started"}\n'
    obs.append(attempt,'stdout',raw,index=False)
    supervisor=ExecutionSupervisor(store)
    assert supervisor._index_terminal_attempt(attempt)
    assert supervisor._index_steps
    retained=supervisor._index_steps[attempt]
    await supervisor.stop()
    assert inspect.getgeneratorstate(retained)=='GEN_CLOSED'
    assert not supervisor._index_steps
    assert not events(store,attempt)
    obs.reindex(attempt,'stdout')
    assert len(events(store,attempt))==1


@pytest.mark.oracle
def test_pinned_eof_reschedules_only_new_channel_bytes(lattice_env):
    store=lattice_env['store'];obs=ObservationStore(store);attempt=prepared(lattice_env)
    raw=b'{"type":"turn.started"}'
    obs.append(attempt,'stdout',raw,index=False)
    steps=obs.reindex_steps(attempt,'stdout',max_bytes=7)
    next(steps)
    # A different channel must not turn the pinned stdout EOF into more work.
    with store.transaction() as conn:
        digest=store.blobs.put(b'diagnostic')
        store._event(conn,project_id=lattice_env['project']['project_id'],event_type='attempt.chunk',subject_type='attempt',subject_id=attempt,
                     payload={'channel':'stderr','offset':0,'byte_count':10,'sha256':digest})
    _,done=drain(steps)
    assert done=={'work_remaining':False} and not events(store,attempt)
    steps=obs.reindex_steps(attempt,'stdout',max_bytes=7)
    next(steps)
    obs.append(attempt,'stdout',b'\n',index=False)
    _,done=drain(steps)
    assert done=={'work_remaining':True} and not events(store,attempt)
    drain(obs.reindex_steps(attempt,'stdout',max_bytes=7))
    assert len(events(store,attempt))==1


@pytest.mark.oracle
def test_cancel_mid_scan_drops_private_state_but_not_raw(lattice_env):
    store=lattice_env['store'];obs=ObservationStore(store);attempt=prepared(lattice_env)
    raw=b'{"type":"turn.started"}\n'
    obs.append(attempt,'stdout',raw,index=False)
    stop=threading.Event()
    steps=obs.reindex_steps(attempt,'stdout',max_bytes=7,cancel_event=stop)
    while next(steps)['phase']!='scanning': pass
    stop.set()
    _,done=drain(steps)
    assert done=={'work_remaining':False}
    assert inspect.getgeneratorstate(steps)=='GEN_CLOSED'
    assert not events(store,attempt) and obs.bytes(attempt,'stdout')==raw
    obs.reindex(attempt,'stdout',max_bytes=7)
    assert len(events(store,attempt))==1


@pytest.mark.oracle
def test_record_quantum_retains_verified_extent_and_sync_line_limit(lattice_env, monkeypatch):
    store=lattice_env['store'];obs=ObservationStore(store);attempt=prepared(lattice_env)
    line=b'{"type":"turn.started"}\n';raw=line*17
    obs.append(attempt,'stdout',raw,index=False)
    meter=ReadMeter(monkeypatch,store.config.blobs)
    steps=obs.reindex_steps(attempt,'stdout',max_bytes=29,max_lines=3)
    previous=0;publication_steps=0
    while True:
        before=sum(meter.reads)
        try: step=next(steps)
        except StopIteration: break
        assert sum(meter.reads)-before<=29
        count=len(events(store,attempt))
        if step['phase']=='publishing':
            assert count-previous==3
            previous=count;publication_steps+=1
    assert publication_steps==5 and len(events(store,attempt))==17
    assert sum(meter.reads)==2*len(raw), 'verified prefix was reread between record quanta'
    other=prepared(lattice_env,'sync-limit')
    obs.append(other,'stdout',raw,index=False)
    status=obs.reindex(other,'stdout',max_bytes=29,max_lines=2)
    assert len(events(store,other))==2
    assert status['indexed_bytes']==2*len(line) and status['state']=='pending'
    obs.reindex(other,'stdout',max_bytes=29)
    assert len(events(store,other))==17
    assert obs.bytes(other,'stdout')==raw


@pytest.mark.oracle
@pytest.mark.parametrize('phase',['scanning','publishing'])
@pytest.mark.parametrize('damage',['in-place','replaced'])
def test_resumed_verified_extent_rejects_changed_unread_bytes(lattice_env, phase, damage):
    store=lattice_env['store'];obs=ObservationStore(store);attempt=prepared(lattice_env)
    first=b'{"type":"turn.started"}\n'
    second=b'{"type":"assistant","message":{"content":"truthful"}}\n'
    raw=first+second
    obs.append(attempt,'stdout',raw,index=False)
    path=store.blobs.path_for(hashlib.sha256(raw).hexdigest())
    steps=obs.reindex_steps(attempt,'stdout',max_bytes=7,max_lines=1)
    for _ in range(100):
        if next(steps)['phase']==phase:
            break
    else:
        pytest.fail('fixture did not reach the named yield')
    admitted=events(store,attempt)
    assert len(admitted)==(1 if phase=='publishing' else 0)
    # Same-length mutation is beyond the current read buffer. A replacement
    # also leaves the old, verified descriptor alive across the yield.
    if damage=='replaced':
        path.rename(path.with_suffix('.original'))
    path.write_bytes(raw.replace(b'truthful',b'tampered'))
    with pytest.raises(LatticeConflict,match='extent changed'):
        drain(steps)
    assert events(store,attempt)==admitted
    assert obs.index_status(attempt)['indexed_bytes']==(len(first) if admitted else 0)
    for event in admitted:
        assert store.blobs.get(event['sha256'])==first
    assert inspect.getgeneratorstate(steps)=='GEN_CLOSED'
