"""Provider admission falsifiers over synthetic ledgers and local pipes only."""
import asyncio
import base64
import json
import queue
import subprocess
import sys
import threading
import os
import time
from contextlib import contextmanager
from pathlib import Path

import pytest

from lattice.contracts import AttemptState, ExecuteRequest
from lattice.conversation_contracts import ConversationContinue
from lattice.conversation_service import ConversationService
from lattice.execution import adapters, process
from lattice.execution.checkpoint import bind_request
from lattice.execution.journal import create_run_journal
from lattice.execution.provider_evidence import channel_declarations, initial_membership
from lattice.execution.sdk_transport import GuardedSDKTransport
from lattice.observations import ObservationStore
from lattice.store import LatticeConflict
from lattice.supervisor import ExecutionSupervisor
from test_recoverable_conversations import create, admit, execute
from test_process_ownership import owned_processes
from test_native_approvals import approval_env


@pytest.fixture
def stdin_writes(monkeypatch):
    """Observe successful descriptor writes to the actual child stdin pipe."""
    real_popen = subprocess.Popen
    real_write = os.write
    streams = []
    writes = []; entered = threading.Event(); returned = threading.Event()
    def popen(*args, **kwargs):
        proc = real_popen(*args, **kwargs)
        if proc.stdin is not None:
            streams.append(proc.stdin)
        return proc
    def write(fd, data):
        selected = any(not stream.closed and stream.fileno()==fd for stream in streams)
        if selected:
            entered.set()
        count = real_write(fd, data)
        if selected:
            writes.append(bytes(data[:count]))
            returned.set()
        return count
    monkeypatch.setattr(subprocess,'Popen',popen)
    monkeypatch.setattr(os,'write',write)
    return writes, entered, returned


def prepared(env, tmp_path, *, sidecar=False, mutating=False, sidecar_parser='opaque', runs_dir=None, legacy=False, conversation_key=None):
    if mutating:
        env = {**env, 'route': env['route'].model_copy(update={'execution_profile':'workspace-agent', 'workspace':str(tmp_path), 'tools':['shell'], 'sandbox':'workspace-write'})}
    if conversation_key is None:
        cs, identity = create(env)
    else:
        from lattice.conversations import ConversationStore
        from lattice.conversation_contracts import ConversationCreate
        cs = ConversationStore(env['store'])
        identity = cs.create(ConversationCreate(project_id=env['project']['project_id'], title='Resource peer', owning_task_ref='task:resource', route=env['route'], idempotency_key=conversation_key))['conversation_id']
    receipt = admit(env, cs, identity, 1)
    attempt = execute(env, cs, receipt['round_id'], 'request 1')
    root = create_run_journal('codex', subject=attempt['invocation_id'], model='fixture', effort='high', timeout=5, runs_dir=runs_dir or tmp_path/'runs')
    channels = channel_declarations(root.root, 'openai', {'native':tmp_path/'native'} if sidecar else {}, has_input=True)
    if sidecar:
        channels['sidecar:native']['parser']=sidecar_parser
    bind_request(root, prompt='exact café', provider_prompt='wire bytes', system_prompt='system', response_format='json-schema', resume_strategy='codex', metadata={'evidence_channels':channels})
    payload = initial_membership(root.root, env['store'].blobs)
    if legacy:
        payload = {'path':str(root.root), 'request_ref':payload['request_ref']}
    env['store'].record_event(project_id=env['project']['project_id'], event_type='attempt.journal', subject_type='attempt', subject_id=attempt['attempt_id'], payload={'invocation_id':attempt['invocation_id'], **payload})
    return identity, attempt['attempt_id'], root.root, payload


def event_payloads(store, attempt, kind):
    with store._connect() as conn:
        return [json.loads(row[0]) for row in conn.execute("SELECT payload_json FROM events WHERE subject_type='attempt' AND subject_id=? AND event_type=? ORDER BY seq", (attempt,kind))]


@pytest.mark.oracle
def test_initial_controls_are_exact_and_prompt_tampering_is_rejected(lattice_env, tmp_path):
    _, attempt, root, payload = prepared(lattice_env, tmp_path)
    assert set(payload['files']) == {'request.json','start.json','prompt.txt','provider-prompt.txt','system-prompt.txt','checkpoint.json'}
    for name, entry in payload['files'].items():
        assert lattice_env['store'].blobs.get(entry['sha256']) == (root/name).read_bytes()
        assert entry['byte_count'] == len((root/name).read_bytes())
    assert payload['channels']['stdin']['delivery'] == 'unresolved'
    (root/'provider-prompt.txt').write_bytes(b'tampered')
    with pytest.raises(ValueError, match='binding'):
        initial_membership(root, lattice_env['store'].blobs)


@pytest.mark.oracle
@pytest.mark.asyncio
@pytest.mark.parametrize('fault', [None, 'cas', 'commit'])
async def test_supervisor_initial_membership_commits_before_dispatch(lattice_env, tmp_path, monkeypatch, fault):
    cs, identity = create(lattice_env)
    round_ = admit(lattice_env,cs,identity,1)
    # Use the normal supervisor callback with an adapter fixture that stops
    # immediately after the dispatch gate. No executable/provider is invoked.
    from lattice.contracts import DraftCreate, DirectActorBinding
    draft = lattice_env['store'].create_draft(DraftCreate(project_id=lattice_env['project']['project_id'], actor_binding=DirectActorBinding(), prompt='request 1', route=lattice_env['route']))
    invocation = lattice_env['lattice'].seal(draft['draft_id'])
    cs.bind_execution(round_['round_id'], invocation['invocation_id'], {'mode':'fresh'})
    dispatched = []
    original_event = lattice_env['store'].record_event
    if fault == 'cas':
        monkeypatch.setattr(lattice_env['store'].blobs, 'put', lambda *args: (_ for _ in ()).throw(OSError('planted CAS failure')))
    if fault == 'commit':
        def fail_commit(**kwargs):
            if kwargs['event_type']=='attempt.journal':
                raise OSError('planted membership commit failure')
            return original_event(**kwargs)
        monkeypatch.setattr(lattice_env['store'],'record_event',fail_commit)

    def fixture(adapter, **kwargs):
        journal = create_run_journal('codex', subject='fixture', model='fixture', effort='high', timeout=5, runs_dir=tmp_path/'runs')
        bind_request(journal, prompt=kwargs['prompt'], response_format='json-schema', resume_strategy='codex', metadata={'evidence_channels':channel_declarations(journal.root,'openai',{},has_input=True)})
        kwargs['on_journal'](journal.root)
        with lattice_env['store']._connect() as conn:
            records = [json.loads(r[0]) for r in conn.execute("SELECT payload_json FROM events WHERE event_type='attempt.journal'")]
        assert len(records)==1 and records[0]['files']['checkpoint.json']['ref'].startswith('lattice:blob/')
        assert records[0]['optional_absences']==['provider-prompt.txt','system-prompt.txt']
        dispatched.append(True)
        raise OSError('synthetic stop after gate')

    monkeypatch.setattr('lattice.supervisor.invoke_subscription',fixture)
    supervisor = ExecutionSupervisor(lattice_env['store'])
    await supervisor.execute(invocation['invocation_id'],ExecuteRequest(idempotency_key='initial-gate'))
    await asyncio.gather(*list(supervisor._tasks.values()))
    assert dispatched == ([True] if fault is None else [])


@pytest.mark.oracle
def test_local_input_offsets_retries_and_roles(lattice_env, tmp_path):
    _, attempt, _, payload = prepared(lattice_env,tmp_path)
    observations = ObservationStore(lattice_env['store'])
    raw = b'\x00\xff{"type":"tool_use"}\n'
    observations.admit_input(attempt,0,raw)
    observations.admit_input(attempt,0,raw)
    assert observations.input_bytes(attempt)==raw
    assert observations.bytes(attempt,'stdin')==b''
    records=event_payloads(lattice_env['store'],attempt,'attempt.input-admitted')
    assert len(records)==1
    assert records[0]['stream_id']==payload['channels']['stdin']['stream_id']
    assert (records[0]['acceptance'],records[0]['delivery'],records[0]['replay'])==('local-attempted-delivery','unresolved','never')
    assert event_payloads(lattice_env['store'],attempt,'attempt.observation')==[]
    with pytest.raises(LatticeConflict,match='disagrees'):
        observations.admit_input(attempt,0,b'different')
    with pytest.raises(LatticeConflict,match='skip'):
        observations.admit_input(attempt,len(raw)+1,b'x')
    with pytest.raises(LatticeConflict,match='role'):
        observations.append(attempt,'stdin',raw)


@pytest.mark.oracle
@pytest.mark.asyncio
@pytest.mark.parametrize('fault', ['append','cas','sql','enqueue',None])
async def test_input_failures_separate_tails_commits_and_enqueue(lattice_env,tmp_path,monkeypatch,fault):
    _, attempt, root, _ = prepared(lattice_env,tmp_path)
    store=lattice_env['store']; observations=ObservationStore(store)
    stopped=threading.Event()

    def peer(command, **kwargs):
        assert stopped.wait(5)
        return subprocess.CompletedProcess(command,0,'','')

    monkeypatch.setattr('lattice.execution.sdk_transport.run_bounded',peer)
    native=GuardedSDKTransport(['synthetic'],cwd=tmp_path,env={},journal_root=root,timeout=5,cancel_event=threading.Event(),on_input_admitted=lambda offset,raw:observations.admit_input(attempt,offset,raw))
    await native.connect()
    raw=b'{"input":"caf\xc3\xa9"}\n'
    try:
        with monkeypatch.context() as patch:
            if fault=='append':
                def partial(descriptor, content):
                    import os
                    os.write(descriptor,content[:3])
                    raise OSError('planted partial append')
                patch.setattr('lattice.execution.provider_evidence.write_all',partial)
            elif fault=='cas':
                patch.setattr(store.blobs,'put',lambda *args: (_ for _ in ()).throw(OSError('planted CAS failure')))
            elif fault=='sql':
                original=store._event
                def event(conn,**kwargs):
                    result=original(conn,**kwargs)
                    if kwargs['event_type']=='attempt.input-admitted':
                        raise OSError('planted SQL rollback')
                    return result
                patch.setattr(store,'_event',event)
            elif fault=='enqueue':
                patch.setattr(native._inputs,'put_nowait',lambda *args: (_ for _ in ()).throw(OSError('planted enqueue failure')))
            if fault:
                with pytest.raises(OSError,match='planted'):
                    await native.write(raw.decode())
            else:
                await native.write(raw.decode())
        expected=raw if fault in (None,'enqueue') else b''
        assert observations.input_bytes(attempt)==expected
        assert native._accepted_bytes==len(expected)
        assert native._inputs.qsize()==(1 if fault is None else 0)
        assert native.cancel.is_set()==(fault is not None)
        assert (root/'stdin.accepted.log').read_bytes()==(raw[:3] if fault=='append' else raw)
        # Reading retained evidence never re-enqueues an unresolved committed input.
        assert observations.input_bytes(attempt)==expected
        assert native._inputs.qsize()==(1 if fault is None else 0)
    finally:
        stopped.set()
        await native.close()


@pytest.mark.oracle
def test_output_admission_failure_prevents_checkpoint_reaction(tmp_path,monkeypatch):
    projected=[]
    monkeypatch.setattr(process,'observe_chunk',lambda *args:projected.append(args))
    def reject(channel,raw):
        raise OSError('planted output admission failure')
    with pytest.raises(OSError,match='planted output admission'):
        process.run_bounded([sys.executable,'-c',"import os; os.write(1,b'evidence')"],timeout=3,stdout_journal=tmp_path/'stdout.log',stderr_journal=tmp_path/'stderr.log',on_chunk=reject)
    assert (tmp_path/'stdout.log').read_bytes()==b'evidence'
    assert projected==[]


@pytest.mark.oracle
def test_adapter_admits_output_before_streaming_eof_reaction(tmp_path,monkeypatch):
    profile=next(a for a in adapters.DEFAULT_ADAPTERS if a.provider_code=='anthropic')
    monkeypatch.setattr(adapters.shutil,'which',lambda _:sys.executable)
    monkeypatch.setattr(adapters,'_cli_version',lambda _:'fixture')
    monkeypatch.setattr(adapters,'_binary_sha256',lambda _:'f'*64)
    reactions=[]
    monkeypatch.setattr(adapters.claude.StreamingInput,'observe',lambda *args:reactions.append(True))
    def peer(command,**kwargs):
        kwargs['on_chunk']('stdout',b'{"type":"result"}\n')
    monkeypatch.setattr(adapters,'run_bounded',peer)
    def reject(*args):
        raise OSError('planted durable admission failure')
    with pytest.raises(adapters.SubscriptionInvocationFailed,match='planted durable admission'):
        adapters.invoke_subscription(profile,prompt='fixture',schema={'type':'object'},runs_dir=tmp_path/'runs',subject='fixture',on_chunk=reject)
    assert reactions==[]


@pytest.mark.oracle
@pytest.mark.parametrize('change', [None,'replace','truncate','rewrite','admission-failure','missing-cas'])
def test_sidecar_exact_binary_precedes_projection_and_rejects_changed_source(lattice_env,tmp_path,monkeypatch,change):
    _,attempt,root,_=prepared(lattice_env,tmp_path,sidecar=True)
    observations=ObservationStore(lattice_env['store'])
    source=tmp_path/'native'; raw=b'\x00\xffbinary\xc3'
    source.write_bytes(raw)
    projected_marker=tmp_path/'projected'
    admitted=[]; projected=[]
    def observe(name,offset,chunk,identity):
        assert projected==[]
        if change=='admission-failure':
            raise OSError('planted sidecar admission failure')
        if change=='missing-cas':
            raise FileNotFoundError('planted missing sidecar CAS')
        observations.append(attempt,'sidecar:'+name,chunk,offset=offset,source=identity)
        admitted.append(chunk)
    def project(root_,name,chunk):
        assert observations.bytes(attempt,'sidecar:'+name)==raw
        projected.append(chunk)
        if change=='replace':
            replacement=tmp_path/'replacement';replacement.write_bytes(b'new-source');replacement.replace(source)
        elif change=='truncate':
            source.write_bytes(b'x')
        elif change=='rewrite':
            source.write_bytes(b'changed!!')
        projected_marker.touch()
    monkeypatch.setattr(process,'observe_sidecar',project)
    options=dict(timeout=3,stdout_journal=root/'stdout.log',stderr_journal=root/'stderr.log',observed_files={'native':source},on_sidecar=observe)
    command=[sys.executable,'-c',f'from pathlib import Path; import time\nwhile not Path({str(projected_marker)!r}).exists(): time.sleep(.01)']
    if change:
        with pytest.raises(OSError,match='sidecar'):
            process.run_bounded(command,**options)
    else:
        process.run_bounded(command,**options)
    assert observations.bytes(attempt,'sidecar:native')==(b'' if change in ('admission-failure','missing-cas') else raw)
    assert projected==([] if change in ('admission-failure','missing-cas') else [raw])


@pytest.mark.oracle
def test_portable_history_keeps_binary_sidecar_input_and_uncertainty_after_continuation(lattice_env,tmp_path,monkeypatch):
    identity,attempt,root,_=prepared(lattice_env,tmp_path,sidecar=True,mutating=True)
    observations=ObservationStore(lattice_env['store'])
    raw=b'\x00\xffunknown action\n'
    observations.append(attempt,'sidecar:native',raw,offset=0,source={'device':1,'inode':2})
    # An input-shaped tool result is transport evidence, never acknowledgment.
    observations.admit_input(attempt,0,b'{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"effect"}]}}\n')
    output=b'{"type":"item.started","item":{"id":"effect","type":"command_execution","command":"mutate"}}\n'
    monkeypatch.setattr(ObservationStore,'reindex',lambda *args:None)
    observations.append(attempt,'stdout',output)
    lattice_env['store'].finish_attempt(attempt,state=AttemptState.interrupted,failure_kind='operator_interruption')
    service=ConversationService(lattice_env['store'])
    preview=service.preview(identity)
    records={item['channel']:item for item in preview['history']['unfinished_observations']}
    assert base64.b64decode(records['sidecar:native']['content'])==raw
    assert records['stdin']['role']=='transport-input' and records['stdin']['delivery']=='unresolved'
    effects=preview['history']['uncertain_effects']
    assert len(effects)==2
    dispositions=[{'attempt_id':attempt,'tool_id':effect['tool_id'],'disposition':'do_not_repeat','evidence':'Synthetic operator inspected unknown effect.'} for effect in effects]
    preview=service.preview(identity,effect_dispositions=dispositions)
    request=ConversationContinue(expected_revision=preview['revision'],idempotency_key='continue-evidence',expected_preview_sha256=preview['preview_sha256'],effect_dispositions=dispositions)
    receipt=service.seal(identity,continuation=request)
    a=lattice_env['store'].create_attempt(receipt['invocation_id'],'continued','fixture',2_000_000_000)
    compiled=lattice_env['lattice'].inspect(receipt['invocation_id'])['compiled_prompt']
    journal=create_run_journal('codex',subject=receipt['invocation_id'],model='fixture',effort='high',timeout=5,runs_dir=tmp_path/'continued-runs')
    bind_request(journal,prompt=compiled,response_format='json-schema',resume_strategy='codex',metadata={'evidence_channels':channel_declarations(journal.root,'openai',{},has_input=True)})
    membership=initial_membership(journal.root,lattice_env['store'].blobs)
    lattice_env['store'].record_event(project_id=lattice_env['project']['project_id'],event_type='attempt.journal',subject_type='attempt',subject_id=a['attempt_id'],payload={'invocation_id':receipt['invocation_id'],**membership})
    observations.admit_input(a['attempt_id'],0,compiled.encode())
    lattice_env['store'].finish_attempt(a['attempt_id'],state=AttemptState.interrupted,failure_kind='operator_interruption')
    later=ConversationService(lattice_env['store']).preview(identity)
    assert later['history']['uncertain_effects']==effects
    assert later['effect_dispositions']==dispositions
    assert not any(b['code']=='uncertain_mutating_effect' for b in later['blockers'])
    inputs={o['attempt_id']:o for o in later['history']['unfinished_observations'] if o['channel']=='stdin'}
    assert inputs[attempt]['content'].encode()==observations.input_bytes(attempt), 'novel input was discarded'
    reference=inputs[a['attempt_id']]['content_reference']
    assert 'content' not in inputs[a['attempt_id']]
    assert lattice_env['store'].blobs.get(reference['ref'].split('/')[-1])==compiled.encode()
    assert reference['invocation_id']==receipt['invocation_id']
    assert inputs[a['attempt_id']]['delivery']=='unresolved' and inputs[a['attempt_id']]['replay']=='never'
    continued=ConversationService(lattice_env['store']).seal(identity,continuation=ConversationContinue(expected_revision=later['revision'],idempotency_key='continue-addressable-evidence',expected_preview_sha256=later['preview_sha256'],confirmed_reason_sha256s=[r['reason_sha256'] for r in later['required_confirmations']]))
    compiled=lattice_env['lattice'].inspect(continued['invocation_id'])['compiled_prompt']
    assert 'transport-input' in compiled and base64.b64encode(raw).decode() in compiled
    assert reference['ref'] in compiled and compiled.count('LATTICE-CONVERSATION/10')==1


@pytest.mark.oracle
@pytest.mark.parametrize('legacy',[False,True])
def test_incomplete_result_cannot_clear_action(lattice_env,tmp_path,legacy):
    identity,attempt,_,_=prepared(lattice_env,tmp_path,mutating=True,legacy=legacy)
    raw=b'{"type":"item.started","item":{"id":"effect","type":"command_execution"}}\n'+b'{"type":"item.completed","item":{"id":"effect","type":"command_execution","status":"completed","exit_code":0}}'
    ObservationStore(lattice_env['store']).append(attempt,'stdout',raw)
    lattice_env['store'].finish_attempt(attempt,state=AttemptState.interrupted,failure_kind='operator_interruption')
    effects=ConversationService(lattice_env['store']).preview(identity)['history']['uncertain_effects']
    assert any(e['request'].get('id')=='effect' for e in effects)
    assert any(e['request']['name']=='unparsed-provider-record' for e in effects)


@pytest.mark.oracle
def test_non_sdk_broken_pipe_preserves_only_local_acceptance(lattice_env,tmp_path):
    _,attempt,root,_=prepared(lattice_env,tmp_path)
    observations=ObservationStore(lattice_env['store'])
    closed=threading.Event()
    raw=b'x'*65536
    def output(channel,chunk):
        if channel=='stdout' and b'closed' in chunk:
            closed.set()
    def accepted(offset,chunk):
        assert closed.wait(2), 'peer must close its read end before the attempted write'
        observations.admit_input(attempt,offset,chunk)
    command=[sys.executable,'-c',"import os; os.close(0); os.write(1,b'closed')"]
    result=process.run_bounded(command,timeout=3,input_text=raw.decode(),stdout_journal=root/'stdout.log',stderr_journal=root/'stderr.log',on_chunk=output,on_input_admitted=accepted)
    assert result.returncode==0
    assert observations.input_bytes(attempt)==raw
    records=event_payloads(lattice_env['store'],attempt,'attempt.input-admitted')
    assert len(records)==1 and records[0]['delivery']=='unresolved'


@pytest.mark.oracle
def test_declared_sidecar_split_protocol_and_cross_stream_result(lattice_env,tmp_path):
    identity,attempt,_,_=prepared(lattice_env,tmp_path,sidecar=True,mutating=True,sidecar_parser='provider-jsonl')
    observations=ObservationStore(lattice_env['store'])
    raw=b'{"type":"item.started","item":{"id":"one","type":"command_execution","command":"caf\xc3\xa9"}}\n'
    boundary=raw.index(b'\xc3')+1
    source={'device':1,'inode':2}
    observations.append(attempt,'sidecar:native',raw[:boundary],offset=0,source=source)
    observations.append(attempt,'sidecar:native',raw[boundary:],offset=boundary,source=source)
    observations.append(attempt,'sidecar:native',raw,offset=0,source=source)
    assert observations.bytes(attempt,'sidecar:native')==raw
    assert len(event_payloads(lattice_env['store'],attempt,'attempt.observation'))==1
    with pytest.raises(LatticeConflict,match='source identity'):
        observations.append(attempt,'sidecar:native',b'x',offset=len(raw),source={'device':1,'inode':3})
    with pytest.raises(LatticeConflict,match='skip'):
        observations.append(attempt,'sidecar:native',b'x',offset=len(raw)+1,source=source)
    observations.append(attempt,'stdout',b'{"type":"item.completed","item":{"id":"one","type":"command_execution","status":"completed","exit_code":0}}\n')
    lattice_env['store'].finish_attempt(attempt,state=AttemptState.interrupted,failure_kind='operator_interruption')
    effects=ConversationService(lattice_env['store']).preview(identity)['history']['uncertain_effects']
    assert len(effects)==1 and effects[0]['request']['id']=='one'


@pytest.mark.oracle
def test_declared_frontier_never_imports_raw_tails(lattice_env,tmp_path):
    _,attempt,root,_=prepared(lattice_env,tmp_path)
    observations=ObservationStore(lattice_env['store'])
    raw=b'{"type":"thread.started","thread_id":"admitted"}\n'
    observations.append(attempt,'stdout',raw)
    (root/'stdout.log').write_bytes(raw+b'{"type":"result","is_error":false,"subtype":"success"}\n')
    observations.reconcile_journal(attempt,root)
    assert observations.bytes(attempt,'stdout')==raw
    assert len(event_payloads(lattice_env['store'],attempt,'attempt.chunk'))==1
    assert len(event_payloads(lattice_env['store'],attempt,'attempt.observation'))==1


@pytest.mark.oracle
def test_legacy_raw_input_cannot_acquire_acceptance(lattice_env,tmp_path):
    cs,identity=create(lattice_env)
    receipt=admit(lattice_env,cs,identity,1)
    a=execute(lattice_env,cs,receipt['round_id'],'request 1')
    (tmp_path/'stdin.accepted.log').write_bytes(b'old raw bytes')
    observations=ObservationStore(lattice_env['store'])
    with pytest.raises(LatticeConflict,match='explicit channel membership'):
        observations.admit_input(a['attempt_id'],0,b'old raw bytes')
    observations.reconcile_journal(a['attempt_id'],tmp_path)
    assert observations.input_bytes(a['attempt_id'])==b''


@pytest.mark.oracle
@pytest.mark.parametrize('refused', [False,True])
def test_actual_adapter_dispatch_gate(lattice_env,tmp_path,monkeypatch,refused):
    cs,identity=create(lattice_env)
    receipt=admit(lattice_env,cs,identity,1)
    a=execute(lattice_env,cs,receipt['round_id'],'request 1')
    store=lattice_env['store']
    profile=next(p for p in adapters.DEFAULT_ADAPTERS if p.provider_code=='openai')
    monkeypatch.setattr(adapters.shutil,'which',lambda _:sys.executable)
    monkeypatch.setattr(adapters,'_cli_version',lambda _:'fixture')
    monkeypatch.setattr(adapters,'_binary_sha256',lambda _:'f'*64)
    dispatched=[]
    def membership(root):
        payload=initial_membership(root,store.blobs)
        if refused:
            raise OSError('planted initial membership failure')
        store.record_event(project_id=lattice_env['project']['project_id'],event_type='attempt.journal',subject_type='attempt',subject_id=a['attempt_id'],payload=payload)
    def dispatch(command,**kwargs):
        assert len(event_payloads(store,a['attempt_id'],'attempt.journal'))==1, 'dispatch must follow committed initial membership'
        dispatched.append(True)
        raise OSError('synthetic stop after dispatch gate')
    monkeypatch.setattr(adapters,'run_bounded',dispatch)
    error=OSError if refused else adapters.SubscriptionInvocationFailed
    with pytest.raises(error):
        adapters.invoke_subscription(profile,prompt='request 1',schema={'type':'object'},runs_dir=tmp_path/'runs',subject='fixture',on_journal=membership)
    assert dispatched==([] if refused else [True])


@pytest.mark.oracle
@pytest.mark.parametrize('mode', ['one-shot','queued'])
def test_non_sdk_admission_failure_precedes_pipe_write(tmp_path,stdin_writes,mode):
    raw=b'exact wire bytes\n'
    messages=queue.Queue()
    messages.put(raw)
    def reject(offset,chunk):
        assert offset==0 and chunk==raw
        raise OSError('planted local admission failure')
    with pytest.raises(OSError,match='planted local admission'):
        process.run_bounded([sys.executable,'-c','import sys; sys.stdin.buffer.read()'],timeout=3,
                            **({'input_text':raw.decode()} if mode=='one-shot' else {'input_messages':messages}),
                            stdout_journal=tmp_path/'stdout.log',stderr_journal=tmp_path/'stderr.log',on_input_admitted=reject)
    assert stdin_writes[0]==[]
    assert (tmp_path/'stdin.accepted.log').read_bytes()==raw


@pytest.mark.oracle
@pytest.mark.parametrize('boundary', ['output', 'sidecar', 'input', 'input-broken-pipe'])
def test_persistence_failure_ends_live_owned_peer(tmp_path, monkeypatch, owned_processes, boundary):
    """A peer remains alive and fills stdout until the owner stops it."""
    raw = b'\x00\xffdiagnostic\xc3'
    source = tmp_path/'native'
    source.write_bytes(raw)
    reactions = []
    monkeypatch.setattr(process, 'observe_chunk', lambda *args: reactions.append('output'))
    monkeypatch.setattr(process, 'observe_sidecar', lambda *args: reactions.append('sidecar'))
    def reject(*args):
        error = BrokenPipeError if boundary == 'input-broken-pipe' else OSError
        raise error('planted persistence failure')
    # The input-failure peer keeps stdin open; ordinary EOF cannot end it.
    code = "import os,time\nwhile True:\n os.write(1,b'\\x00\\xffdiagnostic\\xc3'*4096)\n time.sleep(.001)"
    options = dict(timeout=1.5, stdout_journal=tmp_path/'stdout.log', stderr_journal=tmp_path/'stderr.log')
    if boundary == 'output':
        options['on_chunk'] = reject
    elif boundary == 'sidecar':
        options.update(observed_files={'native': source}, on_sidecar=reject)
    else:
        options.update(input_text='unresolved input', on_input_admitted=reject)
        # Suppress unrelated output projections; this case tests input only.
        monkeypatch.setattr(process, 'observe_chunk', lambda *args: None)
    start = time.monotonic()
    with pytest.raises(OSError, match='planted persistence failure'):
        process.run_bounded([sys.executable, '-c', code], **options)
    assert time.monotonic()-start < 1.4, 'failure must stop the peer without waiting for execution timeout'
    assert all(child.poll() is not None for child in owned_processes)
    assert reactions == []
    diagnostic = (tmp_path/'sidecar-native.observed.log') if boundary == 'sidecar' else tmp_path/('stdin.accepted.log' if boundary.startswith('input') else 'stdout.log')
    assert diagnostic.read_bytes().startswith(b'unresolved input' if boundary.startswith('input') else raw)


@pytest.mark.oracle
def test_noisy_output_cost_sample(lattice_env, tmp_path, monkeypatch):
    """Small real-CAS/SQLite sample; read width is fixed, timings are descriptive."""
    _, attempt, root, _ = prepared(lattice_env, tmp_path)
    store = lattice_env['store']; observations = ObservationStore(store)
    lines = [json.dumps({'type':'thread.started', 'thread_id':str(i), 'pad':'x'*540}, separators=(',', ':')).encode()+b'\n' for i in range(128)]
    raw = b''.join(lines)
    source = tmp_path/'producer.bin'; source.write_bytes(raw)
    counts = {'pipe_reads':0, 'fsync_calls':0, 'transactions':0, 'admissions':0}
    original_read = os.read; original_sync = os.fsync; original_transaction = store.transaction
    @contextmanager
    def transaction():
        counts['transactions'] += 1
        with original_transaction() as conn:
            yield conn
    def read(fd, size):
        if threading.current_thread().name == 'process-stdout-journal':
            value = original_read(fd, min(size, 611))
            counts['pipe_reads'] += bool(value)
            return value
        return original_read(fd, size)
    def sync(fd):
        counts['fsync_calls'] += 1
        return original_sync(fd)
    def accept(channel, chunk):
        counts['admissions'] += 1
        observations.append(attempt, channel, chunk)
    monkeypatch.setattr(os, 'read', read)
    monkeypatch.setattr(os, 'fsync', sync)
    monkeypatch.setattr(store, 'transaction', transaction)
    before_objects = set(store.blobs.root.glob('*/*'))
    latencies = []; stop = threading.Event(); active = threading.Event()
    def foreground():
        # An independent writer competes for the same SQLite reservation.
        active.set()
        while not stop.is_set():
            start = time.monotonic()
            with original_transaction():
                pass
            latencies.append(time.monotonic()-start)
            stop.wait(.005)
    foreground_thread = threading.Thread(target=foreground)
    foreground_thread.start(); assert active.wait(1)
    start = time.monotonic()
    try:
        result = process.run_bounded([sys.executable, '-c', 'import os,sys; os.write(1,open(sys.argv[1],"rb").read())', str(source)], timeout=15,
                                     stdout_journal=root/'stdout.log', stderr_journal=root/'stderr.log', on_chunk=accept)
    finally:
        elapsed = time.monotonic()-start
        stop.set(); foreground_thread.join(3)
    assert result.returncode == 0 and not foreground_thread.is_alive()
    assert observations.bytes(attempt, 'stdout') == raw == (root/'stdout.log').read_bytes()
    values = sorted(latencies)
    report = {**counts, 'bytes':len(raw), 'elapsed_seconds':elapsed,
              'new_objects':len(set(store.blobs.root.glob('*/*'))-before_objects),
              'foreground_samples':len(values), 'foreground_p50_seconds':values[len(values)//2],
              'foreground_p95_seconds':values[min(len(values)-1,int(len(values)*.95))], 'foreground_max_seconds':max(values),
              'limits':'128 synthetic JSONL frames, 611-byte reads, one competing local SQLite writer; fsync counts exclude SQLite internal sync and include Python file/directory sync; no throughput or installed-provider claim'}
    print('COST_SAMPLE '+json.dumps(report, sort_keys=True))
    if destination := os.environ.get('PROVIDER_COST_REPORT'):
        Path(destination).write_text(json.dumps(report, indent=2)+'\n')


@pytest.mark.oracle
@pytest.mark.parametrize('advance', [False, True])
def test_line_cas_does_not_reserve_writer_and_concurrent_index_is_idempotent(lattice_env, tmp_path, monkeypatch, advance):
    _, attempt, _, _ = prepared(lattice_env, tmp_path)
    store = lattice_env['store']; observations = ObservationStore(store)
    raw = b'{"type":"thread.started","thread_id":"one"}\n{"type":"thread.started","thread_id":"two"}\n'
    with monkeypatch.context() as patch:
        patch.setattr(ObservationStore, 'reindex', lambda *args: None)
        observations.append(attempt, 'stdout', raw)
    original = store.blobs.put_many
    puts = []
    def put(contents,**kwargs):
        contents=list(contents)
        with store._connect() as conn:
            conn.execute('PRAGMA busy_timeout=0')
            conn.execute('BEGIN IMMEDIATE')
            conn.rollback()
        puts.extend(contents)
        digests = original(contents,**kwargs)
        if advance and len(puts) == 2:
            with monkeypatch.context() as patch:
                patch.setattr(store.blobs, 'put_many', original)
                ObservationStore(store).reindex(attempt, 'stdout')
        return digests
    monkeypatch.setattr(store.blobs, 'put_many', put)
    observations.reindex(attempt, 'stdout')
    records = event_payloads(store, attempt, 'attempt.observation')
    assert puts == raw.splitlines(keepends=True)
    assert [r['records'][0]['session_id'] for r in records] == ['one', 'two']
    assert b''.join(store.blobs.get(r['sha256']) for r in records) == raw


@pytest.mark.oracle
@pytest.mark.asyncio
@pytest.mark.parametrize('fault', ['cas', 'sql', 'enqueue'])
async def test_sdk_input_failure_stops_real_live_peer(lattice_env, tmp_path, monkeypatch, owned_processes, fault):
    _, attempt, root, _ = prepared(lattice_env, tmp_path)
    store = lattice_env['store']; observations = ObservationStore(store)
    code = 'import time; print("{\\\"ready\\\":true}",flush=True); time.sleep(30)'
    native = GuardedSDKTransport([sys.executable, '-c', code], cwd=tmp_path, env={}, journal_root=root, timeout=5,
                                 cancel_event=threading.Event(), on_chunk=lambda channel, chunk: observations.append(attempt, channel, chunk),
                                 on_input_admitted=lambda offset, chunk: observations.admit_input(attempt, offset, chunk))
    await native.connect()
    messages = native.read_messages()
    try:
        assert await asyncio.wait_for(anext(messages), 2) == {'ready':True}
        raw = b'{"input":"unresolved"}\n'
        with monkeypatch.context() as patch:
            if fault == 'cas':
                patch.setattr(store.blobs, 'put', lambda *args: (_ for _ in ()).throw(OSError('planted input CAS failure')))
            elif fault == 'sql':
                original = store._event
                def event(conn, **kwargs):
                    value = original(conn, **kwargs)
                    if kwargs['event_type'] == 'attempt.input-admitted':
                        raise OSError('planted input SQL failure')
                    return value
                patch.setattr(store, '_event', event)
            else:
                patch.setattr(native._inputs, 'put_nowait', lambda *args: (_ for _ in ()).throw(OSError('planted input enqueue failure')))
            with pytest.raises(OSError, match='planted input'):
                await native.write(raw.decode())
        await asyncio.wait_for(asyncio.shield(native._task), 2)
        assert native.boundary_failure is not None and native.failure is not None
        assert native._inputs.qsize() == 0
        expected = raw if fault == 'enqueue' else b''
        assert observations.input_bytes(attempt) == expected
        assert (root/'stdin.accepted.log').read_bytes() == raw
        if expected:
            assert event_payloads(store, attempt, 'attempt.input-admitted')[0]['delivery'] == 'unresolved'
        assert all(child.poll() is not None for child in owned_processes)
    finally:
        await native.close()


@pytest.mark.oracle
def test_partial_binary_batch_flushes_before_reply_reaction(tmp_path):
    messages = queue.Queue()
    raw = b'\x00\xffsplit\xc3'
    received = []
    start = time.monotonic()
    def accept(channel, chunk):
        assert (tmp_path/'stdout.log').read_bytes() == raw
        received.append(chunk)
        messages.put(b'reply')
        messages.put(None)
    code = "import os; os.write(1,b'\\x00\\xffsplit\\xc3'); assert os.read(0,5)==b'reply'"
    result = process.run_bounded([sys.executable, '-c', code], timeout=2, input_messages=messages,
                                 stdout_journal=tmp_path/'stdout.log', stderr_journal=tmp_path/'stderr.log', on_chunk=accept)
    assert result.returncode == 0 and received == [raw]
    assert time.monotonic()-start < 1, 'a sub-size batch must flush without EOF or another read'


@pytest.mark.oracle
def test_sidecar_verification_has_bounded_scan_cadence(tmp_path, monkeypatch):
    source = tmp_path/'native'; raw = b'\x00\xff'*524288
    source.write_bytes(raw)
    original = Path.open; reads = []; projected = []
    class Reader:
        def __init__(self, handle): self.handle = handle
        def __enter__(self): return self
        def __exit__(self, *args): self.handle.close()
        def __getattr__(self, name): return getattr(self.handle, name)
        def read(self, size):
            value = self.handle.read(size); reads.append(len(value)); return value
    def open_(path, *args, **kwargs):
        handle = original(path, *args, **kwargs)
        return Reader(handle) if path == source else handle
    monkeypatch.setattr(Path, 'open', open_)
    monkeypatch.setattr(process, 'observe_sidecar', lambda root, name, chunk: projected.append(chunk))
    start = time.monotonic()
    result = process.run_bounded([sys.executable, '-c', 'import time; time.sleep(.65)'], timeout=2,
                                 stdout_journal=tmp_path/'stdout.log', stderr_journal=tmp_path/'stderr.log', observed_files={'native':source})
    elapsed = time.monotonic()-start
    assert result.returncode == 0 and b''.join(projected) == raw
    # One initial extent, periodic prefix validation, one mandatory final scan.
    assert sum(reads) <= (int(elapsed/process.SIDECAR_SCAN_SECONDS)+2)*len(raw)
    assert sum(reads) < 8*len(raw), '20ms full-prefix polling must not return'
    print('SIDECAR_SAMPLE '+json.dumps({'bytes':len(raw), 'source_read_bytes':sum(reads), 'elapsed_seconds':elapsed,
                                      'rate_budget_bytes_per_second':process.SIDECAR_VERIFY_BYTES_PER_SECOND,
                                      'minimum_scan_interval_seconds':process.SIDECAR_SCAN_SECONDS}))


@pytest.mark.oracle
@pytest.mark.parametrize('boundary', ['output', 'sidecar'])
@pytest.mark.parametrize('fault', ['write', 'sync', 'cas', 'sql'])
def test_failed_output_extent_never_reaches_ledger_or_reaction(lattice_env, tmp_path, monkeypatch, owned_processes, boundary, fault):
    _, attempt, root, _ = prepared(lattice_env, tmp_path, sidecar=boundary=='sidecar')
    store = lattice_env['store']; observations = ObservationStore(store)
    raw = b'\x00\xffexact\xc3'
    source = tmp_path/'native'; source.write_bytes(raw)
    reactions = []
    monkeypatch.setattr(process, 'observe_chunk', lambda *args: reactions.append('output'))
    monkeypatch.setattr(process, 'observe_sidecar', lambda *args: reactions.append('sidecar'))
    if fault == 'write':
        def partial(fd, content):
            os.write(fd, content[:3])
            raise OSError('planted raw write failure')
        monkeypatch.setattr(process, 'write_all', partial)
    elif fault == 'sync':
        monkeypatch.setattr(os, 'fsync', lambda fd: (_ for _ in ()).throw(OSError('planted raw sync failure')))
    elif fault == 'cas':
        monkeypatch.setattr(store.blobs, 'put', lambda *args: (_ for _ in ()).throw(OSError('planted output CAS failure')))
    else:
        original = store._event
        def event(conn, **kwargs):
            value = original(conn, **kwargs)
            if kwargs['event_type'] == 'attempt.chunk':
                raise OSError('planted output SQL rollback')
            return value
        monkeypatch.setattr(store, '_event', event)
    options = dict(stdout_journal=root/'stdout.log', stderr_journal=root/'stderr.log', timeout=3)
    if boundary == 'sidecar':
        options.update(observed_files={'native':source}, on_sidecar=lambda name, offset, chunk, identity: observations.append(attempt, 'sidecar:'+name, chunk, offset=offset, source=identity))
        code = 'import time; time.sleep(30)'
    else:
        options['on_chunk'] = lambda channel, chunk: observations.append(attempt, channel, chunk)
        code = "import os,time; os.write(1,b'\\x00\\xffexact\\xc3'); time.sleep(30)"
    with pytest.raises(OSError, match='planted') as failed:
        process.run_bounded([sys.executable, '-c', code], **options)
    assert event_payloads(store, attempt, 'attempt.chunk') == []
    assert event_payloads(store, attempt, 'attempt.observation') == []
    assert reactions == [] and all(child.poll() is not None for child in owned_processes)
    diagnostic = root/('sidecar-native.observed.log' if boundary=='sidecar' else 'stdout.log')
    assert diagnostic.read_bytes() == (raw[:3] if fault=='write' else raw)
    if boundary == 'sidecar':
        assert failed.value.diagnostic_bytes == raw
    else:
        assert failed.value.stdout_bytes == raw


@pytest.mark.oracle
def test_output_failure_does_not_attempt_final_sidecar_acceptance(tmp_path, monkeypatch, owned_processes):
    source = tmp_path/'native'; accepted = []; projected = []
    def reject(channel, chunk):
        source.write_bytes(b'unadmitted future sidecar')
        raise OSError('planted output failure before final sidecar')
    monkeypatch.setattr(process, 'observe_sidecar', lambda *args: projected.append(args))
    with pytest.raises(OSError, match='planted output failure'):
        process.run_bounded([sys.executable, '-c', "import os,time; os.write(1,b'fail'); time.sleep(30)"], timeout=3,
                            stdout_journal=tmp_path/'stdout.log', stderr_journal=tmp_path/'stderr.log', on_chunk=reject,
                            observed_files={'native':source}, on_sidecar=lambda *args: accepted.append(args))
    assert source.exists() and accepted == projected == []
    assert all(child.poll() is not None for child in owned_processes)


@pytest.mark.oracle
def test_tiny_frames_bound_index_rows_per_writer_reservation(lattice_env, tmp_path, monkeypatch):
    _, attempt, _, _ = prepared(lattice_env, tmp_path)
    store = lattice_env['store']; observations = ObservationStore(store)
    original_transaction = store.transaction; original_event = store._event
    reservations = []; current = []
    @contextmanager
    def transaction():
        count = [0]; current.append(count)
        try:
            with original_transaction() as conn:
                yield conn
        finally:
            current.pop(); reservations.append(count[0])
    def event(conn, **kwargs):
        if kwargs['event_type'] == 'attempt.observation':
            current[-1][0] += 1
        return original_event(conn, **kwargs)
    monkeypatch.setattr(store, 'transaction', transaction)
    monkeypatch.setattr(store, '_event', event)
    raw = b'{}\n'*300
    observations.append(attempt, 'stdout', raw)
    assert [count for count in reservations if count] == [128, 128, 44]
    records = event_payloads(store, attempt, 'attempt.observation')
    assert len(records) == 300 and records[-1]['end_offset'] == len(raw)
    assert b''.join(store.blobs.get(r['sha256']) for r in records) == raw


@pytest.mark.oracle
def test_derived_index_failure_keeps_raw_admission_but_stops_reactions(lattice_env, tmp_path, monkeypatch, owned_processes):
    _, attempt, root, _ = prepared(lattice_env, tmp_path)
    store = lattice_env['store']; observations = ObservationStore(store)
    raw = b'{"type":"thread.started","thread_id":"one"}\n{"type":"thread.started","thread_id":"two"}\n'
    projected = []
    def put(contents,**kwargs):
        raise OSError('planted derived CAS failure')
    monkeypatch.setattr(store.blobs, 'put_many', put)
    monkeypatch.setattr(process, 'observe_chunk', lambda *args: projected.append(args))
    code = f'import os,time; os.write(1,{raw!r}); time.sleep(30)'
    with pytest.raises(OSError, match='planted derived CAS'):
        process.run_bounded([sys.executable, '-c', code], timeout=3, stdout_journal=root/'stdout.log', stderr_journal=root/'stderr.log',
                            on_chunk=lambda channel, chunk: observations.append(attempt, channel, chunk))
    assert observations.bytes(attempt, 'stdout') == raw
    assert len(event_payloads(store, attempt, 'attempt.chunk')) == 1
    assert event_payloads(store, attempt, 'attempt.observation') == []
    assert projected == [] and all(child.poll() is not None for child in owned_processes)


@pytest.mark.regression
@pytest.mark.parametrize('channel', ['stdout', 'stdin'])
def test_review_terminalization_waits_for_inflight_admission(tmp_path, channel):
    """An expired join cannot let an admission commit after terminalization."""
    entered = threading.Event(); release = threading.Event(); done = threading.Event()
    accepted = []; outcomes = []
    def admit(*args):
        entered.set()
        assert release.wait(12), 'fixture admission was not released'
        accepted.append(args[-1])
    def run():
        try:
            process.run_bounded([sys.executable, '-c', "import os,time; os.write(1,b'output'); time.sleep(30)"],
                                timeout=.15, stdout_journal=tmp_path/'stdout.log', stderr_journal=tmp_path/'stderr.log',
                                **({'on_chunk':admit} if channel == 'stdout' else {'input_text':'input','on_input_admitted':admit}))
        except BaseException as error:
            outcomes.append(error)
        finally:
            done.set()
    worker = threading.Thread(target=run)
    worker.start()
    try:
        assert entered.wait(3)
        assert not done.wait(4.5), 'run returned while admission could still commit'
    finally:
        release.set()
        worker.join(5)
    assert done.is_set() and len(accepted) == 1
    assert len(outcomes) == 1 and isinstance(outcomes[0], subprocess.TimeoutExpired)
    assert not [t for t in threading.enumerate() if t.name in {'process-stdout-journal','process-stderr-journal','process-stdin-writer'}]


@pytest.mark.regression
def test_review_empty_sidecar_can_be_atomically_published(tmp_path, monkeypatch):
    source = tmp_path/'result'; source.write_bytes(b'')
    opened = threading.Event(); original = Path.open
    def open_(path, *args, **kwargs):
        handle = original(path, *args, **kwargs)
        if path == source and args == ('rb',):
            opened.set()
        return handle
    monkeypatch.setattr(Path, 'open', open_)
    def publish(channel, chunk):
        assert opened.wait(2)
        replacement = tmp_path/'new-result'; replacement.write_bytes(b'\x00\xffresult')
        replacement.replace(source)
    accepted = []
    result = process.run_bounded([sys.executable,'-c',"import time; time.sleep(.1); print('publish',flush=True); time.sleep(.2)"],
                                 timeout=3, stdout_journal=tmp_path/'stdout.log', stderr_journal=tmp_path/'stderr.log',
                                 observed_files={'native':source}, on_chunk=publish,
                                 on_sidecar=lambda name,offset,raw,identity: accepted.append(raw))
    assert result.returncode == 0 and b''.join(accepted) == b'\x00\xffresult'


@pytest.mark.regression
def test_review_incomplete_line_is_not_rescanned_per_chunk(lattice_env, tmp_path, monkeypatch):
    _, attempt, _, _ = prepared(lattice_env, tmp_path)
    observations = ObservationStore(lattice_env['store']); scans = []
    original = observations.reindex
    def index(*args):
        scans.append(args)
        return original(*args)
    monkeypatch.setattr(observations, 'reindex', index)
    raw = b'{"type":"thread.started","thread_id":"' + b'x'*65536
    for part in (raw[:100], raw[100:10000], raw[10000:]):
        observations.append(attempt, 'stdout', part)
    assert scans == [], 'no complete line exists to index'
    observations.append(attempt, 'stdout', b'"}\n')
    assert len(scans) == 1
    assert event_payloads(lattice_env['store'], attempt, 'attempt.observation')[0]['end_offset'] == len(raw)+3


@pytest.mark.regression
@pytest.mark.parametrize('unknown', [False, True])
def test_review_recognized_lifecycle_does_not_invent_effects(lattice_env, tmp_path, unknown):
    identity, attempt, _, _ = prepared(lattice_env, tmp_path, mutating=True)
    messages = [{'type':'turn.started'}, {'type':'turn.completed','usage':{}},
                {'type':'item.completed','item':{'id':'reason','type':'reasoning','text':'thinking'}},
                {'type':'item.updated','item':{'id':'plan','type':'todo_list','items':[]}},
                {'type':'system','subtype':'session_state_changed','session_state':'idle'}]
    if unknown:
        messages.append({'type':'unknown-future-effect'})
    raw = b''.join(json.dumps(m).encode()+b'\n' for m in messages)
    ObservationStore(lattice_env['store']).append(attempt, 'stdout', raw)
    lattice_env['store'].finish_attempt(attempt,state=AttemptState.interrupted,failure_kind='operator_interruption')
    effects = ConversationService(lattice_env['store']).preview(identity)['history']['uncertain_effects']
    assert len(effects) == int(unknown)


@pytest.mark.regression
@pytest.mark.parametrize('variant', ['diagnostic', 'unknown', 'missing', 'nonstring', 'blank', 'extra-item', 'extra-envelope', 'failed-action'])
def test_codex_error_diagnostic_preserves_real_action_uncertainty(lattice_env, tmp_path, variant):
    from lattice.observations import normalize

    identity, attempt, _, _ = prepared(lattice_env, tmp_path, mutating=True)
    message = {'type': 'item.completed', 'item': {
        'id': 'item_46', 'type': 'error',
        'message': 'Falling back from WebSockets to HTTPS transport. stream disconnected before completion: failed to lookup address information: nodename nor servname provided, or not known',
    }}
    if variant == 'unknown':
        message['item']['type'] = 'unknown-future-effect'
    elif variant == 'missing':
        del message['item']['message']
    elif variant == 'nonstring':
        message['item']['message'] = {'command': 'write'}
    elif variant == 'blank':
        message['item']['message'] = ' '
    elif variant == 'extra-item':
        message['item']['command'] = 'write'
    elif variant == 'extra-envelope':
        message['action'] = {'command': 'write'}
    messages = []
    if variant == 'failed-action':
        messages.extend([
            {'type': 'item.started', 'item': {'id': 'item_46', 'type': 'command_execution', 'command': 'write', 'status': 'in_progress'}},
            {'type': 'item.completed', 'item': {'id': 'item_46', 'type': 'command_execution', 'command': 'write', 'status': 'failed', 'exit_code': 1}},
        ])
    messages.append(message)
    raw = b''.join(json.dumps(item).encode() + b'\n' for item in messages)
    observations = ObservationStore(lattice_env['store'])
    observations.append(attempt, 'stdout', raw)
    lattice_env['store'].finish_attempt(attempt, state=AttemptState.interrupted, failure_kind='operator_interruption')
    preview = ConversationService(lattice_env['store']).preview(identity)
    effects = preview['history']['uncertain_effects']
    assert observations.bytes(attempt, 'stdout') == raw
    assert len(effects) == int(variant != 'diagnostic')
    assert any(item['code'] == 'uncertain_mutating_effect' for item in preview['blockers']) == (variant != 'diagnostic')
    if variant in ('diagnostic', 'failed-action'):
        assert normalize(message) == [{'kind': 'failure', 'detail': message}]
    else:
        assert normalize(message) == []
    if variant == 'failed-action':
        assert effects[0]['request']['name'] == 'command_execution'


@pytest.mark.regression
@pytest.mark.parametrize('legacy', [False, True])
@pytest.mark.parametrize('diagnostics', [1, 2])
def test_codex_diagnostic_recognition_preserves_existing_effect_ids(lattice_env, tmp_path, legacy, diagnostics):
    from lattice.canonical import sha256_bytes

    identity, attempt, _, _ = prepared(lattice_env, tmp_path, mutating=True, legacy=legacy)
    messages = [{'type': 'item.completed', 'item': {'id': f'warning_{n}', 'type': 'error',
        'message': 'Native transport diagnostic, not an action.'}} for n in range(diagnostics)]
    messages.append({'type': 'item.started', 'item': {'id': 'pending_work',
        'type': 'command_execution', 'command': 'write', 'status': 'in_progress'}})
    unknown = json.dumps({'type': 'unknown-native-effect', 'command': 'another write'}).encode()
    raw = b''.join(json.dumps(message).encode() + b'\n' for message in messages) + unknown + b'\n'
    observations = ObservationStore(lattice_env['store'])
    observations.append(attempt, 'stdout', raw)
    lattice_env['store'].finish_attempt(attempt, state=AttemptState.interrupted, failure_kind='operator_interruption')
    preview = ConversationService(lattice_env['store']).preview(identity)
    effects = preview['history']['uncertain_effects']
    # Each diagnostic occupied one unknown-record ordinal in earlier runtimes.
    # Removing its false effect must preserve the identities of real later work.
    expected_unknown = f'unparsed:{diagnostics + 1}' if legacy else f'unparsed:stdout:{sha256_bytes(unknown)}'
    assert {effect['tool_id'] for effect in effects} == {f'pending_work:{diagnostics}', expected_unknown}
    assert observations.bytes(attempt, 'stdout') == raw


@pytest.mark.regression
def test_review_history_queries_run_outside_writer_exclusion(lattice_env, tmp_path, monkeypatch):
    _, attempt, _, _ = prepared(lattice_env, tmp_path, sidecar=True)
    store = lattice_env['store']; observations = ObservationStore(store)
    original = store.transaction; statements = []
    @contextmanager
    def transaction():
        with original() as conn:
            conn.set_trace_callback(statements.append)
            yield conn
    monkeypatch.setattr(store, 'transaction', transaction)
    observations.append(attempt, 'stdout', b'{"type":"turn.started"}\n'*130)
    observations.append(attempt, 'sidecar:native', b'a', source={'device':1,'inode':1})
    observations.append(attempt, 'sidecar:native', b'b', source={'device':1,'inode':1})
    observations.admit_input(attempt, 0, b'input')
    observations.admit_input(attempt, 0, b'input')
    history = [sql for sql in statements if sql.startswith('SELECT') and 'FROM events' in sql]
    assert history and all('json_extract' not in sql and 'SUM(' not in sql and 'MAX(' not in sql for sql in history), history


@pytest.mark.asyncio
@pytest.mark.regression
async def test_review_sdk_close_cancellation_waits_for_process_worker(tmp_path):
    native = GuardedSDKTransport(['synthetic'], cwd=tmp_path, env={}, journal_root=tmp_path,
                                 timeout=5, cancel_event=threading.Event())
    release = asyncio.Event()
    native._task = asyncio.create_task(release.wait())
    closing = asyncio.create_task(native.close())
    try:
        await asyncio.sleep(.02)
        closing.cancel()
        await asyncio.sleep(.02)
        assert not closing.done(), 'cancelled close detached the admitting process worker'
    finally:
        release.set()
        await asyncio.gather(closing, return_exceptions=True)
    assert native._task.done() and closing.cancelled()


@pytest.mark.asyncio
@pytest.mark.regression
@pytest.mark.parametrize('ending', ['success', 'failure', 'slow_success'])
async def test_review_supervised_interactive_sdk_declares_and_admits_input(approval_env, tmp_path, monkeypatch, ending):
    from lattice.contracts import DraftCreate
    store = approval_env['store']
    draft = store.create_draft(DraftCreate(project_id=approval_env['project']['project_id'], actor_binding={'kind':'direct'},
                                          prompt='synthetic supervised request', route=approval_env['route']))
    invocation = approval_env['lattice'].seal(draft['draft_id'])
    original = adapters.build_command
    compiled_inputs = []
    original_reindex = ObservationStore.reindex_steps
    indexed = []
    def reindex(observations, attempt, channel, **options):
        assert threading.current_thread().name not in {'process-stdout-journal','process-stderr-journal','process-stdin-writer'}, 'line CAS ran on the critical drain path'
        indexed.append((attempt, channel))
        return (yield from original_reindex(observations, attempt, channel, **options))
    monkeypatch.setattr(ObservationStore, 'reindex_steps', reindex)
    peer = '''import json,sys
initialize=json.loads(sys.stdin.readline())
print(json.dumps({'type':'control_response','response':{'subtype':'success','request_id':initialize['request_id'],'response':{'current_permission_mode':'default'}}}),flush=True)
print(json.dumps({'type':'system','subtype':'init','session_id':'synthetic','model':'claude-opus-5'}),flush=True)
user=json.loads(sys.stdin.readline())
assert user['type']=='user' and 'synthetic supervised request' in user['message']['content']
print(json.dumps({'type':'result','subtype':'success','is_error':False,'duration_ms':1,'duration_api_ms':1,'num_turns':1,'session_id':'synthetic','structured_output':{'response':'synthetic supervised answer','artifacts':[]}}),flush=True)
for line in sys.stdin: pass
'''
    def command(adapter, **kwargs):
        _, input_text, observed = original(adapter, **kwargs)
        compiled_inputs.append(input_text)
        return [sys.executable, '-u', '-c', peer + ('\nraise SystemExit(7)\n' if ending=='failure' else '\nimport time; time.sleep(3)\n' if ending=='slow_success' else '')], input_text, observed
    original_policy = adapters.validate_execution_policy
    monkeypatch.setattr(adapters, 'validate_execution_policy', lambda adapter, **policy: {
        **original_policy(adapter, **{**policy, 'approval_policy':'never'}), 'approval_policy':policy['approval_policy']})
    monkeypatch.setattr(adapters, 'build_command', command)
    monkeypatch.setattr(adapters.shutil, 'which', lambda _: sys.executable)
    monkeypatch.setattr(adapters, '_cli_version', lambda _: 'synthetic-peer')
    supervisor = ExecutionSupervisor(store)
    receipt = await supervisor.execute(invocation['invocation_id'], ExecuteRequest(idempotency_key='supervised-sdk-evidence'))
    operator_cancel = supervisor._cancellations[receipt['attempt_id']]
    await asyncio.wait_for(asyncio.gather(*list(supervisor._tasks.values())), 12)
    attempt = receipt['attempt_id']
    assert compiled_inputs and compiled_inputs[0] is not None
    assert 'stdin' in ObservationStore(store).membership(attempt)['channels']
    frames = [json.loads(line) for line in ObservationStore(store).input_bytes(attempt).splitlines()]
    assert [frame['type'] for frame in frames] == ['control_request', 'user']
    assert all(p['delivery']=='unresolved' for p in event_payloads(store, attempt, 'attempt.input-admitted'))
    await asyncio.wait_for(supervisor.wait_observation_idle(),5)
    assert indexed and set(indexed)=={(attempt, 'stdout')}
    assert event_payloads(store, attempt, 'attempt.observation')
    assert store.get_attempt(attempt)['state'] == ('failed' if ending=='failure' else 'succeeded')
    assert ObservationStore(store).index_status(attempt)['state']=='complete'
    if ending!='failure':
        assert not operator_cancel.is_set(), 'SDK cleanup invented operator cancellation'
    await supervisor.stop()


@pytest.mark.regression
@pytest.mark.parametrize('boundary', ['chunk', 'index'])
def test_review_concurrent_frontier_invalidates_snapshot(lattice_env, tmp_path, monkeypatch, boundary):
    _, attempt, _, _ = prepared(lattice_env, tmp_path)
    store = lattice_env['store']; observations = ObservationStore(store)
    first = b'{"type":"thread.started","thread_id":"first"}\n'
    second = b'{"type":"thread.started","thread_id":"second"}\n'
    if boundary == 'index':
        observations.append(attempt, 'stdout', first+second, index=False)
    original = store.transaction
    armed = True
    @contextmanager
    def transaction():
        nonlocal armed
        if armed:
            armed = False
            if boundary == 'chunk':
                ObservationStore(store).append(attempt, 'stdout', first, index=False)
            else:
                ObservationStore(store).reindex(attempt, 'stdout')
        with original() as conn:
            yield conn
    monkeypatch.setattr(store, 'transaction', transaction)
    if boundary == 'chunk':
        observations.append(attempt, 'stdout', second)
    else:
        observations.reindex(attempt, 'stdout')
    assert observations.bytes(attempt, 'stdout') == first+second
    records = event_payloads(store, attempt, 'attempt.observation')
    assert [r['records'][0]['session_id'] for r in records] == ['first','second']


@pytest.mark.asyncio
@pytest.mark.regression
async def test_review_supervisor_cancellation_joins_admitting_worker(lattice_env, tmp_path, monkeypatch):
    from lattice.contracts import DraftCreate
    store = lattice_env['store']
    draft = store.create_draft(DraftCreate(project_id=lattice_env['project']['project_id'], actor_binding={'kind':'direct'}, prompt='synthetic', route=lattice_env['route']))
    invocation = lattice_env['lattice'].seal(draft['draft_id'])
    entered = threading.Event(); release = threading.Event()
    def invoke(adapter, **kwargs):
        journal = create_run_journal('codex',subject='synthetic',model='fixture',effort='high',timeout=5,runs_dir=tmp_path/'runs')
        bind_request(journal,prompt=kwargs['prompt'],response_format='json-schema',resume_strategy='codex',metadata={'evidence_channels':channel_declarations(journal.root,'openai',{},has_input=False)})
        kwargs['on_journal'](journal.root)
        entered.set()
        assert release.wait(8)
        assert kwargs['cancel_event'].is_set()
        kwargs['on_chunk']('stdout',b'{"type":"thread.started","thread_id":"late-but-joined"}\n')
        raise adapters.SubscriptionInvocationFailed('operator_interruption','synthetic interruption',journal=journal.root)
    monkeypatch.setattr('lattice.supervisor.invoke_subscription',invoke)
    supervisor = ExecutionSupervisor(store)
    receipt = await supervisor.execute(invocation['invocation_id'],ExecuteRequest(idempotency_key='cancel-admission'))
    worker = supervisor._tasks[receipt['attempt_id']]
    try:
        assert await asyncio.to_thread(entered.wait,3)
        worker.cancel()
        await asyncio.sleep(.05)
        assert not worker.done() and store.get_attempt(receipt['attempt_id'])['state']=='running'
    finally:
        release.set()
        await asyncio.wait_for(asyncio.gather(worker,return_exceptions=True),5)
    attempt = receipt['attempt_id']
    assert store.get_attempt(attempt)['state']=='interrupted'
    # Worker completion guarantees durable raw admission; indexing is independent.
    assert ObservationStore(store).bytes(attempt, 'stdout') == b'{"type":"thread.started","thread_id":"late-but-joined"}\n'
    try:
        await asyncio.wait_for(supervisor.wait_observation_idle(), 5)
        assert event_payloads(store, attempt, 'attempt.observation')[0]['records'][0]['session_id']=='late-but-joined'
    finally:
        await supervisor.stop()


@pytest.mark.oracle
def test_review_populated_history_writer_cost(lattice_env, tmp_path, monkeypatch):
    """VM work is the stable oracle; foreground wait samples are descriptive."""
    store = lattice_env['store']; reports = {}
    original_transaction = store.transaction
    _, attempt, _, _ = prepared(lattice_env, tmp_path)
    for name, history_count in [('empty',0), ('populated',4000)]:
        raw = b'{"type":"thread.started","thread_id":"history"}\n'
        digest = store.blobs.put(raw)
        with original_transaction() as conn:
            # A cold stdout channel behind a large stderr history defeats the
            # proposed reverse LIMIT 1 optimization under the existing DDL.
            for i in range(history_count):
                for kind, payload in [('attempt.chunk', {'channel':'stderr','offset':i*len(raw),'byte_count':len(raw),'sha256':digest}),
                                      ('attempt.observation', {'channel':'stderr','offset':i*len(raw),'end_offset':(i+1)*len(raw),'records':[],'sha256':digest})]:
                    store._event(conn, project_id=lattice_env['project']['project_id'], event_type=kind,
                                 subject_type='attempt',subject_id=attempt,payload=payload)
        counts = []; waits = []; durations = []; foreground = []
        @contextmanager
        def measured():
            with original_transaction() as conn:
                ticks = [0]
                def progress():
                    ticks[0] += 10
                    return 0
                conn.set_progress_handler(progress, 10)
                ready = threading.Event()
                def compete():
                    with store._connect() as other:
                        other.execute('PRAGMA busy_timeout=10000')
                        started = time.perf_counter(); ready.set()
                        other.execute('BEGIN IMMEDIATE')
                        waits.append(time.perf_counter()-started)
                        other.rollback()
                worker = threading.Thread(target=compete); foreground.append(worker); worker.start()
                assert ready.wait(2)
                started = time.perf_counter()
                yield conn
                durations.append(time.perf_counter()-started)
                counts.append(ticks[0])
        with monkeypatch.context() as patch:
            patch.setattr(store, 'transaction', measured)
            ObservationStore(store).append(attempt, 'stdout', raw*130)
        for worker in foreground:
            worker.join(12)
            assert not worker.is_alive()
        reports[name] = {'other_channel_chunks':history_count,'other_channel_observations':history_count,
                         'writer_vm_steps':sum(counts),'writer_reservations':len(counts),
                         'writer_body_seconds':durations,'foreground_wait_seconds':waits}
    print('POPULATED_HISTORY_COST='+json.dumps(reports, sort_keys=True))
    assert reports['populated']['writer_vm_steps'] < reports['empty']['writer_vm_steps']*1.1


@pytest.mark.regression
@pytest.mark.parametrize('pipe', ['stdout', 'stdin'])
def test_rereview_escaped_pipe_shutdown(tmp_path, monkeypatch, pipe):
    # The fixture child has a finite lifetime even under the old broken runner.
    # Its setsid pipe ownership is proved before the direct peer exits.
    monkeypatch.setattr(process, 'PIPE_DRAIN_GRACE_SECONDS', .15, raising=False)
    ready = tmp_path/'escaped-ready'
    child = ("import os,time; os.setsid(); open("+repr(str(ready))+",'w').write(str(os.getpid())); "
             + ("\nend=time.monotonic()+5\nwhile time.monotonic()<end:\n try: os.write(1,b'x')\n except BrokenPipeError: break\n time.sleep(.005)\n" if pipe=='stdout' else "time.sleep(5)"))
    peer = "import subprocess,sys,time,os; subprocess.Popen([sys.executable,'-c',"+repr(child)+"]);\nwhile not os.path.exists("+repr(str(ready))+"): time.sleep(.005)\n"
    chunks = []
    started = time.monotonic()
    try:
        try:
            process.run_bounded([sys.executable,'-c',peer], timeout=10,
                input_text='x'*(1024*1024) if pipe=='stdin' else None,
                on_chunk=lambda c,b: chunks.append((c,b)))
        except OSError as error:
            assert 'pipe' in str(error)
        elapsed = time.monotonic()-started
        count = len(chunks)
        time.sleep(.05)
        assert len(chunks)==count, 'publication continued after terminal return'
        assert elapsed < 2, f'escaped {pipe} held shutdown for {elapsed:.3f}s'
    finally:
        if ready.exists():
            try:
                os.kill(int(ready.read_text()), 9)
            except ProcessLookupError:
                pass


@pytest.mark.regression
def test_rereview_cleanup_latency_is_not_execution_timeout(monkeypatch):
    original = process.terminate_process_group
    def slow_stop(proc):
        original(proc)
        time.sleep(.15)
    monkeypatch.setattr(process, 'terminate_process_group', slow_stop)
    result = process.run_bounded([sys.executable,'-c','pass'], timeout=.1)
    assert result.returncode==0


@pytest.mark.regression
def test_rereview_incremental_index_cancel_and_resume(lattice_env, tmp_path, monkeypatch):
    identity, attempt, _, _ = prepared(lattice_env, tmp_path, mutating=True)
    store = lattice_env['store']; obs = ObservationStore(store)
    raw = b'{"type":"turn.started"}\n'*300
    obs.append(attempt, 'stdout', raw, index=False)
    assert obs.index_status(attempt)['state']=='pending'
    cancel = threading.Event(); calls = []
    original = store.blobs.put_many
    def put(data,**kwargs):
        calls.extend(data)
        cancel.set()
        return None
    with monkeypatch.context() as patch:
        patch.setattr(store.blobs, 'put_many', put)
        obs.reindex(attempt, 'stdout', max_lines=128, max_bytes=262144, cancel_event=cancel)
    assert len(calls)==128
    assert not event_payloads(store,attempt,'attempt.observation')
    lattice_env['store'].finish_attempt(attempt,state=AttemptState.interrupted,failure_kind='operator_interruption')
    preview = ConversationService(store).preview(identity)
    assert preview['history']['unfinished_observations'][0]['index']['state']=='pending'
    assert not preview['history']['uncertain_effects'], 'known no-effect raw records acquired a derived-index blocker'
    # A new instance resumes from committed rows, without an in-memory cursor.
    resumed = ObservationStore(store)
    resumed.reindex(attempt, 'stdout', max_lines=128, max_bytes=262144)
    assert len(event_payloads(store,attempt,'attempt.observation'))==128
    assert resumed.index_status(attempt)['state']=='pending'
    resumed.reindex(attempt, 'stdout', max_lines=128, max_bytes=262144)
    resumed.reindex(attempt, 'stdout', max_lines=128, max_bytes=262144)
    assert resumed.index_status(attempt)['state']=='complete'
    assert not ConversationService(store).preview(identity)['history']['uncertain_effects']


@pytest.mark.asyncio
@pytest.mark.regression
@pytest.mark.parametrize('ending', ['success','failure','interruption','cancel-during-index'])
async def test_rereview_index_preserves_actual_outcome(lattice_env, tmp_path, monkeypatch, ending):
    from lattice.contracts import DraftCreate
    store = lattice_env['store']
    draft = store.create_draft(DraftCreate(project_id=lattice_env['project']['project_id'],actor_binding={'kind':'direct'},prompt='synthetic',route=lattice_env['route']))
    invocation = lattice_env['lattice'].seal(draft['draft_id'])
    indexing = threading.Event(); release = threading.Event()
    def index(*args, **kwargs):
        yield from ()
        indexing.set()
        if ending=='cancel-during-index':
            assert release.wait(5)
            return
        raise OSError('planted derived failure')
    monkeypatch.setattr(ObservationStore, 'reindex_steps', index)
    def invoke(adapter, **kwargs):
        journal = create_run_journal('codex',subject='synthetic',model='fixture',effort='high',timeout=5,runs_dir=store.config.runs)
        bind_request(journal,prompt=kwargs['prompt'],response_format='json-schema',resume_strategy='codex',metadata={'evidence_channels':channel_declarations(journal.root,'openai',{},has_input=False)})
        kwargs['on_journal'](journal.root)
        kwargs['on_chunk']('stdout', b'{"type":"turn.started"}\n')
        if ending!='cancel-during-index':
            assert indexing.wait(3)
        if ending in ('failure','interruption'):
            raise adapters.SubscriptionInvocationFailed('operator_interruption' if ending=='interruption' else 'malformed_output','original provider outcome',journal=journal.root)
        return {'response':'retained answer','artifacts':[]}, journal.root
    monkeypatch.setattr('lattice.supervisor.invoke_subscription', invoke)
    supervisor = ExecutionSupervisor(store)
    receipt = await supervisor.execute(invocation['invocation_id'],ExecuteRequest(idempotency_key='outcome-'+ending))
    worker = supervisor._tasks[receipt['attempt_id']]
    try:
        assert await asyncio.to_thread(indexing.wait,3)
        if ending=='cancel-during-index':
            worker.cancel()
            await asyncio.sleep(.03)
            assert store.get_attempt(receipt['attempt_id'])['state'] in ('running','succeeded')
    finally:
        release.set()
        await asyncio.wait_for(asyncio.gather(worker,return_exceptions=True),5)
    attempt = store.get_attempt(receipt['attempt_id'])
    expected = 'interrupted' if ending=='interruption' else 'failed' if ending=='failure' else 'succeeded'
    assert attempt['state']==expected, attempt
    if ending in ('success','cancel-during-index'):
        result = store.get_invocation(invocation['invocation_id'])
        assert store.get_block(result['output_block_id'])['content']=='retained answer'
    else:
        assert attempt['failure_kind']==('operator_interruption' if ending=='interruption' else 'malformed_output')
        assert 'original provider outcome' in attempt['error_text']
    assert attempt['runtime_receipt']['observation_index']['state'] in ('pending','failed')
    assert not attempt['runtime_receipt']['conversation_native_boundary']['eligible_evidence']
    assert ObservationStore(store).bytes(receipt['attempt_id'],'stdout')==b'{"type":"turn.started"}\n'
    await supervisor.stop()


@pytest.mark.asyncio
@pytest.mark.regression
async def test_rereview_sdk_cancelled_wrapper_still_joins_worker(tmp_path, monkeypatch):
    started = threading.Event(); release = threading.Event(); finished = threading.Event()
    def run(*args, **kwargs):
        started.set()
        assert release.wait(5)
        finished.set()
        return subprocess.CompletedProcess(['synthetic'],0,'','')
    monkeypatch.setattr('lattice.execution.sdk_transport.run_bounded', run)
    native = GuardedSDKTransport(['synthetic'],cwd=tmp_path,env={},journal_root=tmp_path,timeout=5,cancel_event=threading.Event())
    await native.connect()
    assert await asyncio.to_thread(started.wait,2)
    native._task.cancel()
    await asyncio.gather(native._task,return_exceptions=True)
    closing = asyncio.create_task(native.close())
    try:
        await asyncio.sleep(.03)
        assert not closing.done(), 'cancelled wrapper hid an active process worker'
    finally:
        release.set()
        await asyncio.gather(closing,return_exceptions=True)
    assert finished.is_set() and native._worker_finished.is_set()


@pytest.mark.asyncio
@pytest.mark.regression
async def test_rereview_startup_ready_while_index_pending(lattice_env, tmp_path, monkeypatch):
    _, attempt, root, _ = prepared(lattice_env, tmp_path, runs_dir=lattice_env['store'].config.runs)
    store = lattice_env['store']; ObservationStore(store).append(attempt,'stdout',b'{"type":"turn.started"}\n'*260,index=False)
    # Restart sees the prior worker as orphaned. No private runtime is consulted.
    entered = threading.Event(); release = threading.Event()
    original = ObservationStore.reindex_steps
    def index(obs, *args, **kwargs):
        entered.set()
        assert release.wait(5)
        return (yield from original(obs,*args,**kwargs))
    monkeypatch.setattr(ObservationStore,'reindex_steps',index)
    supervisor = ExecutionSupervisor(store)
    ready = asyncio.create_task(supervisor.start())
    try:
        assert await asyncio.to_thread(entered.wait,3)
        await asyncio.wait_for(asyncio.shield(ready),.5)
        assert ObservationStore(store).index_status(attempt)['state']=='pending'
        stopping = asyncio.create_task(supervisor.stop())
        await asyncio.sleep(.03)
        assert not stopping.done(), 'shutdown abandoned an active derived operation'
    finally:
        release.set()
        await asyncio.wait_for(ready,5)
        if 'stopping' in locals():
            await asyncio.wait_for(stopping,5)
    # Another start picks up retained raw bytes and completes bounded quanta.
    restarted = ExecutionSupervisor(store)
    await restarted.start()
    await asyncio.wait_for(asyncio.shield(restarted._recovery_work),5)
    assert ObservationStore(store).index_status(attempt)['state']=='complete'
    await restarted.stop()


@pytest.mark.oracle
def test_rereview_input_and_first_index_writer_cost(lattice_env, tmp_path, monkeypatch):
    from lattice.contracts import DraftCreate
    store = lattice_env['store']; original = store.transaction; reports = {}
    for name, count in [('small',1),('output4000',4000)]:
        draft = store.create_draft(DraftCreate(project_id=lattice_env['project']['project_id'],actor_binding={'kind':'direct'},prompt=name,route=lattice_env['route']))
        invocation = lattice_env['lattice'].seal(draft['draft_id'])
        attempt = store.create_attempt(invocation['invocation_id'],'cost-'+name,'fixture',int(time.time())+100)['attempt_id']
        journal = create_run_journal('codex',subject=name,model='fixture',effort='high',timeout=5,runs_dir=tmp_path/'runs')
        bind_request(journal,prompt=name,response_format='json-schema',resume_strategy='codex',metadata={'evidence_channels':channel_declarations(journal.root,'openai',{},has_input=True)})
        store.record_event(project_id=lattice_env['project']['project_id'],event_type='attempt.journal',subject_type='attempt',subject_id=attempt,
                           payload={'invocation_id':invocation['invocation_id'],**initial_membership(journal.root,store.blobs)})
        raw = b'{"type":"turn.started"}\n'; digest = store.blobs.put(raw)
        with original() as conn:
            for number in range(count):
                store._event(conn,project_id=lattice_env['project']['project_id'],event_type='attempt.chunk',subject_type='attempt',subject_id=attempt,
                             payload={'channel':'stdout','offset':number*len(raw),'byte_count':len(raw),'sha256':digest})
        counts = []
        @contextmanager
        def measured():
            with original() as conn:
                ticks = [0]
                def progress():
                    ticks[0] += 1
                    return 0
                conn.set_progress_handler(progress,1)
                yield conn
                counts.append(ticks[0])
        obs = ObservationStore(store)
        with monkeypatch.context() as patch:
            patch.setattr(store,'transaction',measured)
            obs.admit_input(attempt,0,b'after-output')
            input_steps = sum(counts); counts.clear()
            obs.reindex(attempt,'stdout',max_lines=1,max_bytes=262144)
        reports[name] = {'input_writer_vm_steps':input_steps,'first_index_writer_vm_steps':sum(counts)}
    with store._connect() as conn:
        ddl = conn.execute("SELECT sql FROM sqlite_master WHERE name='events_subject_seq'").fetchone()[0]
        plan = [tuple(row) for row in conn.execute("EXPLAIN QUERY PLAN SELECT seq FROM events WHERE subject_type='attempt' AND subject_id=? AND event_type=? ORDER BY seq DESC LIMIT 1",(attempt,'attempt.input-admitted'))]
    print('REREVIEW_WRITER_COST='+json.dumps({'samples':reports,'ddl':ddl,'plan':plan}))
    for metric in reports['small']:
        assert reports['output4000'][metric] < reports['small'][metric]*1.1, reports


@pytest.mark.regression
def test_rereview_stop_retains_pre_cancel_buffered_output(tmp_path):
    entered = threading.Event(); release = threading.Event(); cancel = threading.Event()
    admitted = []; errors = []
    def admit(channel, raw):
        entered.set()
        assert release.wait(5)
        admitted.append(raw)
    def run():
        try:
            process.run_bounded([sys.executable,'-u','-c',"import os,time; os.write(1,b'first'); time.sleep(.08); os.write(1,b'second'); time.sleep(30)"],
                                timeout=5,cancel_event=cancel,on_chunk=admit)
        except process.ProcessCancelled:
            pass
        except BaseException as error:
            errors.append(error)
    worker = threading.Thread(target=run)
    worker.start()
    try:
        assert entered.wait(2)
        time.sleep(.12)  # 'second' is ready while the first admission is held.
        cancel.set()
        time.sleep(.04)
        assert worker.is_alive(), 'in-flight durable admission was abandoned'
    finally:
        release.set()
        worker.join(5)
    assert not worker.is_alive() and not errors
    assert b''.join(admitted) == b'firstsecond', 'stop lost already-produced output'
    count = len(admitted); time.sleep(.03)
    assert len(admitted)==count


@pytest.mark.asyncio
@pytest.mark.regression
async def test_rereview_slow_index_does_not_block_real_pipe_drain(lattice_env, tmp_path, monkeypatch):
    from lattice.contracts import DraftCreate
    store = lattice_env['store']; indexing = threading.Event(); release = threading.Event(); drained = threading.Event()
    raw = b'{"type":"turn.started"}\n'*10000
    def index(*args,**kwargs):
        yield from ()
        indexing.set()
        assert release.wait(6)
    monkeypatch.setattr(ObservationStore,'reindex_steps',index)
    draft = store.create_draft(DraftCreate(project_id=lattice_env['project']['project_id'],actor_binding={'kind':'direct'},prompt='noisy fixture',route=lattice_env['route']))
    invocation = lattice_env['lattice'].seal(draft['draft_id'])
    def invoke(adapter,**kwargs):
        journal = create_run_journal('codex',subject='synthetic',model='fixture',effort='high',timeout=5,runs_dir=store.config.runs)
        bind_request(journal,prompt=kwargs['prompt'],response_format='json-schema',resume_strategy='codex',metadata={'evidence_channels':channel_declarations(journal.root,'openai',{},has_input=False)})
        kwargs['on_journal'](journal.root)
        received = 0
        def admit(channel, chunk):
            nonlocal received
            kwargs['on_chunk'](channel,chunk)
            if channel=='stdout':
                received += len(chunk)
                if received==len(raw):
                    drained.set()
        result = process.run_bounded([sys.executable,'-c',"import os; data=b'{\"type\":\"turn.started\"}\\n'*10000\nwhile data:\n n=os.write(1,data); data=data[n:]"],timeout=5,
                                     cancel_event=kwargs['cancel_event'],on_chunk=admit,stdout_journal=journal.stdout,stderr_journal=journal.stderr)
        assert result.returncode==0
        return {'response':'noisy complete','artifacts':[]},journal.root
    monkeypatch.setattr('lattice.supervisor.invoke_subscription',invoke)
    supervisor = ExecutionSupervisor(store)
    receipt = await supervisor.execute(invocation['invocation_id'],ExecuteRequest(idempotency_key='real-pipe-off-drain'))
    worker = supervisor._tasks[receipt['attempt_id']]
    try:
        assert await asyncio.to_thread(indexing.wait,3)
        assert await asyncio.to_thread(drained.wait,3), 'derived work stranded the pipe reader'
        assert ObservationStore(store).bytes(receipt['attempt_id'],'stdout')==raw
    finally:
        release.set()
        await asyncio.wait_for(worker,6)
        await supervisor.stop()
    assert ObservationStore(store).bytes(receipt['attempt_id'],'stdout')==raw
    assert store.get_attempt(receipt['attempt_id'])['state']=='succeeded'


@pytest.mark.regression
def test_rereview_slow_sidecar_admission_is_not_execution_timeout(tmp_path):
    source = tmp_path/'result'; source.write_bytes(b'exact result')
    admitted = []
    def observe(name, offset, raw, identity):
        time.sleep(.2)  # Provider exits while this durable admission is active.
        admitted.append(raw)
    result = process.run_bounded([sys.executable,'-c','import time; time.sleep(.04)'],timeout=.15,
                                 stdout_journal=tmp_path/'stdout.log',stderr_journal=tmp_path/'stderr.log',
                                 observed_files={'result':source},on_sidecar=observe)
    assert result.returncode==0 and admitted==[b'exact result']


@pytest.mark.regression
@pytest.mark.parametrize('frontier', ['pending', 'failed', 'complete', 'compaction'])
def test_rereview_direct_native_boundary_requires_complete_index(approval_env, tmp_path, monkeypatch, frontier):
    from lattice.native_recovery import capture_boundary
    store = approval_env['store']
    _, attempt, _, _ = prepared(approval_env, tmp_path)
    invocation = store.get_invocation(store.get_attempt(attempt)['invocation_id'])
    session = '01234567-89ab-cdef-0123-456789abcdef'
    home = tmp_path/'synthetic-home'
    native = home/'.claude/projects/fixture'/f'{session}.jsonl'
    native.parent.mkdir(parents=True)
    native.write_text(json.dumps({'type':'assistant', 'sessionId':session, 'isSidechain':False,
                                 'uuid':'synthetic-head', 'cwd':invocation['route']['workspace']})+'\n')
    monkeypatch.setattr(Path, 'home', classmethod(lambda cls: home))
    receipt = {'native_session':{'id':session}, 'binary':sys.executable}
    obs = ObservationStore(store)
    prefix = json.dumps({'type':'system', 'subtype':'init', 'session_id':session,
                         'model':invocation['route']['model']}).encode()+b'\n'
    tail = b'{"type":"system","subtype":"compact_boundary"}\n' if frontier!='complete' else b'{"type":"turn.completed"}\n'
    obs.append(attempt, 'stdout', prefix+tail, index=False)
    obs.reindex(attempt, 'stdout', max_lines=1)
    if frontier=='failed':
        obs.index_failed(attempt, 'stdout', OSError('planted index failure'))
    elif frontier in ('complete', 'compaction'):
        obs.reindex(attempt, 'stdout')
    result = capture_boundary(store, invocation, receipt)
    assert result['eligible_evidence'] == (frontier=='complete'), result
    if frontier in ('pending', 'failed'):
        assert 'complete observation index' in result['reason']
    elif frontier=='compaction':
        assert 'compacted' in result['reason']
    assert obs.bytes(attempt, 'stdout')==prefix+tail


@pytest.mark.asyncio
@pytest.mark.regression
@pytest.mark.parametrize('ending', ['success', 'failure', 'interruption', 'cancel-during-index'])
async def test_rereview_comparable_index_outcome(lattice_env, monkeypatch, ending):
    """The same provider outcome reaches either incremental or final indexing."""
    from lattice.contracts import DraftCreate
    store = lattice_env['store']
    draft = store.create_draft(DraftCreate(project_id=lattice_env['project']['project_id'], actor_binding={'kind':'direct'},
                                          prompt='comparable synthetic outcome', route=lattice_env['route']))
    invocation = lattice_env['lattice'].seal(draft['draft_id'])
    produced = threading.Event(); provider_release = threading.Event()
    indexing = threading.Event(); index_release = threading.Event(); index_failed = threading.Event()
    reached = []
    def index(*args, **kwargs):
        yield from ()
        indexing.set()
        assert provider_release.wait(5)
        if ending=='cancel-during-index':
            assert index_release.wait(5)
            return
        index_failed.set()
        raise OSError('comparable planted derived failure')
    monkeypatch.setattr(ObservationStore, 'reindex_steps', index)
    raw = b'{"type":"turn.started"}\n'
    def invoke(adapter, **kwargs):
        journal = create_run_journal('codex', subject='synthetic', model='fixture', effort='high', timeout=5, runs_dir=store.config.runs)
        bind_request(journal, prompt=kwargs['prompt'], response_format='json-schema', resume_strategy='codex',
                     metadata={'evidence_channels':channel_declarations(journal.root,'openai',{},has_input=False)})
        kwargs['on_journal'](journal.root)
        kwargs['on_chunk']('stdout', raw)
        produced.set()
        assert provider_release.wait(5)  # Operator gate, independent of index scheduling.
        reached.append(ending)
        if ending in ('failure', 'interruption'):
            raise adapters.SubscriptionInvocationFailed('operator_interruption' if ending=='interruption' else 'malformed_output',
                                                          'comparable original provider outcome', journal=journal.root)
        return {'response':'comparable retained answer', 'artifacts':[]}, journal.root
    monkeypatch.setattr('lattice.supervisor.invoke_subscription', invoke)
    supervisor = ExecutionSupervisor(store)
    receipt = await supervisor.execute(invocation['invocation_id'], ExecuteRequest(idempotency_key='comparable-'+ending))
    worker = supervisor._tasks[receipt['attempt_id']]
    try:
        assert await asyncio.to_thread(produced.wait, 3), 'synthetic provider fixture was not reached'
        # Give incremental work an opportunity, but release the provider even
        # when the implementation indexes only after returning its outcome.
        await asyncio.to_thread(indexing.wait, .25)
        provider_release.set()
        assert await asyncio.to_thread(indexing.wait, 3), 'derived fault was not reached'
        if ending=='cancel-during-index':
            worker.cancel()
            await asyncio.sleep(.03)
            assert store.get_attempt(receipt['attempt_id'])['state'] in ('running','succeeded')
        else:
            assert await asyncio.to_thread(index_failed.wait, 3)
    finally:
        provider_release.set(); index_release.set()
        await asyncio.wait_for(asyncio.gather(worker, return_exceptions=True), 6)
    assert reached==[ending], 'outcome oracle did not use the synthetic provider'
    attempt = store.get_attempt(receipt['attempt_id'])
    expected = 'interrupted' if ending=='interruption' else 'failed' if ending=='failure' else 'succeeded'
    assert attempt['state']==expected, attempt
    if ending in ('success', 'cancel-during-index'):
        assert store.get_invocation(invocation['invocation_id'])['output_block']['content']=='comparable retained answer'
    else:
        assert attempt['failure_kind']==('operator_interruption' if ending=='interruption' else 'malformed_output')
        assert 'comparable original provider outcome' in attempt['error_text']
    assert ObservationStore(store).bytes(receipt['attempt_id'],'stdout')==raw
    assert attempt['runtime_receipt']['observation_index']['state'] in ('pending','failed')
    await supervisor.stop()


@pytest.mark.regression
@pytest.mark.parametrize('ending', ['cancel', 'timeout'])
def test_final_stop_retains_buffered_effects_binary_and_sidecar(lattice_env, tmp_path, monkeypatch, ending):
    identity, attempt, root, _ = prepared(lattice_env, tmp_path, sidecar=True, mutating=True)
    obs = ObservationStore(lattice_env['store'])
    entered = threading.Event(); release = threading.Event(); cancel = threading.Event()
    go = tmp_path/'go'; ready = tmp_path/'written'; source = tmp_path/'native'
    source.write_bytes(b'')
    monkeypatch.setattr(process, 'SIDECAR_SCAN_SECONDS', 3600)
    scanned = threading.Event()
    original_open = Path.open
    def opened(path, *args, **kwargs):
        handle = original_open(path, *args, **kwargs)
        if path == source and path.stat().st_size == 0:
            scanned.set()
        return handle
    monkeypatch.setattr(Path, 'open', opened)
    first = b'{"type":"turn.started"}\n'
    tool = b'{"type":"item.started","item":{"id":"buffered-action","type":"command_execution","command":"mutation"}}\n'
    stdout = tool+b'\x00\xffstdout'
    stderr = b'\xff\x00stderr'
    sidecar = b'\x00\xfefinal-sidecar'
    code = f'''import os,time
from pathlib import Path
os.write(1,{first!r})
while not Path({str(go)!r}).exists(): time.sleep(.002)
os.write(1,{stdout!r}); os.write(2,{stderr!r})
Path({str(source)!r}).write_bytes({sidecar!r})
Path({str(ready)!r}).write_text('written')
time.sleep(30)
'''
    held = False
    def admit(channel, raw):
        nonlocal held
        if channel=='stdout' and not held:
            held = True; entered.set()
            assert release.wait(6)
        obs.append(attempt, channel, raw, index=False)
    errors = []
    def run():
        try:
            process.run_bounded([sys.executable,'-u','-c',code], timeout=.8 if ending=='timeout' else 5,
                cancel_event=cancel,on_chunk=admit,stdout_journal=root/'stdout.log',stderr_journal=root/'stderr.log',
                observed_files={'native':source},on_sidecar=lambda name,offset,raw,source: obs.append(attempt,'sidecar:'+name,raw,offset=offset,source=source,index=False))
        except BaseException as error:
            errors.append(error)
    worker = threading.Thread(target=run); worker.start()
    try:
        assert entered.wait(3)
        assert scanned.wait(2), 'empty sidecar was not observed initially'
        go.write_text('produce before stop')
        end = time.monotonic()+2
        while not ready.exists() and time.monotonic()<end: time.sleep(.005)
        assert ready.exists(), 'synthetic writer never produced the expected extents'
        if ending=='cancel': cancel.set()
        else: time.sleep(.9)
        assert worker.is_alive(), 'active admission must settle before return'
    finally:
        release.set(); worker.join(6)
    assert not worker.is_alive()
    assert len(errors)==1 and isinstance(errors[0],process.ProcessCancelled if ending=='cancel' else subprocess.TimeoutExpired), errors
    assert obs.bytes(attempt,'stdout')==first+stdout
    assert obs.bytes(attempt,'stderr')==stderr
    assert obs.bytes(attempt,'sidecar:native')==sidecar
    assert (root/'sidecar-native.observed.log').read_bytes()==sidecar
    assert (root/'stdout.log').read_bytes()==first+stdout
    lattice_env['store'].finish_attempt(attempt,state=AttemptState.interrupted,failure_kind='operator_interruption')
    effects = ConversationService(lattice_env['store']).preview(identity)['history']['uncertain_effects']
    assert any(effect['request'].get('name')=='command_execution' for effect in effects), effects
    before = len(event_payloads(lattice_env['store'],attempt,'attempt.chunk'))
    time.sleep(.03)
    assert len(event_payloads(lattice_env['store'],attempt,'attempt.chunk'))==before


@pytest.mark.regression
def test_final_closed_pipe_retention_outlives_admission_grace(lattice_env, tmp_path):
    _, attempt, root, _ = prepared(lattice_env, tmp_path)
    obs = ObservationStore(lattice_env['store'])
    entered = threading.Event(); release = threading.Event()
    ready = tmp_path/'exited'; go = tmp_path/'continue'
    first = b'first'; tail = b'\x00\xff'*2000
    code = f'''import os,time
from pathlib import Path
os.write(1,{first!r})
while not Path({str(go)!r}).exists(): time.sleep(.002)
os.write(1,{tail!r})
Path({str(ready)!r}).write_text('exiting')
'''
    def admit(channel, raw):
        if channel=='stdout' and not entered.is_set():
            entered.set(); assert release.wait(7)
        obs.append(attempt,channel,raw,index=False)
    results = []; errors = []
    def run():
        try:
            results.append(process.run_bounded([sys.executable,'-u','-c',code],timeout=5,on_chunk=admit,
                stdout_journal=root/'stdout.log',stderr_journal=root/'stderr.log'))
        except BaseException as error: errors.append(error)
    worker = threading.Thread(target=run); worker.start()
    try:
        assert entered.wait(3); go.write_text('write finite buffer')
        end=time.monotonic()+2
        while not ready.exists() and time.monotonic()<end: time.sleep(.005)
        assert ready.exists()
        time.sleep(process.PIPE_DRAIN_GRACE_SECONDS+.15)
        assert worker.is_alive(), 'closed output was retired before admission settled'
    finally:
        release.set(); worker.join(6)
    assert not worker.is_alive() and not errors, errors
    assert results[0].returncode==0
    assert obs.bytes(attempt,'stdout')==first+tail


@pytest.mark.oracle
@pytest.mark.parametrize('state', ['pending', 'failed'])
def test_final_raw_history_retains_all_effects_without_index(lattice_env, tmp_path, state):
    import hashlib
    identity, attempt, _, _ = prepared(lattice_env,tmp_path,sidecar=True,mutating=True)
    obs=ObservationStore(lattice_env['store'])
    unknown=[b'{"type":"proprietary-mutation"}',b'[]',b'\xff',b'{"type":"item.completed","item":{"id":"effect","type":"command_execution","status":"completed","exit_code":0}}']
    tool=b'{"type":"item.started","item":{"id":"effect","type":"command_execution","command":"mutate"}}\n'
    raw=tool+b'\n'.join(unknown)
    obs.append(attempt,'stdout',raw,index=False)
    opaque=b'\x00\xfeunknown-sidecar'
    obs.append(attempt,'sidecar:native',opaque,source={'device':1,'inode':2},index=False)
    if state=='failed': obs.index_failed(attempt,'stdout',OSError('planted derived failure'))
    lattice_env['store'].finish_attempt(attempt,state=AttemptState.interrupted,failure_kind='operator_interruption')
    history=ConversationService(lattice_env['store']).preview(identity)['history']
    assert next(r for r in history['unfinished_observations'] if r['channel']=='stdout')['index']['state']==state
    effects=[e['request'] for e in history['uncertain_effects']]
    assert not any(e['name']=='unindexed-provider-evidence' for e in effects)
    assert len(effects)==6, effects
    assert any(e.get('id')=='effect' for e in effects)
    assert {e['source_sha256'] for e in effects if e['name']=='unparsed-provider-record'}=={hashlib.sha256(r).hexdigest() for r in unknown+[opaque]}


@pytest.mark.regression
def test_final_large_record_and_chunk_cursor_progress(lattice_env,tmp_path,monkeypatch):
    _,attempt,_,_=prepared(lattice_env,tmp_path)
    obs=ObservationStore(lattice_env['store'])
    large=json.dumps({'type':'assistant','message':{'content':'x'*(300*1024)}}).encode()+b'\n'
    small=b'{"type":"turn.started"}\n'
    raw=large+small*10
    for offset in range(0,len(raw),65536): obs.append(attempt,'stdout',raw[offset:offset+65536],index=False)
    obs.reindex(attempt,'stdout',max_bytes=262144,max_lines=1)
    assert obs.index_status(attempt)['indexed_bytes']==len(large)
    first=event_payloads(lattice_env['store'],attempt,'attempt.observation')[0]
    assert first['source_seq']>0
    queries=[]; original=lattice_env['store']._connect
    @contextmanager
    def trace():
        with original() as conn:
            conn.set_trace_callback(queries.append); yield conn
    with monkeypatch.context() as patch:
        patch.setattr(lattice_env['store'],'_connect',trace)
        obs.reindex(attempt,'stdout',max_bytes=262144,max_lines=128)
    assert obs.index_status(attempt)['state']=='complete'
    assert len(event_payloads(lattice_env['store'],attempt,'attempt.observation'))==11
    assert any('seq>='+str(first['source_seq']) in q and "event_type='attempt.chunk'" in q for q in queries), queries
    assert obs.bytes(attempt,'stdout')==raw


@pytest.mark.asyncio
@pytest.mark.regression
async def test_final_startup_contract_cas_only_and_terminal_legacy_frontier(lattice_env,tmp_path,monkeypatch):
    store=lattice_env['store'];obs=ObservationStore(store)
    _,contract,_,_=prepared(lattice_env,tmp_path/'declared')
    large=json.dumps({'type':'assistant','message':{'content':'x'*(300*1024)}}).encode()+b'\n'
    raw=large+b'{"type":"turn.started"}\n'*10
    obs.append(contract,'stdout',raw,index=False)
    store.finish_attempt(contract,state=AttemptState.interrupted,failure_kind='operator_interruption')
    from lattice.contracts import DraftCreate
    draft=store.create_draft(DraftCreate(project_id=lattice_env['project']['project_id'],actor_binding={'kind':'direct'},prompt='legacy fixture',route=lattice_env['route']))
    inv=lattice_env['lattice'].seal(draft['draft_id'])
    legacy=store.create_attempt(inv['invocation_id'],'legacy-execute','previous-boot',int(time.time())+100)['attempt_id']
    journal=create_run_journal('codex',subject=inv['invocation_id'],model='fixture',effort='high',timeout=5,runs_dir=store.config.runs)
    bind_request(journal,prompt='legacy fixture',response_format='json-schema',resume_strategy='codex')
    root=journal.root
    legacy_payload={'path':str(root),'request_ref':'lattice:blob/'+store.blobs.put((root/'request.json').read_bytes())}
    store.record_event(project_id=lattice_env['project']['project_id'],event_type='attempt.journal',subject_type='attempt',subject_id=legacy,payload=legacy_payload)
    admitted=b'{"type":"turn.started"}\n'
    obs.append(legacy,'stdout',admitted,index=False)
    (root/'stdout.log').write_bytes(admitted+b'{"type":"unadmitted-action"}\n')
    store.finish_attempt(legacy,state=AttemptState.interrupted,failure_kind='operator_interruption')
    original=Path.read_bytes
    def read(path):
        assert path.name!='request.json', 'CAS recovery read a raw request control'
        assert path!=root/'stdout.log', 'terminal legacy raw suffix was inspected'
        return original(path)
    for boot in range(2):
        supervisor=ExecutionSupervisor(store)
        with monkeypatch.context() as patch:
            patch.setattr(Path,'read_bytes',read)
            await supervisor.start()
            await asyncio.wait_for(asyncio.shield(supervisor._recovery_work),5)
            await supervisor.stop()
        assert obs.index_status(contract)['state']=='complete'
        assert obs.index_status(legacy)['state']=='complete'
        assert obs.bytes(legacy,'stdout')==admitted
        assert len(event_payloads(store,legacy,'attempt.chunk'))==1
        assert not event_payloads(store,contract,'attempt.index-state')
        assert len(event_payloads(store,contract,'attempt.observation'))==11


@pytest.mark.asyncio
@pytest.mark.regression
async def test_final_restart_failure_receipt_is_idempotent(lattice_env,tmp_path,monkeypatch):
    store=lattice_env['store'];obs=ObservationStore(store)
    _,attempt,_,_=prepared(lattice_env,tmp_path)
    obs.append(attempt,'stdout',b'{"type":"turn.started"}\n',index=False)
    store.finish_attempt(attempt,state=AttemptState.interrupted,failure_kind='operator_interruption')
    def fail(*args,**kwargs):
        yield from ()
        raise OSError('stable indexing failure')
    monkeypatch.setattr(ObservationStore,'reindex_steps',fail)
    for _ in range(2):
        supervisor=ExecutionSupervisor(store);await supervisor.start()
        await asyncio.wait_for(asyncio.shield(supervisor._recovery_work),5)
        await supervisor.stop()
    assert len(event_payloads(store,attempt,'attempt.index-state'))==1
    assert obs.index_status(attempt)['state']=='failed'


@pytest.mark.contract
def test_final_nonindexed_channel_status_is_declaration_aware(lattice_env,tmp_path):
    _,attempt,_,_=prepared(lattice_env,tmp_path,sidecar=True)
    obs=ObservationStore(lattice_env['store'])
    obs.append(attempt,'stderr',b'\xffdiagnostic',index=False)
    obs.append(attempt,'sidecar:native',b'opaque',source={'device':1,'inode':2},index=False)
    for channel in ('stderr','sidecar:native','stdin'):
        assert obs.index_status(attempt,channel)['state']=='not-indexed'
    assert obs.index_status(attempt)['state']=='complete'


@pytest.mark.asyncio
@pytest.mark.regression
async def test_final_terminal_index_continues_without_restart(lattice_env,tmp_path,monkeypatch):
    from lattice.contracts import DraftCreate
    store=lattice_env['store'];obs=ObservationStore(store)
    draft=store.create_draft(DraftCreate(project_id=lattice_env['project']['project_id'],actor_binding={'kind':'direct'},prompt='terminal index',route=lattice_env['route']))
    invocation=lattice_env['lattice'].seal(draft['draft_id'])
    raw=json.dumps({'type':'assistant','message':{'content':'x'*(300*1024)}}).encode()+b'\n'+b'{"type":"turn.started"}\n'*260
    background_entered=threading.Event();background_release=threading.Event()
    original=ObservationStore.reindex_steps
    def index(observations,*args,**kwargs):
        background_entered.set();assert background_release.wait(5)
        return (yield from original(observations,*args,**kwargs))
    monkeypatch.setattr(ObservationStore,'reindex_steps',index)
    def invoke(adapter,**kwargs):
        journal=create_run_journal('codex',subject='synthetic',model='fixture',effort='high',timeout=5,runs_dir=store.config.runs)
        bind_request(journal,prompt=kwargs['prompt'],response_format='json-schema',resume_strategy='codex',metadata={'evidence_channels':channel_declarations(journal.root,'openai',{},has_input=False)})
        kwargs['on_journal'](journal.root);kwargs['on_chunk']('stdout',raw)
        assert background_entered.wait(3)
        return {'response':'finished independently of index','artifacts':[]},journal.root
    monkeypatch.setattr('lattice.supervisor.invoke_subscription',invoke)
    supervisor=ExecutionSupervisor(store)
    receipt=await supervisor.execute(invocation['invocation_id'],ExecuteRequest(idempotency_key='terminal-index'))
    attempt=receipt['attempt_id']; worker=supervisor._tasks[attempt]
    try:
        assert await asyncio.to_thread(background_entered.wait,3)
        await asyncio.wait_for(worker,5)
        assert await asyncio.to_thread(background_entered.wait,3)
        assert store.get_attempt(attempt)['state']=='succeeded'
        assert obs.index_status(attempt)['state']=='pending'
        background_release.set()
        await asyncio.wait_for(supervisor.wait_observation_idle(),8)
        assert obs.index_status(attempt)['state']=='complete'
        assert len(event_payloads(store,attempt,'attempt.observation'))==261
    finally:
        background_release.set();await supervisor.stop()


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_final_partial_message_production_and_index_rates(lattice_env,tmp_path,monkeypatch):
    from lattice.contracts import DraftCreate
    store=lattice_env['store'];obs=ObservationStore(store)
    fixture=Path(__file__).resolve().parent/'fixtures/provider-partial-messages.jsonl'
    raw=fixture.read_bytes();line_count=raw.count(b'\n')
    assert line_count==1024
    assert len(raw)==137216
    assert __import__('hashlib').sha256(raw).hexdigest()=='9250e495833467d795afcbbdd632a92c8bdca6b877f5c133f93903efea44f21d'
    draft=store.create_draft(DraftCreate(project_id=lattice_env['project']['project_id'],actor_binding={'kind':'direct'},prompt='partial stream sample',route=lattice_env['route']))
    invocation=lattice_env['lattice'].seal(draft['draft_id'])
    timing=tmp_path/'production.json';quanta=[];transport=[]
    original=ObservationStore.reindex_steps
    def index(observations,*args,**kwargs):
        steps = original(observations,*args,**kwargs)
        try:
            while True:
                start=time.perf_counter()
                try:
                    step = next(steps)
                except StopIteration as finished:
                    return finished.value
                finally:
                    quanta.append({'seconds':time.perf_counter()-start,'thread':threading.current_thread().name})
                # Time active iterator advances, excluding scheduler waits.
                yield step
        finally:
            steps.close()
    monkeypatch.setattr(ObservationStore,'reindex_steps',index)
    def invoke(adapter,**kwargs):
        journal=create_run_journal('codex',subject='synthetic',model='fixture',effort='high',timeout=10,runs_dir=store.config.runs)
        bind_request(journal,prompt=kwargs['prompt'],response_format='json-schema',resume_strategy='codex',metadata={'evidence_channels':channel_declarations(journal.root,'openai',{},has_input=False)})
        kwargs['on_journal'](journal.root)
        code="import os,sys,time,json; data=open(sys.argv[1],'rb').read(); start=time.perf_counter()\nfor line in data.splitlines(keepends=True):\n os.write(1,line)\nopen(sys.argv[2],'w').write(json.dumps({'write_seconds':time.perf_counter()-start,'byte_count':len(data)}))"
        start=time.perf_counter()
        result=process.run_bounded([sys.executable,'-u','-c',code,str(fixture),str(timing)],timeout=10,on_chunk=kwargs['on_chunk'],
                                  stdout_journal=journal.stdout,stderr_journal=journal.stderr,cancel_event=kwargs['cancel_event'])
        transport.append(time.perf_counter()-start)
        assert result.returncode==0
        return {'response':'partial sample complete','artifacts':[]},journal.root
    monkeypatch.setattr('lattice.supervisor.invoke_subscription',invoke)
    supervisor=ExecutionSupervisor(store)
    receipt=await supervisor.execute(invocation['invocation_id'],ExecuteRequest(idempotency_key='partial-rate-sample'))
    try:
        await asyncio.wait_for(supervisor._tasks[receipt['attempt_id']],10)
        terminal_status=obs.index_status(receipt['attempt_id'])
        await asyncio.wait_for(supervisor.wait_observation_idle(),20)
        assert obs.index_status(receipt['attempt_id'])['state']=='complete'
        assert obs.bytes(receipt['attempt_id'],'stdout')==raw
        rows=event_payloads(store,receipt['attempt_id'],'attempt.observation')
        assert len(rows)==line_count and all(r['records'][0].get('partial') for r in rows)
        produced=json.loads(timing.read_text())
        assert produced['byte_count']==len(raw)
        assert quanta and all(q['thread'] not in {'process-stdout-journal','process-stderr-journal','process-stdin-writer'} for q in quanta)
        seconds=sum(q['seconds'] for q in quanta)
        assert seconds > 0
        print('PARTIAL_MESSAGE_RATES='+json.dumps({'lines':line_count,'bytes':len(raw),'producer_write_seconds':produced['write_seconds'],
            'producer_lines_per_second':line_count/produced['write_seconds'],'transport_seconds':transport[0],
            'transport_lines_per_second':line_count/transport[0],'index_quantum_seconds':seconds,
            'indexed_lines_per_second':line_count/seconds,'terminal_index':terminal_status,'quanta':quanta},sort_keys=True))
    finally: await supervisor.stop()


@pytest.mark.asyncio
@pytest.mark.regression
async def test_final_native_head_captured_while_pending_becomes_eligible(approval_env,tmp_path,monkeypatch):
    from lattice.contracts import DraftCreate
    from lattice.native_recovery import eligibility
    store=approval_env['store'];route=approval_env['route']
    draft=store.create_draft(DraftCreate(project_id=approval_env['project']['project_id'],actor_binding={'kind':'direct'},prompt='native pending fixture',route=route))
    invocation=approval_env['lattice'].seal(draft['draft_id'])
    session='01234567-89ab-cdef-0123-456789abcdef'
    home=tmp_path/'synthetic-native-home';native=home/'.claude/projects/fixture'/f'{session}.jsonl'
    native.parent.mkdir(parents=True)
    head={'type':'assistant','sessionId':session,'isSidechain':False,'uuid':'bound-head','cwd':invocation['route']['workspace']}
    native.write_text(json.dumps(head)+'\n')
    monkeypatch.setattr(Path,'home',classmethod(lambda cls:home))
    original=adapters.build_command
    peer=f'''import json,sys
initialize=json.loads(sys.stdin.readline())
print(json.dumps({{'type':'control_response','response':{{'subtype':'success','request_id':initialize['request_id'],'response':{{'current_permission_mode':'default'}}}}}}),flush=True)
print(json.dumps({{'type':'system','subtype':'init','session_id':{session!r},'model':{route.model!r}}}),flush=True)
user=json.loads(sys.stdin.readline())
print(json.dumps({{'type':'assistant','message':{{'role':'assistant','model':{route.model!r},'content':[{{'type':'text','text':'x'*(300*1024)}}]}}}}),flush=True)
print(json.dumps({{'type':'result','subtype':'success','is_error':False,'duration_ms':1,'duration_api_ms':1,'num_turns':1,'session_id':{session!r},'structured_output':{{'response':'native pending answer','artifacts':[]}}}}),flush=True)
for line in sys.stdin: pass
'''
    def command(adapter,**kwargs):
        _,text,observed=original(adapter,**kwargs)
        return [sys.executable,'-u','-c',peer],text,observed
    policy=adapters.validate_execution_policy
    monkeypatch.setattr(adapters,'validate_execution_policy',lambda adapter,**value:{**policy(adapter,**{**value,'approval_policy':'never'}),'approval_policy':value['approval_policy']})
    monkeypatch.setattr(adapters,'build_command',command)
    monkeypatch.setattr(adapters.shutil,'which',lambda _:sys.executable)
    monkeypatch.setattr(adapters,'_cli_version',lambda _:'synthetic-peer')
    background_entered=threading.Event();release=threading.Event()
    original_index=ObservationStore.reindex_steps
    def index(observations,*args,**kwargs):
        background_entered.set();assert release.wait(8)
        return (yield from original_index(observations,*args,**kwargs))
    monkeypatch.setattr(ObservationStore,'reindex_steps',index)
    supervisor=ExecutionSupervisor(store)
    receipt=await supervisor.execute(invocation['invocation_id'],ExecuteRequest(idempotency_key='native-pending-success'))
    try:
        await asyncio.wait_for(supervisor._tasks[receipt['attempt_id']],12)
        assert await asyncio.to_thread(background_entered.wait,3)
        inv=store.get_invocation(invocation['invocation_id'])
        attempt=inv['attempts'][-1]
        assert attempt['state']=='succeeded', attempt
        bound=attempt['runtime_receipt']['conversation_native_boundary']
        assert bound['head_captured'] and not bound['eligible_evidence']
        assert bound['head_uuid']=='bound-head'
        assert 'index is pending' in eligibility(store,inv)['reason']
        release.set()
        await asyncio.wait_for(supervisor.wait_observation_idle(),10)
        assert ObservationStore(store).index_status(attempt['attempt_id'])['state']=='complete'
        # A synthetic gate only: no live qualification is minted by this test.
        assert not eligibility(store,store.get_invocation(invocation['invocation_id']))['eligible']
        monkeypatch.setattr('lattice.native_recovery.qualification',lambda *args:{'fixture':'independent synthetic proof gate'})
        inv=store.get_invocation(invocation['invocation_id'])
        assert eligibility(store,inv)['eligible'],eligibility(store,inv)
        native.write_text(json.dumps({**head,'uuid':'advanced-head'})+'\n')
        assert 'advanced' in eligibility(store,inv)['reason']
        native.write_text(json.dumps(head)+'\n')
        altered=json.loads(json.dumps(inv));altered['attempts'][-1]['runtime_receipt']['conversation_native_boundary']['data_root']='/restored-elsewhere'
        assert 'Restored' in eligibility(store,altered)['reason']
    finally:
        release.set();await supervisor.stop()


@pytest.mark.regression
def test_final_legacy_large_line_cursor_and_complete_status_avoid_cas_rescan(lattice_env,tmp_path,monkeypatch):
    store=lattice_env['store'];obs=ObservationStore(store)
    _,attempt,root,_=prepared(lattice_env,tmp_path)
    store.record_event(project_id=lattice_env['project']['project_id'],event_type='attempt.journal',subject_type='attempt',subject_id=attempt,
                       payload={'path':str(root),'request_ref':'lattice:blob/'+store.blobs.put((root/'request.json').read_bytes())})
    large=json.dumps({'type':'assistant','message':{'content':'legacy'*(50*1024)}}).encode()+b'\n'
    raw=large+b'{"type":"turn.started"}\n'*10
    for offset in range(0,len(raw),65536):
        chunk=raw[offset:offset+65536];digest=store.blobs.put(chunk)
        store.record_event(project_id=lattice_env['project']['project_id'],event_type='attempt.chunk',subject_type='attempt',subject_id=attempt,
                           payload={'channel':'stdout','sha256':digest,'byte_count':len(chunk)})
    obs.reindex(attempt,'stdout',max_lines=1,max_bytes=262144)
    assert obs.index_status(attempt)['indexed_bytes']==len(large)
    obs.reindex(attempt,'stdout',max_lines=128,max_bytes=262144)
    assert obs.index_status(attempt)['state']=='complete'
    assert obs.bytes(attempt,'stdout')==raw
    def forbidden(*args,**kwargs): raise AssertionError('complete index status reread CAS history')
    monkeypatch.setattr(store.blobs,'get',forbidden)
    assert obs.index_status(attempt)['state']=='complete'


@pytest.mark.regression
@pytest.mark.parametrize('change',['clean','model','compaction'])
def test_final_native_eligibility_rechecks_terminal_evidence(approval_env,tmp_path,monkeypatch,change):
    from lattice.native_recovery import capture_head,eligibility
    store=approval_env['store'];obs=ObservationStore(store)
    _,attempt,_,_=prepared(approval_env,tmp_path)
    invocation=store.get_invocation(store.get_attempt(attempt)['invocation_id'])
    session='01234567-89ab-cdef-0123-456789abcdef'
    home=tmp_path/'timing-home';native=home/'.claude/projects/fixture'/f'{session}.jsonl';native.parent.mkdir(parents=True)
    native.write_text(json.dumps({'type':'assistant','sessionId':session,'isSidechain':False,'uuid':'timing-head','cwd':invocation['route']['workspace']})+'\n')
    monkeypatch.setattr(Path,'home',classmethod(lambda cls:home))
    monkeypatch.setattr('lattice.native_recovery.shutil.which',lambda _:sys.executable)
    prefix=json.dumps({'type':'system','subtype':'init','session_id':session,'model':invocation['route']['model']}).encode()+b'\n'
    tail={'type':'assistant','message':{'model':'another-model','content':'changed'}} if change=='model' else {'type':'system','subtype':'compact_boundary'} if change=='compaction' else {'type':'turn.completed'}
    obs.append(attempt,'stdout',prefix+json.dumps(tail).encode()+b'\n',index=False)
    receipt={'native_session':{'id':session},'binary':sys.executable}
    receipt['conversation_native_boundary']=capture_head(store,invocation,receipt)
    store.finish_attempt(attempt,state=AttemptState.interrupted,failure_kind='operator_interruption',runtime_receipt=receipt)
    invocation=store.get_invocation(invocation['invocation_id'])
    assert 'index is pending' in eligibility(store,invocation)['reason']
    obs.reindex(attempt,'stdout')
    monkeypatch.setattr('lattice.native_recovery.qualification',lambda *args:{'fixture':'separate synthetic gate'})
    result=eligibility(store,invocation)
    assert result['eligible']==(change=='clean'),result
    if change!='clean': assert ('switched' if change=='model' else 'compacted') in result['reason']


@pytest.mark.oracle
@pytest.mark.parametrize('legacy',[False,True])
@pytest.mark.parametrize('raw',[b'{"type":"unknown-action"}\n',b'["nonobject"]\n',b'{"type":"turn.completed"}'])
def test_round20_raw_unknown_and_incomplete_uncertainty(lattice_env,tmp_path,legacy,raw):
    identity,attempt,_,payload=prepared(lattice_env,tmp_path,mutating=True,legacy=legacy)
    assert ('evidence_contract' not in payload)==legacy
    obs=ObservationStore(lattice_env['store']);obs.append(attempt,'stdout',raw,index=False)
    lattice_env['store'].finish_attempt(attempt,state=AttemptState.interrupted)
    preview=ConversationService(lattice_env['store']).preview(identity)
    assert obs.bytes(attempt,'stdout')==raw
    effects=preview['history']['uncertain_effects']
    assert len(effects)==1 and effects[0]['request']['name']=='unparsed-provider-record'
    assert any(b['code']=='uncertain_mutating_effect' for b in preview['blockers'])


def legacy_recovery_fixture(env, tmp_path, *, mutating=False):
    identity,attempt,root,_=prepared(env,tmp_path,legacy=True,mutating=mutating,runs_dir=env['config'].runs)
    return identity,attempt,root


def recovery_interpreter(env, *, crash=False):
    # Fresh processes reopen the real SQLite/CAS store; no parent Python state
    # or ephemeral orphan-id collection is carried across the crash boundary.
    code='''
import asyncio,os,sys
from pathlib import Path
from lattice import LatticeConfig,LatticeStore
from lattice.supervisor import ExecutionSupervisor
config=LatticeConfig(data_root=Path(sys.argv[1]),axisvi_root=None,workflow_pack_roots_extra=(Path(sys.argv[2]),))
store=LatticeStore(config)
if sys.argv[3]=='crash':
    original=store._reconcile_orphan_steps
    def crash_after_orphan(*args,**kwargs):
        result=yield from original(*args,**kwargs)
        if result: os._exit(73)
        return result
    store._reconcile_orphan_steps=crash_after_orphan
async def run():
    supervisor=ExecutionSupervisor(store)
    await supervisor.start()
    await supervisor.wait_observation_idle()
    await supervisor.stop()
asyncio.run(run())
'''
    result=subprocess.run([sys.executable,'-c',code,str(env['config'].data_root),str(env['config'].workflow_pack_roots_extra[0]),'crash' if crash else 'recover'],capture_output=True,text=True,timeout=30)
    assert result.returncode==(73 if crash else 0),result.stdout+result.stderr
    return result


@pytest.mark.regression
def test_round20_second_crash_recovers_only_pinned_suffix(lattice_env,tmp_path):
    env=lattice_env;store=env['store'];obs=ObservationStore(store)
    identity,attempt,root=legacy_recovery_fixture(env,tmp_path,mutating=True)
    prefix=b'{"type":"turn.started"}\n'
    suffix=b'{"type":"item.started","item":{"id":"pinned","type":"command_execution"}}\n'
    diagnostic=b'\x00\xffstderr evidence\n'
    obs.append(attempt,'stdout',prefix,index=False)
    (root/'stdout.log').write_bytes(prefix+suffix);(root/'stderr.log').write_bytes(diagnostic)
    recovery_interpreter(env,crash=True)
    assert store.get_attempt(attempt)['state']=='orphaned'
    assert obs.legacy_recovery_status(attempt)['state']=='pending'
    assert obs.bytes(attempt,'stdout')==prefix
    assert obs.index_status(attempt)['state']=='pending'
    assert any(b['code']=='legacy_raw_recovery' for b in ConversationService(store).preview(identity)['blockers'])
    # The next process sees a terminal attempt and changed raw sources. It must
    # resume the committed CAS receipt, never this new suffix or new controls.
    (root/'stdout.log').write_bytes(prefix+suffix+b'{"future":"diagnostic-only"}\n')
    (root/'stderr.log').write_bytes(diagnostic+b'later stderr')
    (root/'request.json').write_bytes(b'changed after receipt')
    recovery_interpreter(env)
    assert obs.bytes(attempt,'stdout')==prefix+suffix
    assert obs.bytes(attempt,'stderr')==diagnostic
    assert obs.legacy_recovery_status(attempt)['state']=='completed'
    assert [x['state'] for x in event_payloads(store,attempt,'attempt.legacy-recovery')]==['pending','completed']
    assert len(event_payloads(store,attempt,'attempt.chunk'))==3
    effects=ConversationService(store).preview(identity)['history']['uncertain_effects']
    assert any(e['request'].get('id')=='pinned' for e in effects)
    recovery_interpreter(env)
    assert len(event_payloads(store,attempt,'attempt.chunk'))==3
    assert len(event_payloads(store,attempt,'attempt.legacy-recovery'))==2
    print('fresh-process orphan/import crash: pinned stdout/stderr recovered once; later tails excluded')


@pytest.mark.regression
@pytest.mark.parametrize('fault',['pending-event','orphan-event'])
def test_round20_orphan_and_intent_are_atomic(lattice_env,tmp_path,monkeypatch,fault):
    store=lattice_env['store'];_,attempt,root=legacy_recovery_fixture(lattice_env,tmp_path)
    (root/'stdout.log').write_bytes(b'{"type":"turn.started"}\n')
    original=store._event
    def event(conn,**kwargs):
        if kwargs['event_type']==('attempt.legacy-recovery' if fault=='pending-event' else 'attempt.orphaned'):
            raise OSError('planted orphan transaction failure')
        return original(conn,**kwargs)
    with monkeypatch.context() as patch:
        patch.setattr(store,'_event',event)
        with pytest.raises(OSError,match='planted'):
            store.reconcile_orphans('new-boot')
    assert store.get_attempt(attempt)['state']=='running'
    assert ObservationStore(store).legacy_recovery_status(attempt)['state']=='not-required'
    with store._connect() as conn:
        assert conn.execute("SELECT state FROM leases WHERE attempt_id=?",(attempt,)).fetchone()[0]=='active'
    assert store.reconcile_orphans('new-boot')==1
    assert ObservationStore(store).legacy_recovery_status(attempt)['state']=='pending'


@pytest.mark.regression
@pytest.mark.parametrize('mode',['held','failed'])
def test_round20_public_continuation_defers_unsettled_import(lattice_env,tmp_path,monkeypatch,mode):
    from fastapi.testclient import TestClient
    from lattice.server import create_app
    from lattice.security import ensure_cli_token
    store=lattice_env['store'];obs=ObservationStore(store)
    identity,attempt,root=legacy_recovery_fixture(lattice_env,tmp_path)
    raw=b'{"type":"turn.started"}\n';(root/'stdout.log').write_bytes(raw)
    entered=threading.Event();release=threading.Event();original=ObservationStore.legacy_recovery_steps
    real_append=ObservationStore.append
    def recover(self,identity):
        if identity==attempt and mode=='held':
            entered.set()
            assert release.wait(10),'held recovery was not released'
        return original(self,identity)
    def append(self,identity,*args,**kwargs):
        if identity==attempt and mode=='failed':
            entered.set()
            raise OSError('planted legacy import failure')
        return real_append(self,identity,*args,**kwargs)
    monkeypatch.setattr(ObservationStore,'legacy_recovery_steps',recover)
    monkeypatch.setattr(ObservationStore,'append',append)
    dispatched=[]
    def provider(*args,**kwargs):
        dispatched.append(True)
        raise AssertionError('unsettled continuation must never dispatch')
    monkeypatch.setattr('lattice.supervisor.invoke_subscription',provider)
    app=create_app(lattice_env['config']);token=ensure_cli_token(lattice_env['config'].operator_token)
    async def settled():
        try:
            await asyncio.wait_for(app.state.supervisor.wait_observation_idle(),timeout=10)
        except TimeoutError:
            # A scheduling regression must fail rather than leave TestClient
            # teardown waiting forever on its executor worker.
            app.state.supervisor._recovery_stop.set()
            raise
    with TestClient(app,base_url='http://127.0.0.1:9010',headers={'Authorization':f'Bearer {token}'}) as client:
        try:
            assert entered.wait(10)
            if mode=='failed':
                client.portal.call(settled)
            url=f'/api/v1/conversations/{identity}'
            preview=client.post(url+'/recovery-preview',json={}).json()
            assert preview['raw_recovery'][-1]['state']==('pending' if mode=='held' else 'failed')
            assert any(b['code']=='legacy_raw_recovery' for b in preview['blockers'])
            assert obs.index_status(attempt)['state']==('pending' if mode=='held' else 'failed')
            with store._connect() as conn:
                before=conn.execute('SELECT COUNT(*) FROM attempts').fetchone()[0]
            response=client.post(url+'/continue',json={'expected_revision':preview['revision'],'expected_preview_sha256':preview['preview_sha256'],'idempotency_key':'blocked-legacy'})
            assert response.status_code==409,response.text
            assert 'legacy_raw_recovery' in response.text
            assert not dispatched
            with store._connect() as conn:
                assert conn.execute('SELECT COUNT(*) FROM attempts').fetchone()[0]==before
            # Unrelated conversation inspection still works during this import.
            from lattice.conversation_contracts import ConversationCreate
            from lattice.conversations import ConversationStore
            other=ConversationStore(store).create(ConversationCreate(project_id=lattice_env['project']['project_id'],title='unrelated',owning_task_ref='task:unrelated',route=lattice_env['route'],idempotency_key='unrelated-legacy'))['conversation_id']
            unrelated=client.post(f'/api/v1/conversations/{other}/recovery-preview',json={})
            assert unrelated.status_code==200
            assert not any(b['code']=='legacy_raw_recovery' for b in unrelated.json()['blockers'])
        finally:
            release.set()
            if mode=='held':
                client.portal.call(settled)
    if mode=='failed':
        assert obs.legacy_recovery_status(attempt)['state']=='failed'
        # Retry the same failed receipt in another interpreter with no injected
        # failure; append a newer raw tail that cannot enlarge its authority.
        (root/'stdout.log').write_bytes(raw+b'future diagnostic')
        recovery_interpreter(lattice_env)
    assert obs.legacy_recovery_status(attempt)['state']=='completed'
    assert obs.bytes(attempt,'stdout')==raw
    assert not any(b['code']=='legacy_raw_recovery' for b in ConversationService(store).preview(identity)['blockers'])


@pytest.mark.regression
def test_round20_failed_import_deduplicates_and_retries_exact_prefix(lattice_env,tmp_path,monkeypatch):
    store=lattice_env['store'];obs=ObservationStore(store)
    _,attempt,root=legacy_recovery_fixture(lattice_env,tmp_path)
    raw=b'{"type":"turn.started"}\n';(root/'stdout.log').write_bytes(raw)
    store.reconcile_orphans('next-boot')
    original=ObservationStore.append
    def fail(*args,**kwargs):raise OSError('stable admission fault')
    with monkeypatch.context() as patch:
        patch.setattr(ObservationStore,'append',fail)
        for _ in range(2):
            with pytest.raises(OSError,match='stable admission fault'):
                obs.recover_legacy(attempt)
    assert [p['state'] for p in event_payloads(store,attempt,'attempt.legacy-recovery')]==['pending','failed']
    assert obs.index_status(attempt)['state']=='failed'
    (root/'stdout.log').write_bytes(raw+b'future raw tail')
    obs.recover_legacy(attempt)
    assert obs.bytes(attempt,'stdout')==raw
    assert obs.legacy_recovery_status(attempt)['state']=='completed'
    assert len(event_payloads(store,attempt,'attempt.chunk'))==1


@pytest.mark.asyncio
@pytest.mark.regression
async def test_round20_restore_detaches_pending_intent_without_losing_uncertainty(lattice_env,tmp_path):
    from lattice import snapshot
    from test_snapshot_restore_boundary import restored_store
    from lattice.native_recovery import eligibility
    store=lattice_env['store'];obs=ObservationStore(store)
    identity,attempt,root=legacy_recovery_fixture(lattice_env,tmp_path,mutating=True)
    prefix=b'{"type":"turn.started"}\n'
    obs.append(attempt,'stdout',prefix,index=False)
    (root/'stdout.log').write_bytes(prefix+b'{"type":"item.started","item":{"id":"not-admitted","type":"command_execution"}}\n')
    store.reconcile_orphans('before-capture')
    assert obs.legacy_recovery_status(attempt)['state']=='pending'
    saved=snapshot.create_online_snapshot(lattice_env['config'].data_root,reason='pending-legacy-recovery')
    destination=tmp_path/'restored-pending';snapshot.restore_snapshot(saved,destination)
    restored=restored_store(destination);recovered=ObservationStore(restored)
    after_root=destination/'model-runs'/root.name
    (after_root/'stdout.log').write_bytes(prefix+b'future restored tail')
    supervisor=ExecutionSupervisor(restored)
    await supervisor.start()
    try:
        await supervisor.wait_observation_idle()
        assert recovered.bytes(attempt,'stdout')==prefix
        status=recovered.legacy_recovery_status(attempt)
        assert status['state']=='historical-detached' and status['admission_state']=='pending'
        assert len(event_payloads(restored,attempt,'attempt.legacy-recovery'))==1
        preview=ConversationService(restored).preview(identity)
        effects=preview['history']['uncertain_effects']
        assert len(effects)==1 and effects[0]['request']['name']=='unadmitted-legacy-recovery'
        assert any(b['code']=='uncertain_mutating_effect' for b in preview['blockers'])
        assert not eligibility(restored,restored.get_invocation(restored.get_attempt(attempt)['invocation_id']))['eligible']
        # Explicit effect disposition permits portable reconstruction without
        # authorizing import, original-process signalling or native reuse.
        disposition=[{'attempt_id':attempt,'tool_id':effects[0]['tool_id'],'disposition':'do_not_repeat','evidence':'synthetic operator reviewed pinned diagnostics'}]
        preview=ConversationService(restored).preview(identity,effect_dispositions=disposition)
        assert not preview['blockers']
        receipt=ConversationService(restored).seal(identity,continuation=ConversationContinue(expected_revision=preview['revision'],expected_preview_sha256=preview['preview_sha256'],idempotency_key='detached-pending-portable',effect_dispositions=disposition))
        assert receipt['invocation_id']!=restored.get_attempt(attempt)['invocation_id']
        assert recovered.bytes(attempt,'stdout')==prefix
    finally:
        await supervisor.stop()


@pytest.mark.asyncio
@pytest.mark.regression
async def test_round20_pin_failure_retains_retryable_active_attempt(lattice_env,tmp_path,monkeypatch):
    store=lattice_env['store'];obs=ObservationStore(store)
    identity,attempt,root=legacy_recovery_fixture(lattice_env,tmp_path)
    raw=b'{"type":"turn.started"}\n';(root/'stdout.log').write_bytes(raw)
    def fail(*args,**kwargs):raise OSError('planted source capture failure')
    with monkeypatch.context() as patch:
        patch.setattr('lattice.observations.sync_checkpoint',fail)
        supervisor=ExecutionSupervisor(store)
        assert await supervisor.start()==0
        await supervisor.wait_observation_idle()
        await supervisor.stop()
        assert store.get_attempt(attempt)['state']=='running'
        assert not event_payloads(store,attempt,'attempt.legacy-recovery')
        status=obs.legacy_recovery_status(attempt)
        assert status['state']=='failed' and status['stage']=='before-orphan'
        assert any(b['code']=='legacy_raw_recovery' for b in ConversationService(store).preview(identity)['blockers'])
        assert store.reconcile_orphans('retry-pin')==0
        assert len(event_payloads(store,attempt,'attempt.legacy-recovery-pin-failed'))==1
    # No orphan was committed, so a fresh boot can establish a new finite
    # receipt. Once it does, only the pinned CAS bytes may be admitted.
    recovery_interpreter(lattice_env)
    assert store.get_attempt(attempt)['state']=='orphaned'
    assert obs.legacy_recovery_status(attempt)['state']=='completed'
    assert obs.bytes(attempt,'stdout')==raw


@pytest.mark.regression
@pytest.mark.parametrize('fault',['second-admission','completion-receipt'])
def test_round20_partial_import_retry_preserves_committed_channels(lattice_env,tmp_path,monkeypatch,fault):
    store=lattice_env['store'];obs=ObservationStore(store)
    _,attempt,root=legacy_recovery_fixture(lattice_env,tmp_path)
    expected={'stdout':b'{"type":"turn.started"}\n','stderr':b'\xff\x00exact diagnostic'}
    for channel,raw in expected.items():(root/(channel+'.log')).write_bytes(raw)
    store.reconcile_orphans('new-boot')
    original_append=ObservationStore.append;original_event=store._event
    committed=[]
    def append(self,identity,channel,*args,**kwargs):
        if committed:raise OSError('planted partial import failure')
        result=original_append(self,identity,channel,*args,**kwargs)
        committed.append(channel)
        return result
    def event(conn,**kwargs):
        if kwargs['event_type']=='attempt.legacy-recovery' and kwargs['payload']['state']=='completed':
            raise OSError('planted completion receipt failure')
        return original_event(conn,**kwargs)
    with monkeypatch.context() as patch:
        if fault=='second-admission':patch.setattr(ObservationStore,'append',append)
        else:patch.setattr(store,'_event',event)
        with pytest.raises(OSError,match='planted'):obs.recover_legacy(attempt)
    first=committed[0] if fault=='second-admission' else 'stdout'
    assert obs.bytes(attempt,first)==expected[first]
    assert obs.legacy_recovery_status(attempt)['state']=='failed'
    for channel in expected:(root/(channel+'.log')).write_bytes(b'different future source')
    obs.recover_legacy(attempt)
    assert {c:obs.bytes(attempt,c) for c in expected}==expected
    assert obs.legacy_recovery_status(attempt)['state']=='completed'
    assert len(event_payloads(store,attempt,'attempt.chunk'))==2


@pytest.mark.oracle
@pytest.mark.parametrize('legacy',[False,True])
def test_round20_complete_supported_result_clears_action_without_index(lattice_env,tmp_path,legacy):
    identity,attempt,_,_=prepared(lattice_env,tmp_path,mutating=True,legacy=legacy)
    raw=b'{"type":"item.started","item":{"id":"effect","type":"command_execution"}}\n'+b'{"type":"item.completed","item":{"id":"effect","type":"command_execution","status":"completed","exit_code":0}}\n'
    obs=ObservationStore(lattice_env['store']);obs.append(attempt,'stdout',raw,index=False)
    lattice_env['store'].finish_attempt(attempt,state=AttemptState.interrupted)
    preview=ConversationService(lattice_env['store']).preview(identity)
    assert obs.index_status(attempt)['state']=='pending'
    assert preview['history']['uncertain_effects']==[]
    assert not any(b['code']=='uncertain_mutating_effect' for b in preview['blockers'])
