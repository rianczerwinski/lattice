"""Causal provider boundary controls; synthetic local processes only."""
import json
import hashlib
import os
from pathlib import Path
import subprocess
import sys
import threading
import time

import pytest

from lattice.contracts import AttemptState
from lattice.conversation_service import ConversationService
from lattice.execution import adapters, process
from lattice.observations import ObservationStore
from test_provider_evidence import prepared
from test_process_ownership import owned_processes
from test_native_approvals import approval_env

INPUT_TOO_LARGE = 'Error: turn/start: turn/start failed: Input exceeds the maximum length of 1048576 characters. (code -32602), data: {"input_error_code":"input_too_large","max_chars":1048576,"actual_chars":1186755}\n'
CAPACITY = {"type":"error","message":"Selected model is at capacity. Please try a different model."}


@pytest.mark.oracle
@pytest.mark.parametrize('cause', ['input', 'capacity'])
def test_actual_codex_failure_shapes(cause):
    # The preceding native command contains policy text, as in the retained
    # actual capacity stream. Earlier work cannot classify this terminal cause.
    prefix = json.dumps({'type':'item.started','item':{'type':'command_execution','command':'inspect policy refusal rules'}})+'\n'
    stdout = prefix + json.dumps(CAPACITY)+'\n'+json.dumps({'type':'turn.failed','error':{'message':CAPACITY['message']}})+'\n' if cause=='capacity' else ''
    stderr = INPUT_TOO_LARGE if cause=='input' else ''
    assert adapters.classify_provider_failure(1, stdout, stderr) == ('context_limit' if cause=='input' else 'outage')
    assert adapters.provider_failure_diagnostic_code(stdout, stderr) == ('input_too_large' if cause=='input' else 'model_capacity')


@pytest.mark.oracle
@pytest.mark.parametrize('unknown', [False, True])
def test_rate_limit_notification_retains_bytes_without_inventing_effect(lattice_env, tmp_path, unknown):
    identity, attempt, _, _ = prepared(lattice_env,tmp_path,mutating=True)
    message = {'type':'future_rate_limit_action' if unknown else 'rate_limit_event', 'rate_limit_info':{'status':'allowed','rateLimitType':'five_hour','utilization':0.3}, 'session_id':'fixture'}
    raw = json.dumps(message).encode()+b'\n'
    obs = ObservationStore(lattice_env['store']);obs.append(attempt,'stdout',raw,index=False)
    lattice_env['store'].finish_attempt(attempt,state=AttemptState.interrupted,failure_kind='operator_interruption')
    preview = ConversationService(lattice_env['store']).preview(identity)
    assert obs.bytes(attempt,'stdout')==raw
    assert len(preview['history']['uncertain_effects'])==int(unknown)


@pytest.mark.oracle
@pytest.mark.parametrize('ending', ['cancel','timeout'])
def test_sidecar_lock_cannot_delay_stopping_owned_provider(tmp_path,monkeypatch,owned_processes,ending):
    source=tmp_path/'native';source.write_bytes(b'')
    entered=threading.Event();release=threading.Event();scanned=threading.Event();stopped=threading.Event();cancel=threading.Event()
    go=tmp_path/'go';ready=tmp_path/'ready';errors=[]
    real_open=Path.open;real_stop=process.terminate_process_group
    def opened(path,*args,**kwargs):
        handle=real_open(path,*args,**kwargs)
        if path==source and path.stat().st_size:scanned.set()
        return handle
    def stop(proc):
        real_stop(proc);stopped.set()
    monkeypatch.setattr(Path,'open',opened);monkeypatch.setattr(process,'terminate_process_group',stop)
    monkeypatch.setattr(process,'SIDECAR_SCAN_SECONDS',0)
    def admit(channel,raw):
        if channel=='stdout':entered.set();assert release.wait(6)
    code=f'''import os,time
from pathlib import Path
os.write(1,b'first\\n')
while not Path({str(go)!r}).exists():time.sleep(.002)
Path({str(source)!r}).write_bytes(b'sidecar')
Path({str(ready)!r}).touch()
time.sleep(30)
'''
    def run():
        try:
            process.run_bounded([sys.executable,'-u','-c',code],timeout=1 if ending=='timeout' else 8,cancel_event=cancel,on_chunk=admit,stdout_journal=tmp_path/'stdout.log',stderr_journal=tmp_path/'stderr.log',observed_files={'native':source})
        except BaseException as error:errors.append(error)
    worker=threading.Thread(target=run);worker.start()
    try:
        assert entered.wait(2);go.touch();assert scanned.wait(2),'sidecar never reached the contended admission lock'
        if ending=='cancel':cancel.set()
        stopped_while_held=stopped.wait(1.5)
        assert worker.is_alive(),'admission must settle before return'
    finally:
        release.set();worker.join(8)
    assert not worker.is_alive()
    assert stopped_while_held,'provider stayed alive behind evidence admission lock'
    assert len(errors)==1 and isinstance(errors[0],process.ProcessCancelled if ending=='cancel' else subprocess.TimeoutExpired),errors


@pytest.mark.oracle
def test_declared_crash_after_raw_sync_requires_disposition(lattice_env,tmp_path):
    identity,attempt,root,_=prepared(lattice_env,tmp_path,mutating=True,runs_dir=lattice_env['config'].runs)
    raw=b'{"type":"item.started","item":{"id":"unadmitted","type":"command_execution","command":"mutate"}}\n'
    code='''import os,sys
from pathlib import Path
from lattice.execution.process import run_bounded
root=Path(sys.argv[1]);raw=bytes.fromhex(sys.argv[2])
def crash_after_raw_sync(channel,data):
    os._exit(73)
run_bounded([sys.executable,'-u','-c','import os,time;os.write(1,'+repr(raw)+');time.sleep(30)'],timeout=4,stdout_journal=root/'stdout.log',stderr_journal=root/'stderr.log',on_chunk=crash_after_raw_sync)
'''
    result=subprocess.run([sys.executable,'-B','-c',code,str(root),raw.hex()],capture_output=True,timeout=8)
    assert result.returncode==73,result.stderr
    assert (root/'stdout.log').read_bytes()==raw
    obs=ObservationStore(lattice_env['store'])
    assert obs.bytes(attempt,'stdout')==b''
    assert lattice_env['store'].reconcile_orphans('fresh-boot')==1
    service=ConversationService(lattice_env['store']);preview=service.preview(identity)
    effects=preview['history']['uncertain_effects']
    assert any(e['request']['name']=='unobserved-provider-effects' for e in effects),effects
    assert any(b['code']=='uncertain_mutating_effect' for b in preview['blockers'])
    # Arbitrary mutable tails never become accepted bytes or action facts.
    (root/'stdout.log').write_bytes(b'arbitrary later raw tail')
    again=service.preview(identity)
    assert again['history']['uncertain_effects']==effects
    assert obs.bytes(attempt,'stdout')==b''
    disposition=[{'attempt_id':e['attempt_id'],'tool_id':e['tool_id'],'disposition':'do_not_repeat','evidence':'Fixture operator inspected the crash boundary.'} for e in effects]
    assert not any(b['code']=='uncertain_mutating_effect' for b in service.preview(identity,effect_dispositions=disposition)['blockers'])


@pytest.mark.oracle
def test_actual_input_fixture_is_exact_retained_stderr():
    # Source: retained availability export, unfinished observation stderr
    # attempt_f0bd7f6c390346b7928cd93959c7d970, not a live provider home.
    assert hashlib.sha256(INPUT_TOO_LARGE.encode()).hexdigest()=='077d3abe120e3188327e7a14939ca1f6db2995e68025004d78f54f56d507b92b'


@pytest.mark.oracle
@pytest.mark.parametrize('cause', ['input','capacity'])
def test_codex_failure_journal_and_public_recovery_keep_cause(lattice_env,tmp_path,monkeypatch,cause):
    from lattice.execution import DEFAULT_ADAPTERS
    from lattice.conversations import ConversationStore
    store=lattice_env['store'];obs=ObservationStore(store)
    identity,attempt,_,_=prepared(lattice_env,tmp_path,mutating=True)
    original=adapters.build_command
    stdout=json.dumps(CAPACITY)+'\n'+json.dumps({'type':'turn.failed','error':{'message':CAPACITY['message']}})+'\n' if cause=='capacity' else ''
    stderr=INPUT_TOO_LARGE if cause=='input' else ''
    def command(adapter,**kwargs):
        _,wire,observed=original(adapter,**kwargs)
        code='import os,sys;sys.stdin.read();os.write(1,'+repr(stdout.encode())+');os.write(2,'+repr(stderr.encode())+');sys.exit(1)'
        return [sys.executable,'-u','-c',code],wire,observed
    monkeypatch.setattr(adapters,'build_command',command)
    monkeypatch.setattr(adapters.shutil,'which',lambda _:sys.executable)
    monkeypatch.setattr(adapters,'_cli_version',lambda _:'local-python-peer')
    adapter=next(a for a in DEFAULT_ADAPTERS if a.provider_code=='openai')
    prompt='exact retained request with α; never silently truncate'
    known_action=b'{"type":"item.started","item":{"id":"keep","type":"command_execution","command":"possible mutation"}}\n'
    obs.append(attempt,'stdout',known_action,index=False)
    before=ConversationStore(store).get(identity)
    with pytest.raises(adapters.SubscriptionInvocationFailed) as failure:
        adapters.invoke_subscription(adapter,prompt=prompt,schema={'type':'object'},runs_dir=tmp_path/'cause-runs',subject='cause',timeout=3)
    expected='context_limit' if cause=='input' else 'outage'
    diagnostic='input_too_large' if cause=='input' else 'model_capacity'
    assert failure.value.kind==expected
    root=failure.value.journal
    terminal=json.loads((root/'terminal.json').read_text())
    assert terminal['failure_kind']==expected and terminal['diagnostic_code']==diagnostic
    assert (root/'prompt.txt').read_text()==prompt
    assert (root/'stdout.log').read_text()==stdout and (root/'stderr.log').read_text()==stderr
    store.finish_attempt(attempt,state=AttemptState.failed,failure_kind=failure.value.kind)
    service=ConversationService(store);preview=service.preview(identity)
    assert any(b['code']=='uncertain_mutating_effect' for b in preview['blockers'])
    assert any(b['code']=='provider_context_limit' for b in preview['blockers'])==(cause=='input')
    assert len(store.get_invocation(store.get_attempt(attempt)['invocation_id'])['attempts'])==1
    after=ConversationStore(store).get(identity)
    assert before['rounds'][0]['request_sha256']==after['rounds'][0]['request_sha256']
    assert obs.bytes(attempt,'stdout')==known_action


@pytest.mark.oracle
@pytest.mark.parametrize('failure_kind',['operator_interruption','process_restart','historical_restore'])
def test_crash_uncertainty_uses_terminal_boundary_not_raw_size(lattice_env,tmp_path,monkeypatch,failure_kind):
    identity,attempt,root,_=prepared(lattice_env,tmp_path,mutating=True)
    store=lattice_env['store'];obs=ObservationStore(store)
    store.finish_attempt(attempt,state=AttemptState.orphaned if failure_kind!='operator_interruption' else AttemptState.interrupted,failure_kind=failure_kind)
    real_read=Path.read_bytes;real_stat=Path.stat
    def stat(path,*args,**kwargs):
        assert path not in (root/'stdout.log',root/'stderr.log'),'history trusted mutable raw size'
        return real_stat(path,*args,**kwargs)
    def read(path,*args,**kwargs):
        assert path not in (root/'stdout.log',root/'stderr.log'),'history imported mutable raw tail'
        return real_read(path,*args,**kwargs)
    monkeypatch.setattr(Path,'read_bytes',read);monkeypatch.setattr(Path,'stat',stat)
    effects=ConversationService(store).preview(identity)['history']['uncertain_effects']
    assert len(effects)==int(failure_kind!='operator_interruption')
    assert obs.bytes(attempt,'stdout')==b''


@pytest.mark.oracle
def test_failure_markers_quoted_in_model_content_do_not_supply_typed_input_error():
    quote=json.dumps({'type':'item.completed','item':{'type':'agent_message','text':INPUT_TOO_LARGE}})+'\n'
    assert adapters.classify_provider_failure(1,quote,'')!='context_limit'
    assert adapters.provider_failure_diagnostic_code(quote,'') is None


@pytest.mark.oracle
@pytest.mark.parametrize('fault',['cancel','admission','finalizer'])
def test_sdk_post_result_failure_still_beats_owner_cleanup(approval_env,tmp_path,monkeypatch,fault):
    import test_sdk_runner as helpers
    suffix="\nimport os,time;os.write(2,b'post-result-cleanup\\n');time.sleep(3)\n"
    monkeypatch.setattr(helpers,'PEER',helpers.PEER+suffix)
    attempt,approval,_,kwargs=helpers.prepare(approval_env,monkeypatch,tmp_path,'plain')
    kwargs['timeout']=8
    seen=[]
    def observe(channel,raw):
        seen.append((channel,raw))
        if channel=='stderr' and b'post-result-cleanup' in raw:
            if fault=='cancel':approval.cancel.set()
            elif fault=='admission':raise OSError('planted post-result persistence failure')
    kwargs['on_chunk']=observe
    if fault=='finalizer':
        def failed():raise OSError('planted post-result finalizer failure')
        monkeypatch.setattr(approval,'raise_if_failed',failed)
    with pytest.raises(adapters.SubscriptionInvocationFailed) as failure:
        adapters.invoke_subscription(helpers.profile(),**kwargs)
    assert failure.value.kind==('operator_interruption' if fault=='cancel' else 'harness_failure')
    root=failure.value.journal
    assert '"type": "result"' in (root/'stdout.log').read_text()
    assert b'post-result-cleanup' in (root/'stderr.log').read_bytes()
    assert any(channel=='stderr' for channel,_ in seen)
    terminal=json.loads((root/'terminal.json').read_text())
    assert terminal['status']!='success'
    if fault=='finalizer':assert 'planted post-result finalizer failure' in (root/'sdk-failure.json').read_text()


@pytest.mark.oracle
def test_declared_read_only_crash_does_not_invent_mutation(lattice_env,tmp_path):
    identity,attempt,_,_=prepared(lattice_env,tmp_path)
    lattice_env['store'].finish_attempt(attempt,state=AttemptState.orphaned,failure_kind='process_restart')
    assert ConversationService(lattice_env['store']).preview(identity)['history']['uncertain_effects']==[]


@pytest.mark.oracle
def test_owner_stop_before_worker_launch_never_spawns(monkeypatch):
    event=threading.Event();event.set()
    def forbidden(*args,**kwargs):raise AssertionError('closed SDK owner still launched a process')
    monkeypatch.setattr(process.subprocess,'Popen',forbidden)
    with pytest.raises(OSError,match='owner stopped before launch'):
        process.run_bounded(['unlaunched-peer'],timeout=1,owner_stop_event=event)
