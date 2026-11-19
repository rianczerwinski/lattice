"""Independent planted history, real Store/startup paths, immutable receipts."""
import asyncio
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys

import pytest

from lattice import LatticeConfig, LatticeStore, snapshot
from lattice import historical_restore as boundary
from lattice.canonical import canonical_bytes
from lattice.conversation_contracts import ConversationCreate, ConversationSend, ConversationContinue, ConversationSteer
from lattice.conversations import ConversationStore
from lattice.observations import ObservationStore
from test_snapshot_active import provider, durable, rows


def pending(env):
    conversations = ConversationStore(env['store'])
    created = conversations.create(ConversationCreate(project_id=env['project']['project_id'], title='restore request', owning_task_ref='task:restore', route=env['route'], idempotency_key='restore-create'))
    sent = conversations.send(created['conversation_id'], ConversationSend(expected_revision=1, idempotency_key='restore-send', prompt='Exact retained request λ'))
    return created['conversation_id'], sent


def restored_store(destination):
    return LatticeStore(LatticeConfig(data_root=destination, axisvi_root=None))


@pytest.mark.oracle
@pytest.mark.parametrize('caller', ['invocation', 'batch', 'external'])
def test_restore_presealed_native_refused_at_execution_admission(lattice_env, tmp_path, caller):
    from lattice.contracts import (ContextAssemblyV1, DirectActorBinding, DraftCreate,
                                   ExecutionSubmissionV1, InvocationBatchCreateV1,
                                   InvocationBatchPreviewV1, InvocationSpecV1, ProviderRoute)
    env = lattice_env
    workspace = tmp_path / 'native-workspace'
    workspace.mkdir()
    parent_route = ProviderRoute(provider='openai', model='gpt-5.6-sol', harness='codex', execution_profile='workspace-agent', tools=['shell'], workspace=str(workspace), sandbox='read-only')
    parent_request = ExecutionSubmissionV1(external_project_key='restore.native.fixture', operation_key='parent', actor='fixture', prompt='Create original native session', route=parent_route, idempotency_key='restore-native-parent')
    operation = env['lattice'].seal_execution_submission(parent_request)
    parent_id = operation['invocation_id']
    parent = env['store'].get_invocation(parent_id)
    attempt = env['store'].create_attempt(parent_id, 'original-native-parent', 'original-boot', 2**31)
    env['store'].mark_attempt_running(attempt['attempt_id'])
    env['store'].finish_successful_attempt(attempt['attempt_id'], response='Original native result', artifacts=[], journal_path='fixture:presealed-native', runtime_receipt={'native_session': {'id': '11111111-1111-4111-8111-111111111111', 'strategy': 'codex'}})
    route = parent_route.model_copy(update={'execution_profile': 'native-continuation', 'session_policy': 'visible_native_continuation', 'continuation_mode': 'resume', 'native_parent_invocation_id': parent_id})
    if caller == 'invocation':
        draft = env['store'].create_draft(DraftCreate(project_id=parent['project_id'], actor_binding=DirectActorBinding(), prompt='Presealed native continuation', route=route, parent_invocation_ids=[parent_id]))
        child_id = env['lattice'].seal(draft['draft_id'])['invocation_id']
        url, body = f'/api/v1/invocations/{child_id}/execute', {'idempotency_key': 'restored-native-execute'}
    elif caller == 'batch':
        preview_request = InvocationBatchPreviewV1(batch_id='batch_' + 'a' * 32, specifications=[InvocationSpecV1(spec_id='native', assembly=ContextAssemblyV1(project_id=parent['project_id'], prompt='Presealed batch continuation', parent_invocation_ids=[parent_id]), route=route)])
        preview = env['lattice'].preview_invocation_batch(preview_request)
        request = InvocationBatchCreateV1(**preview_request.model_dump(mode='json'), idempotency_key='restore-native-batch', expected_preview_sha256=preview['preview_sha256'], confirmed_reason_sha256s=[r['reason_sha256'] for r in preview['confirmation_reasons']])
        child_id = env['lattice'].create_invocation_batch(request)['invocation_ids'][0]
        url, body = '/api/v1/invocation-batches', request.model_dump(mode='json')
    else:
        request = ExecutionSubmissionV1(external_project_key=parent_request.external_project_key, operation_key='child', actor='fixture', prompt='Presealed external continuation', route=route, parent_invocation_ids=[parent_id], idempotency_key='restore-native-external')  # gitleaks:allow -- synthetic project identity, not a credential
        child_id = env['lattice'].seal_execution_submission(request)['invocation_id']
        url, body = '/api/v1/executions', request.model_dump(mode='json')
    assert env['store'].get_invocation(child_id)['state'] == 'sealed'
    with env['store']._connect() as db:
        assert env['store']._native_session_state(db, 'openai', '11111111-1111-4111-8111-111111111111')['state'] == 'succeeded'
        assert db.execute('SELECT 1 FROM conversation_executions WHERE invocation_id=?', (child_id,)).fetchone() is None
    saved = snapshot.create_online_snapshot(env['config'].data_root, reason='presealed-native-admission')
    destination = tmp_path / 'restored-native'
    snapshot.restore_snapshot(saved, destination)
    arguments = tmp_path / 'execution-request.json'
    arguments.write_text(json.dumps({'url': url, 'body': body, 'child_id': child_id, 'caller': caller}))
    code = '''
import json,sys
from pathlib import Path
from fastapi.testclient import TestClient
from lattice import LatticeConfig,LatticeStore
from lattice.server import create_app
import lattice.supervisor as runtime
config=LatticeConfig(data_root=Path(sys.argv[1]),axisvi_root=None)
request=json.loads(Path(sys.argv[2]).read_text())
marker=Path(sys.argv[3])
def dispatched(*args,**kwargs):
    marker.write_text('UNEXPECTED NATIVE DISPATCH')
    raise AssertionError('restored native session dispatched')
runtime.invoke_subscription=dispatched
store=LatticeStore(config)
def counts():
    with store._connect() as db:
        return [db.execute('SELECT count(*) FROM '+table).fetchone()[0] for table in ('attempts','leases','native_session_leases')]
before=counts()
with TestClient(create_app(config)) as client:
    response=client.post(request['url'],json=request['body'],headers={'authorization':'Bearer '+config.operator_token.read_text().strip()})
    if request['caller']=='batch':
        assert response.status_code==202,response.text
        assert response.json()['execution_attempts']==[],response.text
        failures=response.json()['dispatch_failures']
        assert len(failures)==1 and 'historical restore' in failures[0]['error'],response.text
    else:
        assert response.status_code==409,response.text
        assert 'historical restore' in response.text,response.text
assert counts()==before,(before,counts())
assert store.get_invocation(request['child_id'])['state']=='sealed'
assert not marker.exists(),'native dispatch occurred'
print(json.dumps({'caller':request['caller'],'attempt_lease_counts':before,'refused':True}))
'''
    for boot in ('first', 'restart'):
        result = subprocess.run([sys.executable, '-c', code, str(destination), str(arguments), str(tmp_path / 'native-dispatch')], capture_output=True, text=True, timeout=40)
        assert result.returncode == 0, boot + '\n' + result.stdout + result.stderr
        print(result.stdout.strip())
    # Portable ancestry retains the old result without borrowing its session.
    store = restored_store(destination)
    from lattice import Lattice
    portable = store.create_draft(DraftCreate(project_id=parent['project_id'], actor_binding=DirectActorBinding(), prompt='Portable continuation', route=env['route'], parent_invocation_ids=[parent_id]))
    invocation = Lattice(store).seal(portable['draft_id'])
    assert store.create_attempt(invocation['invocation_id'], 'portable-restored-admit', 'new-boot', 2**31)['state'] == 'leased'


@pytest.mark.oracle
def test_abrupt_receipt_pointer_sync_resumes_outside_payload(lattice_env, tmp_path):
    provider(lattice_env, empty=True)
    saved = snapshot.create_online_snapshot(lattice_env['config'].data_root, reason='pointer-sync-death')
    source_census = {p.relative_to(saved).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest() for p in saved.rglob('*') if p.is_file()}
    destination = tmp_path / 'pointer-restored'
    marker = tmp_path / 'pointer-death.json'
    code = '''
import hashlib,json,os,sys
from pathlib import Path
from lattice import snapshot
from lattice import durability
synced=set(); directories=[]
sync_file=durability.sync_file
sync_directory=durability.sync_directory
def file_sync(fd):
    sync_file(fd)
    synced.add((os.fstat(fd).st_dev,os.fstat(fd).st_ino))
def directory_sync(path):
    sync_directory(path)
    directories.append(str(path))
durability.sync_file=file_sync
durability.sync_directory=directory_sync
replace=os.replace
def interrupt(source,target,*args,**kwargs):
    if str(target).endswith('/acceptance/historical-restore.json'):
        path=Path(source); stat=path.stat()
        assert (stat.st_dev,stat.st_ino) in synced,'crash must follow actual file synchronization'
        Path(sys.argv[3]).write_text(json.dumps({'reference':json.loads(path.read_bytes()),'temporary':str(path),'sha256':hashlib.sha256(path.read_bytes()).hexdigest(),'synced_directories':directories}))
        os._exit(72)
    return replace(source,target,*args,**kwargs)
os.replace=interrupt
snapshot.restore_snapshot(Path(sys.argv[1]),Path(sys.argv[2]))
'''
    died = subprocess.run([sys.executable, '-c', code, str(saved), str(destination), str(marker)], capture_output=True, text=True, timeout=40)
    assert died.returncode == 72, died.stdout + died.stderr
    recorded = json.loads(marker.read_text())
    work = next(tmp_path.glob('.pointer-restored.restore-*.work'))
    retained = Path(recorded['temporary'])
    # Inode identity is an independent no-recopy oracle across fresh processes.
    copied = {p.relative_to(work / 'payload').as_posix(): (p.stat().st_dev, p.stat().st_ino, hashlib.sha256(p.read_bytes()).hexdigest()) for p in (work / 'payload').rglob('*') if p.is_file() and p.name != 'lattice.sqlite3' and '-wal' not in p.name and '-shm' not in p.name}
    resume = '''
import sys
from pathlib import Path
from lattice import snapshot,LatticeStore,LatticeConfig
snapshot.restore_snapshot(Path(sys.argv[1]),Path(sys.argv[2]))
LatticeStore(LatticeConfig(data_root=Path(sys.argv[2]),axisvi_root=None))
'''
    result = subprocess.run([sys.executable, '-c', resume, str(saved), str(destination)], capture_output=True, text=True, timeout=40)
    assert result.returncode == 0, result.stdout + result.stderr
    assert boundary.check_boundary(destination)['reference'] == recorded['reference']
    assert retained.parent == work and retained.is_file()
    assert str(work) in recorded['synced_directories']
    assert hashlib.sha256(retained.read_bytes()).hexdigest() == recorded['sha256']
    for name, identity in copied.items():
        path = destination / name
        assert (path.stat().st_dev, path.stat().st_ino, hashlib.sha256(path.read_bytes()).hexdigest()) == identity, name
    assert {p.relative_to(saved).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest() for p in saved.rglob('*') if p.is_file()} == source_census


@pytest.mark.oracle
def test_restored_durable_resume_completes_only_remaining_units(lattice_env, tmp_path):
    from lattice.contracts import RunArtifactCreateV1, RunUnitResultV1, RunAttemptFinishV1
    from test_durable_runs import _start
    from test_run_supervisor import _bound_fixture
    env = lattice_env
    declaration, project, release = _bound_fixture(env, tmp_path, operation_key='restore-complete-units', behavior='normal')
    store = env['store']
    run = store.declare_run(declaration)
    store.admit_run(run['run_id'])
    original = store.start_run_attempt(run['run_id'], _start('seed-retained-unit').model_copy(update={'executor_identity': declaration.executor_identity}))
    # Planted completed history requires no original worker/process authority.
    store.start_run_unit(run['run_id'], original['attempt_id'], 'one')
    result_one = b'deterministic-result:one\n'
    (project / 'result-one.txt').write_bytes(result_one)
    state = canonical_bytes({'completed': ['one']})
    (project / 'state.json').write_bytes(state)
    (project / 'checkpoint-one.json').write_bytes(state)
    digest = store.blobs.put(state)
    checkpoint = store.record_run_artifact(run['run_id'], original['attempt_id'], 'one', RunArtifactCreateV1(artifact_key='checkpoint-one', name='Checkpoint after one', artifact_class='checkpoint', media_type='application/json', byte_count=len(state), content_sha256=digest, storage_locator='lattice:blob/' + digest))
    store.finish_run_unit(run['run_id'], original['attempt_id'], 'one', RunUnitResultV1(state='completed', output_sha256=hashlib.sha256(result_one).hexdigest()))
    store.start_run_unit(run['run_id'], original['attempt_id'], 'two')
    store.finish_run_attempt(original['attempt_id'], RunAttemptFinishV1(state='stopped'))
    with store._connect() as db:
        retained_unit = tuple(db.execute("SELECT * FROM run_units WHERE run_id=? AND unit_key='one'", (run['run_id'],)).fetchone())
        retained_attempt = tuple(db.execute('SELECT * FROM run_attempts WHERE attempt_id=?', (original['attempt_id'],)).fetchone())
    identity_one = (project / 'result-one.txt').stat().st_ino
    saved = snapshot.create_online_snapshot(env['config'].data_root, reason='complete-restored-unit')
    destination = tmp_path / 'durable-continued'
    snapshot.restore_snapshot(saved, destination)
    release.write_text('only pending work may run\n')
    code = '''
import asyncio,json,sys
from pathlib import Path
from fastapi.testclient import TestClient
from lattice import LatticeConfig
from lattice.server import create_app
config=LatticeConfig(data_root=Path(sys.argv[1]),axisvi_root=None)
app=create_app(config)
with TestClient(app,headers={'authorization':'Bearer '+config.operator_token.read_text().strip()}) as client:
    response=client.post('/api/v1/runs/'+sys.argv[2]+'/resume',json={'idempotency_key':'explicit-restored-worker-completion'})
    assert response.status_code==202,response.text
    attempt=response.json()
    async def finish():
        return await asyncio.wait_for(app.state.run_supervisor.wait(attempt['attempt_id']),20)
    terminal=client.portal.call(finish)
    assert terminal['state']=='completed',terminal
    print(json.dumps({'attempt_id':attempt['attempt_id'],'state':terminal['state']}))
'''
    resumed = subprocess.run([sys.executable, '-c', code, str(destination), run['run_id']], capture_output=True, text=True, timeout=40)
    assert resumed.returncode == 0, resumed.stdout + resumed.stderr
    outcome = json.loads(resumed.stdout.strip().splitlines()[-1])
    print(json.dumps({'durable_completion': outcome}))
    assert outcome['attempt_id'] != original['attempt_id']
    restored = restored_store(destination)
    assert restored.get_run(run['run_id'])['state'] == 'completed'
    assert (project / 'result-one.txt').stat().st_ino == identity_one
    assert (project / 'result-one.txt').read_bytes() == result_one
    assert (project / ('resumed-from-' + checkpoint['artifact_id'] + '.txt')).read_bytes() == b'verified\n'
    attempt_root = destination / 'durable-runs' / run['run_id'] / outcome['attempt_id']
    assert json.loads((attempt_root / 'unit-plan.json').read_bytes())['remaining_unit_keys'] == ['two', 'three']
    with restored._connect() as db:
        assert tuple(db.execute("SELECT * FROM run_units WHERE run_id=? AND unit_key='one'", (run['run_id'],)).fetchone()) == retained_unit
        assert tuple(db.execute('SELECT * FROM run_attempts WHERE attempt_id=?', (original['attempt_id'],)).fetchone()) == retained_attempt
        starts = [r[0] for r in db.execute("SELECT subject_id FROM events WHERE event_type='durable-run-unit.started'")]
        assert {key: starts.count(run['run_id'] + ':' + key) for key in ('one', 'two', 'three')} == {'one': 1, 'two': 2, 'three': 1}
        for unit in ('two', 'three'):
            artifact = db.execute('SELECT content_sha256 FROM run_artifacts WHERE attempt_id=? AND artifact_key=?', (outcome['attempt_id'], 'result-' + unit)).fetchone()
            assert artifact is not None
            assert restored.blobs.get(artifact[0]) == f'deterministic-result:{unit}\n'.encode()
    assert all(unit['state'] == 'completed' for unit in restored.get_run(run['run_id'])['units'])


@pytest.mark.oracle
def test_restored_portable_conversation_completes_through_real_local_provider(lattice_env, tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from lattice.contracts import ProviderRoute
    from lattice.conversation_service import ConversationService
    from lattice.execution import adapters
    from lattice.server import create_app
    env = lattice_env
    # Only executable discovery/command selection are substituted. Admission,
    # adapter framing, pipes, CAS, parsing and terminal control paths stay real.
    route = ProviderRoute(provider='anthropic', model='claude-sonnet-4-6', harness='claude')
    cs = ConversationStore(env['store'])
    identity = cs.create(ConversationCreate(project_id=env['project']['project_id'], title='Portable restored completion', owning_task_ref='task:complete-restored', route=route, idempotency_key='restore-complete-conversation'))['conversation_id']
    cs.send(identity, ConversationSend(prompt='First completed request', expected_revision=1, idempotency_key='restore-complete-first'))
    first = ConversationService(env['store']).seal(identity)
    original = env['store'].create_attempt(first['invocation_id'], 'retained-completed-round', 'original-boot', 2**31)
    env['store'].finish_successful_attempt(original['attempt_id'], response='Previously completed response λ', artifacts=[], journal_path='fixture:completed-response', runtime_receipt={})
    cs.send(identity, ConversationSend(prompt='Only this pending request must execute', expected_revision=cs.get(identity)['revision'], idempotency_key='restore-complete-pending'))
    cs.steer(identity, ConversationSteer(content='Retain the explicit violet correction', expected_revision=cs.get(identity)['revision'], idempotency_key='restore-complete-steer'))
    with env['store']._connect() as db:
        retained_round = tuple(db.execute("SELECT * FROM conversation_rounds WHERE state='completed'").fetchone())
        retained_checkpoint = tuple(db.execute('SELECT * FROM conversation_checkpoints').fetchone())
        pending_request = tuple(db.execute("SELECT request_json,request_sha256 FROM conversation_rounds WHERE state='queued'").fetchone())
        old_steering = tuple(db.execute('SELECT * FROM conversation_steering').fetchone())
    saved = snapshot.create_online_snapshot(env['config'].data_root, reason='complete-restored-conversation')
    destination = tmp_path / 'conversation-continued'
    snapshot.restore_snapshot(saved, destination)
    observed = tmp_path / 'local-peer-inputs.jsonl'
    peer = '''
import json,sys
from pathlib import Path
wire=sys.stdin.buffer.readline()
request=json.loads(wire)
text=request['message']['content']
assert 'Previously completed response λ' in text
assert 'Only this pending request must execute' in text
assert 'Retain the explicit violet correction' in text
with Path(sys.argv[1]).open('ab') as output:
    output.write(json.dumps(request,ensure_ascii=False).encode()+b'\\n')
print(json.dumps({'type':'system','subtype':'init','model':'claude-sonnet-4-6'}),flush=True)
print(json.dumps({'type':'result','subtype':'success','is_error':False,'result':json.dumps({'response':'Pending round completed locally λ','artifacts':[]})}),flush=True)
assert sys.stdin.buffer.read()==b''
'''
    compile_command = adapters.build_command
    def command(*args, **kwargs):
        native, input_text, files = compile_command(*args, **kwargs)
        assert native[native.index('--input-format') + 1] == 'stream-json'
        return [sys.executable, '-c', peer, str(observed)], input_text, files
    monkeypatch.setattr(adapters.shutil, 'which', lambda _: sys.executable)
    monkeypatch.setattr(adapters, '_cli_version', lambda _: 'local-protocol-fixture')
    monkeypatch.setattr(adapters, 'build_command', command)
    config = LatticeConfig(data_root=destination, axisvi_root=None)
    app = create_app(config)
    url = '/api/v1/conversations/' + identity
    with TestClient(app, headers={'authorization': 'Bearer ' + config.operator_token.read_text().strip()}) as client:
        preview = client.post(url + '/recovery-preview', json={'policy': 'portable'})
        assert preview.status_code == 200, preview.text
        value = preview.json()
        assert value['blockers'] == [] and value['mode'] == 'portable'
        request = {'expected_revision': value['revision'], 'expected_preview_sha256': value['preview_sha256'], 'idempotency_key': 'complete-restored-pending', 'policy': 'portable'}
        admitted = client.post(url + '/continue', json=request)
        assert admitted.status_code == 200, admitted.text
        async def settle():
            await asyncio.wait_for(asyncio.gather(*list(app.state.supervisor._tasks.values())), 20)
        client.portal.call(settle)
        final = client.get(url).json()
        assert [r['response'] for r in final['rounds']] == ['Previously completed response λ', 'Pending round completed locally λ'], final
        assert all(r['state'] == 'completed' for r in final['rounds'])
        assert client.post(url + '/continue', json=request).json() == admitted.json()
    store = restored_store(destination)
    with store._connect() as db:
        assert tuple(db.execute('SELECT * FROM conversation_rounds WHERE round_id=?', (retained_round[0],)).fetchone()) == retained_round
        assert tuple(db.execute('SELECT * FROM conversation_checkpoints WHERE checkpoint_id=?', (retained_checkpoint[0],)).fetchone()) == retained_checkpoint
        assert tuple(db.execute('SELECT request_json,request_sha256 FROM conversation_rounds WHERE round_id<>?', (retained_round[0],)).fetchone()) == pending_request
        assert tuple(db.execute('SELECT * FROM conversation_steering').fetchone())[:5] == old_steering[:5]
        assert db.execute('SELECT count(*) FROM attempts').fetchone()[0] == 2
        attempt_id = db.execute('SELECT attempt_id FROM attempts WHERE attempt_id<>?', (original['attempt_id'],)).fetchone()[0]
    new_attempt = store.get_attempt(attempt_id)
    assert new_attempt['state'] == 'succeeded'
    assert len(observed.read_bytes().splitlines()) == 1
    observations = ObservationStore(store)
    assert b'Pending round completed locally' in observations.bytes(attempt_id, 'stdout')
    assert json.loads(observations.input_bytes(attempt_id))['type'] == 'user'
    assert store.get_invocation(new_attempt['invocation_id'])['route']['execution_profile'] == 'compiled-fresh'
    print(json.dumps({'conversation_id': identity, 'attempt_id': attempt_id, 'state': new_attempt['state'], 'peer_requests': 1}))


@pytest.mark.oracle
def test_restore_lock_refusal_preserves_active_owner_status(tmp_path, monkeypatch):
    import fcntl
    manifest = {'fixture': 'lock-owner'}
    destination = tmp_path / 'restored'
    source = tmp_path / 'unused-source'
    source.mkdir()
    def entered(*_args, **_kwargs):
        pytest.fail('contender entered the active owner restore body')
    monkeypatch.setattr(boundary, '_restore_online', entered)
    digest = hashlib.sha256(canonical_bytes(manifest)).hexdigest()
    work = tmp_path / ('.restored.restore-' + digest + '.work')
    work.mkdir()
    status = canonical_bytes({'phase': 'copying', 'complete_files': 64})
    (work / 'status.json').write_bytes(status)
    descriptor = os.open(work / 'restore.lock', os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(BlockingIOError, match='another restore owns'):
            boundary.restore_online(source, destination, manifest)
        assert (work / 'status.json').read_bytes() == status
        assert not destination.exists()
    finally:
        os.close(descriptor)


@pytest.mark.oracle
def test_restored_startup_uses_local_evidence_after_source_relocation(lattice_env, tmp_path):
    attempt, _, expected, _ = provider(lattice_env)
    saved = snapshot.create_online_snapshot(lattice_env['config'].data_root, reason='independent-restore')
    destination = tmp_path / 'independent'
    snapshot.restore_snapshot(saved, destination)
    # Both original aliases now fail to resolve; all evidence remains retained.
    lattice_env['config'].data_root.rename(tmp_path / 'held-original-source')
    code = '''
import sys
from pathlib import Path
from lattice import LatticeStore,LatticeConfig
from lattice.observations import ObservationStore
store=LatticeStore(LatticeConfig(data_root=Path(sys.argv[1]),axisvi_root=None))
assert store.historical_restore['database_path'].is_file()
assert store.get_attempt(sys.argv[2])['state']=='orphaned'
assert ObservationStore(store).bytes(sys.argv[2],'stdout').hex()==sys.argv[3]
'''
    result = subprocess.run([sys.executable, '-c', code, str(destination), attempt['attempt_id'], expected['stdout'].hex()], capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.oracle
def test_real_restore_detaches_and_preserves_planted_evidence(lattice_env, tmp_path):
    env = lattice_env
    pa, _, expected_provider, _ = provider(env)
    ra, _, expected_run, _ = durable(env)
    conversation_id, _ = pending(env)
    with env['store']._connect() as db:
        requests = db.execute('SELECT round_id,request_json,request_sha256 FROM conversation_rounds').fetchall()
        original = [tuple(row) for row in requests]
    saved = snapshot.create_online_snapshot(env['config'].data_root, reason='restore-boundary')
    source_before = {p.relative_to(saved).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest() for p in saved.rglob('*') if p.is_file()}
    destination = tmp_path / 'restored'
    snapshot.restore_snapshot(saved, destination)
    store = restored_store(destination)
    assert store.get_attempt(pa['attempt_id'])['state'] == 'orphaned'
    assert store.get_run_attempt(ra['attempt_id'])['state'] == 'orphaned'
    assert store.get_run(ra['run_id'])['state'] == 'stopped'
    assert ObservationStore(store).bytes(pa['attempt_id'], 'stdout') == expected_provider['stdout']
    with store._connect() as db:
        assert [tuple(row) for row in db.execute('SELECT round_id,request_json,request_sha256 FROM conversation_rounds')] == original
        assert db.execute('SELECT state FROM conversation_rounds').fetchone()[0] == 'needs_attention'
        assert db.execute("SELECT count(*) FROM run_units WHERE state='running'").fetchone()[0] == 0
        refs = list(boundary.iter_receipt_references(db, destination / 'blobs'))
    assert len(refs) == 1
    from lattice.conversation_service import ConversationService
    preview = ConversationService(store).preview(conversation_id, policy='portable')
    assert 'Exact retained request λ' in json.dumps(preview, ensure_ascii=False)
    original_db = store.historical_restore['database_path']
    assert hashlib.sha256(original_db.read_bytes()).hexdigest() == snapshot.verify_snapshot(saved)['database']['sha256']
    assert snapshot.restore_snapshot(saved, destination)['generated_object'] == snapshot.verify_snapshot(saved)['generated_object']
    assert {p.relative_to(saved).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest() for p in saved.rglob('*') if p.is_file()} == source_before
    assert env['store'].get_attempt(pa['attempt_id'])['state'] == 'running'


@pytest.mark.oracle
def test_explicit_conversation_and_run_continuation_preserves_completed_units(lattice_env, tmp_path):
    from lattice.conversation_service import ConversationService
    from lattice.contracts import RunUnitResultV1
    from test_durable_runs import _start
    env = lattice_env
    conversation_id, _ = pending(env)
    service = ConversationService(env['store'])
    first = service.seal(conversation_id)
    attempt = env['store'].create_attempt(first['invocation_id'], 'completed-round', 'original-boot', 2**31)
    env['store'].mark_attempt_running(attempt['attempt_id'])
    from lattice.contracts import ContextBlockCreate
    response = env['store'].create_context_block(ContextBlockCreate(project_id=env['project']['project_id'], semantic_type='model-response', content='Completed round must never repeat', producing_invocation_id=first['invocation_id'], authority='fixture', evidence_level='planted'))
    # Normal successful terminal admission creates the real conversation checkpoint.
    env['store'].finish_successful_attempt(attempt['attempt_id'], response='Completed round must never repeat', artifacts=[], journal_path='fixture-completed', runtime_receipt={})
    cs = ConversationStore(env['store'])
    revision = cs.get(conversation_id)['revision']
    cs.send(conversation_id, ConversationSend(expected_revision=revision, idempotency_key='next-pending', prompt='Continue this exact unfinished request'))
    cs.steer(conversation_id, ConversationSteer(expected_revision=cs.get(conversation_id)['revision'], idempotency_key='keep-steering', content='Keep this operator correction'))
    ra, _, _, _ = durable(env)
    env['store'].finish_run_unit(ra['run_id'], ra['attempt_id'], 'one', RunUnitResultV1(state='completed', output_sha256=hashlib.sha256(b'completed-unit-one').hexdigest()))
    env['store'].start_run_unit(ra['run_id'], ra['attempt_id'], 'two')
    with env['store']._connect() as db:
        completed_round = tuple(db.execute("SELECT * FROM conversation_rounds WHERE state='completed'").fetchone())
        completed_unit = tuple(db.execute("SELECT * FROM run_units WHERE unit_key='one'").fetchone())
        corrections = [tuple(r) for r in db.execute('SELECT * FROM conversation_steering')]
    saved = snapshot.create_online_snapshot(env['config'].data_root, reason='explicit-continue')
    destination = tmp_path / 'continued'
    snapshot.restore_snapshot(saved, destination)
    store = restored_store(destination)
    fresh = ConversationService(store)
    preview = fresh.preview(conversation_id, policy='portable')
    assert preview['history']['completed_rounds'][0]['response'] == 'Completed round must never repeat'
    assert preview['request']['prompt'] == 'Continue this exact unfinished request'
    continued = fresh.seal(conversation_id, continuation=ConversationContinue(expected_revision=preview['revision'], idempotency_key='explicit-fresh-operator', expected_preview_sha256=preview['preview_sha256'], policy='portable'))
    assert continued['invocation_id'] != first['invocation_id']
    resumed = store.resume_run(ra['run_id'], _start('explicit-restored-run'))
    assert resumed['attempt_id'] != ra['attempt_id']
    with store._connect() as db:
        assert tuple(db.execute("SELECT * FROM conversation_rounds WHERE state='completed'").fetchone()) == completed_round
        assert tuple(db.execute("SELECT * FROM run_units WHERE unit_key='one'").fetchone()) == completed_unit
        assert db.execute("SELECT state FROM run_units WHERE unit_key='two'").fetchone()[0] == 'eligible'
        assert [tuple(r) for r in db.execute('SELECT * FROM conversation_steering')][0][:5] == corrections[0][:5]
    from lattice.native_recovery import eligibility
    assert not eligibility(store, store.get_invocation(first['invocation_id']))['eligible']


@pytest.mark.oracle
def test_detachment_omission_mutation_cannot_publish(lattice_env, tmp_path, monkeypatch):
    provider(lattice_env)
    saved = snapshot.create_online_snapshot(lattice_env['config'].data_root, reason='omitted-detachment')
    def omit_detachment(store, receipt, reference):
        with store.transaction() as connection:
            store._event(connection, project_id=None, event_type=boundary.EVENT, subject_type='historical-restore', subject_id=reference['artifact_id'], payload=reference)
    monkeypatch.setattr(boundary, '_detach', omit_detachment)
    destination = tmp_path / 'refused'
    with pytest.raises(OSError, match='detachment missing'):
        snapshot.restore_snapshot(saved, destination)
    assert not destination.exists()


@pytest.mark.oracle
def test_resume_reconciles_payload_instead_of_trusting_copied_marker(lattice_env, tmp_path, monkeypatch):
    provider(lattice_env)
    diagnostic = lattice_env['config'].data_root / 'acceptance' / 'unreferenced.bin'
    diagnostic.parent.mkdir(exist_ok=True)
    diagnostic.write_bytes(b'independent retained bytes')
    saved = snapshot.create_online_snapshot(lattice_env['config'].data_root, reason='copied-marker')
    destination = tmp_path / 'refused'
    detach = boundary._detach
    def interrupt(*args):
        raise InterruptedError('after copied checkpoint')
    monkeypatch.setattr(boundary, '_detach', interrupt)
    with pytest.raises(InterruptedError):
        snapshot.restore_snapshot(saved, destination)
    work = next(tmp_path.glob('.refused.restore-*.work'))
    (work / 'payload/acceptance/unreferenced.bin').write_bytes(b'corrupt copied checkpoint')
    monkeypatch.setattr(boundary, '_detach', detach)
    with pytest.raises(OSError, match='inventory'):
        snapshot.restore_snapshot(saved, destination)
    assert not destination.exists()


@pytest.mark.oracle
def test_restore_capture_restore_inherits_immutable_receipts(lattice_env, tmp_path):
    provider(lattice_env, empty=True)
    durable(lattice_env, empty=True)
    first = snapshot.create_online_snapshot(lattice_env['config'].data_root, reason='ancestry-first')
    one = tmp_path / 'one'
    snapshot.restore_snapshot(first, one)
    parent = boundary.check_boundary(one)['reference']
    # Capture active work created after the first restore as well as ancestry.
    second_env = {**lattice_env, 'config': LatticeConfig(data_root=one, axisvi_root=None), 'store': restored_store(one)}
    second_attempt, _, _, _ = durable(second_env, label='second-generation-active', empty=True)
    second = snapshot.create_online_snapshot(one, reason='ancestry-second')
    inherited = [row for row in rows(second) if row['kind'] == 'inherited-receipt']
    assert inherited == [{'kind': 'inherited-receipt', **parent}]
    two = tmp_path / 'two'
    snapshot.restore_snapshot(second, two)
    with restored_store(two)._connect() as db:
        refs = list(boundary.iter_receipt_references(db, two / 'blobs'))
    assert len(refs) == 2 and refs[0] == parent
    assert restored_store(two).get_run_attempt(second_attempt['attempt_id'])['state'] == 'orphaned'
    assert boundary.check_boundary(two)['body']['sources']['ancestors']['item_count'] == 1


@pytest.mark.oracle
@pytest.mark.parametrize('fault', ['pending', 'lease'])
def test_partial_detachment_mutation_cannot_publish(lattice_env, tmp_path, monkeypatch, fault):
    pa, _, _, _ = provider(lattice_env, empty=True)
    _, request = pending(lattice_env)
    saved = snapshot.create_online_snapshot(lattice_env['config'].data_root, reason='partial-detachment')
    detach = boundary._detach
    def omit_one(store, receipt, reference):
        detach(store, receipt, reference)
        with store.transaction() as connection:
            if fault == 'pending':
                connection.execute("UPDATE conversation_rounds SET state='queued' WHERE round_id=?", (request['round_id'],))
            else:
                connection.execute("UPDATE leases SET state='active' WHERE attempt_id=?", (pa['attempt_id'],))
    monkeypatch.setattr(boundary, '_detach', omit_one)
    destination = tmp_path / 'refused'
    with pytest.raises(OSError, match='detachment missing'):
        snapshot.restore_snapshot(saved, destination)
    assert not destination.exists()


@pytest.mark.oracle
@pytest.mark.parametrize('provider_state,run_state', [('leased', 'waiting'), ('running', 'stopping')])
def test_all_captured_active_states_are_detached(lattice_env, tmp_path, provider_state, run_state):
    pa, _, provider_bytes, _ = provider(lattice_env, empty=True)
    ra, _, _, _ = durable(lattice_env, empty=True)
    with lattice_env['store'].transaction() as connection:
        connection.execute('UPDATE attempts SET state=? WHERE attempt_id=?', (provider_state, pa['attempt_id']))
        connection.execute('UPDATE run_attempts SET state=? WHERE attempt_id=?', (run_state, ra['attempt_id']))
    saved = snapshot.create_online_snapshot(lattice_env['config'].data_root, reason='active-state-variants')
    destination = tmp_path / 'restored'
    snapshot.restore_snapshot(saved, destination)
    store = restored_store(destination)
    assert store.get_attempt(pa['attempt_id'])['state'] == 'orphaned'
    assert store.get_run_attempt(ra['attempt_id'])['state'] == 'orphaned'
    assert ObservationStore(store).bytes(pa['attempt_id'], 'stdout') == provider_bytes['stdout'] == b''


@pytest.mark.oracle
@pytest.mark.parametrize('fault', ['pointer', 'receipt', 'missing-cas', 'resurrect'])
def test_corrupt_rebound_or_missing_authority_refuses_before_startup(lattice_env, tmp_path, fault):
    pa, _, _, _ = provider(lattice_env)
    saved = snapshot.create_online_snapshot(lattice_env['config'].data_root, reason='restore-corrupt')
    destination = tmp_path / 'restored'
    snapshot.restore_snapshot(saved, destination)
    checked = boundary.check_boundary(destination)
    if fault == 'pointer':
        value = json.loads((destination / boundary.POINTER).read_text())
        value['artifact_id'] = 'artifact:00000000-0000-0000-0000-000000000000'
        (destination / boundary.POINTER).write_bytes(canonical_bytes(value))
    elif fault == 'receipt':
        path = boundary.blob_path(destination / 'blobs', checked['reference'])
        path.write_bytes(b'{}')
    elif fault == 'missing-cas':
        path = boundary.blob_path(destination / 'blobs', checked['body']['sources']['admissions'])
        path.rename(tmp_path / 'held-required-cas')
    else:
        store = boundary._restore_store(destination)
        with store.transaction() as db:
            db.execute("UPDATE attempts SET state='running' WHERE attempt_id=?", (pa['attempt_id'],))
    with pytest.raises(OSError):
        restored_store(destination)


@pytest.mark.oracle
@pytest.mark.parametrize('point', ['before-rename', 'after-rename'])
def test_publication_interruption_is_idempotent(lattice_env, tmp_path, monkeypatch, point):
    provider(lattice_env, empty=True)
    saved = snapshot.create_online_snapshot(lattice_env['config'].data_root, reason='restore-interrupt')
    destination = tmp_path / 'restored'
    rename = boundary.os.rename
    seen = []
    def interrupt(source, target, *args, **kwargs):
        if Path(target) == destination:
            seen.append(json.loads((Path(source) / boundary.POINTER).read_text()))
            if point == 'before-rename':
                raise InterruptedError('before publication')
            rename(source, target, *args, **kwargs)
            raise InterruptedError('after publication')
        return rename(source, target, *args, **kwargs)
    monkeypatch.setattr(boundary.os, 'rename', interrupt)
    with pytest.raises(InterruptedError):
        snapshot.restore_snapshot(saved, destination)
    monkeypatch.setattr(boundary.os, 'rename', rename)
    snapshot.restore_snapshot(saved, destination)
    assert boundary.check_boundary(destination)['reference'] == seen[0]
    assert len(list(destination.parent.glob('.restored.restore-*.work'))) == 1


@pytest.mark.oracle
def test_real_server_startup_in_fresh_process_keeps_original_workers_alive(lattice_env, tmp_path):
    pa, _, expected, _ = provider(lattice_env)
    ra, _, _, _ = durable(lattice_env)
    conversation_id, _ = pending(lattice_env)
    workers = [subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)']) for _ in range(2)]
    try:
        lattice_env['store'].record_event(project_id=lattice_env['project']['project_id'], event_type='fixture.original-workers', subject_type='attempt', subject_id=pa['attempt_id'], payload={'provider_pid': workers[0].pid, 'durable_pid': workers[1].pid})
        saved = snapshot.create_online_snapshot(lattice_env['config'].data_root, reason='startup-live')
        destination = tmp_path / 'restored'
        snapshot.restore_snapshot(saved, destination)
        code = '''
import json,sys
from pathlib import Path
from fastapi.testclient import TestClient
from lattice.server import create_app
from lattice.config import LatticeConfig
from lattice.store import LatticeStore
from lattice.observations import ObservationStore
from lattice.conversations import ConversationStore
config=LatticeConfig(data_root=Path(sys.argv[1]),axisvi_root=None)
with TestClient(create_app(config)) as client:
    response=client.get('/api/health')
    assert response.status_code==200,response.text
store=LatticeStore(config)
assert store.get_attempt(sys.argv[2])['state']=='orphaned'
assert store.get_run_attempt(sys.argv[3])['state']=='orphaned'
assert ObservationStore(store).bytes(sys.argv[2],'stdout').hex()==sys.argv[4]
assert ConversationStore(store).get(sys.argv[5])['pending']['state']=='needs_attention'
print(json.dumps({'startup':'passed','auto_dispatch':False,'raw_suffix_import':False}))
'''
        result = subprocess.run([sys.executable, '-c', code, str(destination), pa['attempt_id'], ra['attempt_id'], expected['stdout'].hex(), conversation_id], text=True, capture_output=True, timeout=40)
        assert result.returncode == 0, result.stdout + result.stderr
        assert all(worker.poll() is None for worker in workers)
    finally:
        for worker in workers:
            worker.terminate()
            worker.wait(timeout=5)


@pytest.mark.oracle
@pytest.mark.parametrize('version', [1, 2, 3, 4])
def test_legacy_restore_entry_paths_remain_readable(tmp_path, version):
    from test_snapshot_streaming import fixture
    source = tmp_path / 'legacy'
    fixture(source, version=version)
    destination = tmp_path / 'legacy-restored'
    snapshot.restore_snapshot(source, destination)
    with sqlite3.connect(destination / 'lattice.sqlite3') as connection:
        assert connection.execute('SELECT value FROM fixture').fetchone() == ('independent',)


@pytest.mark.oracle
def test_legacy_declared_wal_survives_materialization_and_restore(tmp_path):
    import shutil
    from test_snapshot_streaming import seal, oracle_row
    live = tmp_path / 'legacy-live.sqlite3'
    source = tmp_path / 'legacy'
    source.mkdir()
    connection = sqlite3.connect(live)
    try:
        connection.execute('PRAGMA journal_mode=WAL')
        connection.execute('CREATE TABLE fixture(value TEXT)')
        connection.commit()
        connection.execute('PRAGMA wal_checkpoint(TRUNCATE)')
        connection.execute("INSERT INTO fixture VALUES('only in declared WAL')")
        connection.commit()
        shutil.copyfile(live, source / 'lattice.sqlite3')
        shutil.copyfile(Path(str(live) + '-wal'), source / 'lattice.sqlite3-wal')
        manifest = seal(source, [oracle_row(p, source) for p in sorted(source.iterdir())], version=2)
    finally:
        connection.close()
    before = {p.name: p.read_bytes() for p in source.iterdir()}
    with snapshot.materialized_snapshot_database(source, manifest) as database:
        with sqlite3.connect(database) as database_connection:
            assert database_connection.execute('SELECT value FROM fixture').fetchone() == ('only in declared WAL',)
    destination = tmp_path / 'legacy-wal-restored'
    snapshot.restore_snapshot(source, destination)
    with sqlite3.connect(destination / 'lattice.sqlite3') as restored:
        assert restored.execute('SELECT value FROM fixture').fetchone() == ('only in declared WAL',)
    assert {p.name: p.read_bytes() for p in source.iterdir()} == before


@pytest.mark.oracle
@pytest.mark.parametrize('point', ['before', 'after'])
def test_abrupt_restore_death_and_fresh_operator_resume(lattice_env, tmp_path, point):
    provider(lattice_env, empty=True)
    saved = snapshot.create_online_snapshot(lattice_env['config'].data_root, reason='restore-death')
    destination = tmp_path / 'restored'
    code = '''
import os,sys
from pathlib import Path
from lattice import snapshot
rename=os.rename
destination=Path(sys.argv[2])
def interrupt(source,target,*args,**kwargs):
    if Path(target)==destination:
        if sys.argv[3]=='after': rename(source,target,*args,**kwargs)
        os._exit(71)
    return rename(source,target,*args,**kwargs)
os.rename=interrupt
snapshot.restore_snapshot(Path(sys.argv[1]),destination)
'''
    result = subprocess.run([sys.executable, '-c', code, str(saved), str(destination), point], capture_output=True, text=True, timeout=30)
    assert result.returncode == 71, result.stdout + result.stderr
    home = destination if point == 'after' else next(tmp_path.glob('.restored.restore-*.work')) / 'payload'
    retained = json.loads((home / boundary.POINTER).read_text())
    resume = '''
import sys
from pathlib import Path
from lattice import snapshot,LatticeStore,LatticeConfig
snapshot.restore_snapshot(Path(sys.argv[1]),Path(sys.argv[2]))
LatticeStore(LatticeConfig(data_root=Path(sys.argv[2]),axisvi_root=None))
'''
    resumed = subprocess.run([sys.executable, '-c', resume, str(saved), str(destination)], capture_output=True, text=True, timeout=30)
    assert resumed.returncode == 0, resumed.stdout + resumed.stderr
    assert boundary.check_boundary(destination)['reference'] == retained


@pytest.mark.asyncio
@pytest.mark.oracle
async def test_real_bound_durable_worker_remains_alive_through_restored_startup(lattice_env, tmp_path):
    from test_run_supervisor import _bound_fixture, _wait_until
    from lattice.run_supervisor import DurableRunSupervisor
    declaration, project_root, release = _bound_fixture(lattice_env, tmp_path, operation_key='restore-real-worker', behavior='normal')
    store = lattice_env['store']
    run = store.declare_run(declaration)
    store.admit_run(run['run_id'])
    supervisor = DurableRunSupervisor(store)
    await supervisor.start()
    attempt = await supervisor.execute(run['run_id'], 'restore-bound-active')
    try:
        await _wait_until(lambda: (project_root / 'reached-two').exists() and store.get_run_unit(run['run_id'], 'two')['state'] == 'running')
        with store._connect() as connection:
            unit_one = tuple(connection.execute("SELECT * FROM run_units WHERE unit_key='one'").fetchone())
        process = supervisor._executions[attempt['attempt_id']].process
        assert process.poll() is None
        saved = await asyncio.to_thread(snapshot.create_online_snapshot, lattice_env['config'].data_root, reason='live-bound-worker')
        destination = tmp_path / 'real-restored'
        await asyncio.to_thread(snapshot.restore_snapshot, saved, destination)
        code = '''
import sys
from pathlib import Path
from fastapi.testclient import TestClient
from lattice.server import create_app
from lattice import LatticeConfig
with TestClient(create_app(LatticeConfig(data_root=Path(sys.argv[1]),axisvi_root=None))) as client:
    assert client.get('/api/health').status_code==200
'''
        result = await asyncio.to_thread(subprocess.run, [sys.executable, '-c', code, str(destination)], capture_output=True, text=True, timeout=30)
        assert result.returncode == 0, result.stdout + result.stderr
        assert process.poll() is None
        restored = restored_store(destination)
        with restored._connect() as connection:
            assert tuple(connection.execute("SELECT * FROM run_units WHERE unit_key='one'").fetchone()) == unit_one
        assert restored.get_run_attempt(attempt['attempt_id'])['state'] == 'orphaned'
        assert store.get_run_attempt(attempt['attempt_id'])['state'] == 'running'
    finally:
        release.write_text('release original fixture\n')
        await supervisor.shutdown_for_restart()


@pytest.mark.oracle
@pytest.mark.asyncio
@pytest.mark.parametrize('declared', [True, False], ids=['declared', 'legacy-terminal'])
async def test_restored_terminal_queue_keeps_frontier_and_detached_authority(lattice_env, tmp_path, monkeypatch, declared):
    """Real capture/restore, continuing CAS index, and independent planted bytes.

    Qualification/head doubles deliberately permit native recovery downstream:
    historical membership must reject it even after indexing becomes complete.
    """
    import copy
    import threading
    import time
    from lattice.contracts import AttemptState, DraftCreate
    from lattice.execution.journal import create_run_journal
    from lattice.execution.checkpoint import bind_request
    from lattice.supervisor import ExecutionSupervisor
    from lattice.run_supervisor import DurableRunSupervisor
    from lattice import native_recovery

    env = lattice_env
    if declared:
        attempt, root, _, _ = provider(env, empty=True)
    else:
        draft = env['store'].create_draft(DraftCreate(project_id=env['project']['project_id'], role_session_id=env['session']['role_session_id'], prompt='legacy terminal frontier', route=env['route']))
        invocation = env['lattice'].seal(draft['draft_id'])
        attempt = env['store'].create_attempt(invocation['invocation_id'], 'legacy-terminal', 'old-boot', int(time.time()) + 100)
        journal = create_run_journal('codex', subject=invocation['invocation_id'], model='fixture', effort='high', timeout=5, runs_dir=env['config'].runs)
        bind_request(journal, prompt='legacy terminal frontier', response_format='json-schema', resume_strategy='codex')
        root = journal.root
        env['store'].record_event(project_id=env['project']['project_id'], event_type='attempt.journal', subject_type='attempt', subject_id=attempt['attempt_id'], payload={'path':str(root), 'request_ref':'lattice:blob/' + env['store'].blobs.put((root / 'request.json').read_bytes())})
    attempt_id = attempt['attempt_id']
    obs = ObservationStore(env['store'])
    admitted = b'{"type":"turn.started"}\n' * 260
    obs.append(attempt_id, 'stdout', admitted, index=False)
    expected = {'stdout':admitted}
    if declared:
        expected.update(stderr=b'\xffexact stderr\x00', stdin=b'exact attempted input', **{'sidecar:trace':b'\xfeexact sidecar\x00'})
        obs.append(attempt_id, 'stderr', expected['stderr'], index=False)
        obs.admit_input(attempt_id, 0, expected['stdin'])
        obs.append(attempt_id, 'sidecar:trace', expected['sidecar:trace'], source={'device':7, 'inode':42}, index=False)
    # This suffix exists before capture but has never been admitted. The later
    # suffix is written after restore: neither may cross the captured frontier.
    (root / 'stdout.log').write_bytes(admitted + b'{"type":"future-action-before-capture"}\n')
    native_claim = {'head_captured':True, 'eligible_evidence':True, 'session_id':'01234567-89ab-cdef-0123-456789abcdef', 'head_uuid':'captured-head', 'history_sha256':'a'*64, 'message_count':1}
    with env['store'].transaction() as db:
        db.execute('UPDATE attempts SET runtime_receipt_json=? WHERE attempt_id=?', (json.dumps({'conversation_native_boundary':native_claim}), attempt_id))
    if not declared:
        env['store'].finish_attempt(attempt_id, state=AttemptState.interrupted, failure_kind='operator_interruption', runtime_receipt={'conversation_native_boundary':native_claim})
    run_attempt, _, _, _ = durable(env, empty=True)
    saved = snapshot.create_online_snapshot(env['config'].data_root, reason='terminal-queue-composition')
    destination = tmp_path / 'queue-restored'
    snapshot.restore_snapshot(saved, destination)
    store = restored_store(destination)
    observations = ObservationStore(store)
    restored_root = destination / 'model-runs' / root.name
    (restored_root / 'stdout.log').write_bytes(admitted + b'{"type":"future-action-after-restore"}\n')

    head = {key:native_claim[key] for key in ('head_uuid','history_sha256','message_count')}
    binary = str(Path(sys.executable).resolve())
    monkeypatch.setattr(native_recovery.shutil, 'which', lambda _:binary)
    monkeypatch.setattr(native_recovery, '_claude_head', lambda *args:head)
    monkeypatch.setattr(native_recovery, '_check_indexed_evidence', lambda *args:None)
    monkeypatch.setattr(native_recovery, 'qualification', lambda *args:{'fixture':'permissive qualification gate'})
    monkeypatch.setattr(store, '_native_session_state', lambda *args:{'invocation_id':attempt['invocation_id']})
    def native_candidate():
        invocation = copy.deepcopy(store.get_invocation(attempt['invocation_id']))
        bound = invocation['attempts'][-1]['runtime_receipt']['conversation_native_boundary']
        bound.update(data_root=str(destination.resolve()), route_sha256=native_recovery.route_identity(invocation['route']), binary=binary, binary_sha256=hashlib.sha256(Path(binary).read_bytes()).hexdigest(), path=str(tmp_path / 'synthetic-native-head'))
        return invocation
    native_result = native_recovery.eligibility(store, native_candidate())
    assert not native_result['eligible'], native_result
    assert 'Historical restore' in native_result['reason']

    entered = threading.Event()
    release = threading.Event()
    reindex = ObservationStore.reindex_steps
    def held_index(observations, *args, **kwargs):
        entered.set()
        assert release.wait(10), 'test did not release index worker'
        return (yield from reindex(observations, *args, **kwargs))
    monkeypatch.setattr(ObservationStore, 'reindex_steps', held_index)
    def forbidden(*args, **kwargs):
        raise AssertionError('historical startup acquired original execution authority')
    monkeypatch.setattr('lattice.supervisor.invoke_subscription', forbidden)
    monkeypatch.setattr('lattice.run_supervisor.terminate_and_prove_process_dead', forbidden)
    monkeypatch.setattr('lattice.run_supervisor.terminate_process_group', forbidden)
    supervisor = ExecutionSupervisor(store)
    runs = DurableRunSupervisor(store)
    try:
        await supervisor.start()
        assert await asyncio.to_thread(entered.wait, 5), 'captured attempt was excluded from CAS indexing'
        assert observations.index_status(attempt_id)['state'] == 'pending'
        assert await runs.start() == {'adopted_attempt_ids':[], 'orphaned_attempt_ids':[], 'processes_proven_dead':[]}
        assert runs._inspect_terminal_projection(store.get_run_attempt(run_attempt['attempt_id']), repair=True)['status'] == 'historical-detached'
        release.set()
        await asyncio.wait_for(supervisor.wait_observation_idle(), 15)
        assert observations.index_status(attempt_id)['state'] == 'complete'
        # Even an explicit boot-import flag cannot promote captured raw tails.
        assert not await asyncio.to_thread(supervisor._index_terminal_attempt, attempt_id, import_legacy=True)
        for channel, exact in expected.items():
            actual = observations.input_bytes(attempt_id) if channel == 'stdin' else observations.bytes(attempt_id, channel)
            assert actual == exact
        with store._connect() as db:
            assert db.execute("SELECT count(*) FROM events WHERE subject_id=? AND event_type='attempt.observation'", (attempt_id,)).fetchone()[0] == 260
        native_result = native_recovery.eligibility(store, native_candidate())
        assert not native_result['eligible'], native_result
        assert 'Historical restore' in native_result['reason']
        assert not supervisor._tasks
        assert not supervisor.startup_recovery_failures
    finally:
        release.set()
        await supervisor.stop()
        await runs.shutdown_for_restart()
