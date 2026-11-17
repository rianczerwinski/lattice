"""Addressable input evidence without recursive prompt retransmission.

Only the provider is synthetic. Conversation sealing, membership, observations,
effect reconstruction, checkpoints and compiled bytes use the real store.
"""
import base64
import hashlib
import json

import pytest

from lattice import LatticeStore
from lattice.canonical import canonical_bytes, sha256_json
from lattice.contracts import AttemptState
from lattice.conversation_contracts import ConversationContinue
from lattice.conversation_service import ConversationService
from lattice.execution.checkpoint import bind_request
from lattice.execution.journal import create_run_journal
from lattice.execution.provider_evidence import channel_declarations, initial_membership
from lattice.observations import ObservationStore
from lattice.store import LatticeConflict
from test_conversation_recovery import attempt
from test_recoverable_conversations import create, admit, success


def compiled(store, invocation_id):
    # Independent SQL/blob inspection, without _history(), preview or compositor.
    with store._connect() as conn:
        row = conn.execute('SELECT manifest_json,compiled_prompt_sha256 FROM invocations WHERE invocation_id=?', (invocation_id,)).fetchone()
    manifest = json.loads(row['manifest_json'])
    raw = store.blobs.get(row['compiled_prompt_sha256'])
    assert hashlib.sha256(raw).hexdigest() == row['compiled_prompt_sha256']
    assert manifest['compilation']['compiled_prompt_ref'] == 'lattice:blob/' + row['compiled_prompt_sha256']
    return raw, manifest


def fake_provider(env, receipt, tmp_path, *, stdin=None, stdout=b''):
    active = attempt(env, receipt)
    store = env['store']
    prompt, _ = compiled(store, receipt['invocation_id'])
    journal = create_run_journal('codex', subject=active['invocation_id'], model='fixture', effort='high', timeout=5, runs_dir=tmp_path/'journals')
    bind_request(journal, prompt=prompt.decode(), response_format='json-schema', resume_strategy='codex', metadata={'evidence_channels':channel_declarations(journal.root, 'openai', {}, has_input=True)})
    membership = initial_membership(journal.root, store.blobs)
    store.record_event(project_id=env['project']['project_id'], event_type='attempt.journal', subject_type='attempt', subject_id=active['attempt_id'], payload={'invocation_id':active['invocation_id'], **membership})
    observations = ObservationStore(store)
    raw = prompt if stdin is None else stdin
    # Multiple admission chunks still constitute one full stream.
    midpoint = len(raw)//2
    observations.admit_input(active['attempt_id'], 0, raw[:midpoint])
    observations.admit_input(active['attempt_id'], midpoint, raw[midpoint:])
    if stdout:
        observations.append(active['attempt_id'], 'stdout', stdout)
    store.finish_attempt(active['attempt_id'], state=AttemptState.interrupted, failure_kind='operator_interruption')
    return active, raw


def continuation(preview, key, **options):
    return ConversationContinue(expected_revision=preview['revision'], expected_preview_sha256=preview['preview_sha256'], idempotency_key=key,
        confirmed_reason_sha256s=[r['reason_sha256'] for r in preview['required_confirmations']], **options)


def input_record(preview, attempt_id):
    matches = [o for o in preview['history']['unfinished_observations'] if o['attempt_id']==attempt_id and o['channel']=='stdin']
    assert len(matches) == 1, 'novel input was discarded'
    return matches[0]


def history_from_prompt(raw):
    records = [json.loads(line) for line in raw.decode().split('LATTICE-CONVERSATION-SEGMENTS\n', 1)[1].splitlines()]
    return json.loads(next(r['content'] for r in records if r['label']=='Retained conversation history'))


@pytest.mark.oracle
def test_three_interrupted_continuations_resolve_inputs_without_recursive_growth(lattice_env, tmp_path):
    env = {**lattice_env, 'route':lattice_env['route'].model_copy(update={'execution_profile':'workspace-agent', 'workspace':str(tmp_path), 'tools':['shell'], 'sandbox':'workspace-write'})}
    store = env['store']; cs, identity = create(env); service = ConversationService(store)
    admit(env, cs, identity, 1)
    first = service.seal(identity); success(store, attempt(env, first), 'durable violet checkpoint')
    with store._connect() as conn:
        checkpoint = [tuple(r) for r in conn.execute('SELECT * FROM conversation_checkpoints')]
        completed_request = tuple(conn.execute('SELECT request_json,request_sha256 FROM conversation_rounds WHERE ordinal=1').fetchone())
    pending = admit(env, cs, identity, 2)
    receipt = service.seal(identity)
    inputs = {}; outputs = {}; dispositions = []; sizes = []
    for ordinal in range(4):
        sent, manifest = compiled(store, receipt['invocation_id'])
        sizes.append(len(sent))
        assert sent.count(b'LATTICE-CONVERSATION/10') == 1, 'recursive compiled input was retransmitted'
        sent_history = history_from_prompt(sent)
        assert sent_history['completed_rounds'][0]['response'] == 'durable violet checkpoint'
        assert sent_history['completed_rounds'][0]['checkpoint_id'] == checkpoint[0][0]
        output = json.dumps({'type':'item.started', 'item':{'id':f'effect-{ordinal}', 'type':'command_execution', 'command':f'planted write {ordinal}'}}).encode()+b'\n'
        active, raw = fake_provider(env, receipt, tmp_path, stdout=output)
        inputs[active['attempt_id']] = (raw, receipt['invocation_id'], manifest)
        outputs[active['attempt_id']] = output
        # A replacement operator reloads from persisted evidence every round.
        store = LatticeStore(env['config']); env = {**env, 'store':store}
        service = ConversationService(store)
        preview = service.preview(identity)
        assert len(preview.get('input_projections', [])) == ordinal+1, 'compiled input was not replaced by an addressable reference'
        assert any(b['code']=='uncertain_mutating_effect' for b in preview['blockers'])
        assert len(preview['history']['uncertain_effects']) == ordinal+1
        for attempt_id, (expected, invocation_id, prior_manifest) in inputs.items():
            record = input_record(preview, attempt_id)
            assert 'content' not in record and 'encoding' not in record, 'compiled stdin was inlined'
            reference = record['content_reference']
            assert reference['kind'] == 'compiled-prompt-input-reference-v1'
            assert reference['invocation_id'] == invocation_id
            assert reference['manifest_sha256'] == prior_manifest['manifest_sha256']
            digest = hashlib.sha256(expected).hexdigest()
            assert record['observation_id'] == f'{attempt_id}:stdin:{digest}'
            assert record['sha256'] == digest and record['byte_count'] == len(expected)
            assert reference['ref'] == 'lattice:blob/' + digest
            assert store.blobs.get(reference['ref'].split('/')[-1]) == expected
            assert ObservationStore(store).input_bytes(attempt_id) == expected
            assert (record['role'], record['delivery'], record['replay'], record['acceptance']) == ('transport-input','unresolved','never','local-attempted-delivery')
            assert next(o for o in preview['history']['unfinished_observations'] if o['attempt_id']==attempt_id and o['channel']=='stdout')['content'].encode() == outputs[attempt_id]
        dispositions = [{'attempt_id':e['attempt_id'], 'tool_id':e['tool_id'], 'disposition':'do_not_repeat', 'evidence':'Planted operator inspection retained.'} for e in preview['history']['uncertain_effects']]
        preview = service.preview(identity, effect_dispositions=dispositions)
        assert not preview['blockers']
        if ordinal == 3:
            break
        request = continuation(preview, f'bounded-continuation-{ordinal}', effect_dispositions=dispositions)
        receipt = service.seal(identity, continuation=request)
        assert service.seal(identity, continuation=request) == receipt
        transmitted, _ = compiled(store, receipt['invocation_id'])
        observed = history_from_prompt(transmitted)
        assert observed == preview['history']
        # No historical prompt-sized term: only newly retained evidence,
        # reference metadata and dispositions can increase the outbound input.
        incremental = len(canonical_bytes(preview['input_projections'][-1])) + len(output) + len(canonical_bytes(dispositions))
        assert len(transmitted) - len(sent) <= 2*incremental + 4096, 'input growth exceeded new evidence and reference metadata'
        with store._connect() as conn:
            recovery = json.loads(conn.execute('SELECT recovery_json FROM conversation_executions WHERE invocation_id=?', (receipt['invocation_id'],)).fetchone()[0])
        assert recovery['input_projections'] == preview['input_projections']
        assert recovery['generated_object']['schema']['version'] == 2
        assert recovery['preview_sha256'] == preview['preview_sha256']
        assert recovery['effect_dispositions'] == dispositions
        history_segment = next(s for s in store.get_invocation(receipt['invocation_id'])['manifest']['segments'] if s['semantic_type']=='conversation-history')
        block = store.get_block(history_segment['block_id'])
        assert block['evidence_level'] == 'source-bound-history-projection'
        assert json.loads(block['transformation_json'])['kind'] == 'input-referenced-conversation-history-v1'
        assert json.loads(block['transformation_json'])['input_projections'] == preview['input_projections']
    with store._connect() as conn:
        assert [tuple(r) for r in conn.execute('SELECT * FROM conversation_checkpoints')] == checkpoint
        assert tuple(conn.execute('SELECT request_json,request_sha256 FROM conversation_rounds WHERE ordinal=1').fetchone()) == completed_request
        assert conn.execute('SELECT COUNT(*) FROM conversation_executions WHERE round_id=?', (pending['round_id'],)).fetchone()[0] == 4
    assert len(sizes) == 4 and max(sizes) < sizes[0] + 30000


@pytest.mark.oracle
@pytest.mark.parametrize('form', ['novel','partial','wrapped','later','binary'])
def test_nonidentical_stdin_remains_inline_and_addressable(lattice_env, tmp_path, form):
    env = lattice_env; cs, identity = create(env); admit(env, cs, identity, 1)
    service = ConversationService(env['store']); receipt = service.seal(identity)
    prompt, _ = compiled(env['store'], receipt['invocation_id'])
    raw = {'novel':b'novel interactive input', 'partial':prompt[:-1], 'wrapped':b'{"wire":'+json.dumps(prompt.decode()).encode()+b'}',
           'later':prompt+b'\nlater interactive input', 'binary':b'\x00\xffnovel binary input'}[form]
    active, _ = fake_provider(env, receipt, tmp_path, stdin=raw)
    preview = service.preview(identity)
    record = input_record(preview, active['attempt_id'])
    assert 'content_reference' not in record, 'nonidentical input was replaced by a reference'
    decoded = record['content'].encode() if record['encoding']=='utf-8' else base64.b64decode(record['content'])
    assert decoded == raw, 'novel input was discarded'
    assert ObservationStore(env['store']).input_bytes(active['attempt_id']) == raw
    assert not preview.get('input_projections')
    recovered = service.seal(identity, continuation=continuation(preview, 'keep-'+form))
    actual = history_from_prompt(compiled(env['store'], recovered['invocation_id'])[0])
    assert actual['unfinished_observations'] == preview['history']['unfinished_observations']


@pytest.mark.oracle
def test_input_selection_and_preview_binding_preserve_raw_evidence(lattice_env, tmp_path):
    env=lattice_env; cs,identity=create(env); admit(env,cs,identity,1)
    service=ConversationService(env['store']); receipt=service.seal(identity)
    active,raw=fake_provider(env,receipt,tmp_path)
    full=service.preview(identity)
    record=input_record(full,active['attempt_id'])
    selection={'omitted_observation_ids':[record['observation_id']], 'reason':'Keep the evidence but omit the input reference for this continuation.'}
    selected=service.preview(identity,context_selection=selection)
    assert not selected['history']['unfinished_observations'] and not selected.get('input_projections')
    assert selected['preview_sha256'] != full['preview_sha256']
    stale=continuation(full,'stale-selection',context_selection=selection)
    with pytest.raises(LatticeConflict,match='preview changed'):
        service.seal(identity,continuation=stale)
    request=continuation(selected,'selected-reference',context_selection=selection)
    sealed=service.seal(identity,continuation=request)
    assert service.seal(identity,continuation=request)==sealed
    assert ObservationStore(env['store']).input_bytes(active['attempt_id'])==raw
    assert env['store'].blobs.get(record['content_reference']['ref'].split('/')[-1])==raw
    assert history_from_prompt(compiled(env['store'],sealed['invocation_id'])[0])['unfinished_observations']==[]


@pytest.mark.oracle
def test_projection_source_and_content_are_preview_hash_bound(lattice_env,tmp_path):
    env=lattice_env;cs,identity=create(env);admit(env,cs,identity,1)
    service=ConversationService(env['store']);receipt=service.seal(identity)
    active,raw=fake_provider(env,receipt,tmp_path)
    preview=service.preview(identity)
    material={k:v for k,v in preview.items() if k!='preview_sha256'}
    assert sha256_json(material)==preview['preview_sha256']
    projection=preview['input_projections'][0]
    record=input_record(preview,active['attempt_id'])
    assert sha256_json(record)==projection['projected_sha256']
    assert {'ref':projection['source']['ref'],'revision':None,'sha256':hashlib.sha256(raw).hexdigest()} in preview['sources']
    material['input_projections'][0]['source']['ref']='lattice:blob/'+'0'*64
    assert sha256_json(material)!=preview['preview_sha256']
