"""Real portable sealing with a synthetic Claude transport and retained raw evidence."""
import json

import pytest

from lattice.contracts import AttemptState, ProviderRoute
from lattice.conversation_service import ConversationService
from lattice.execution.checkpoint import bind_request
from lattice.execution.journal import create_run_journal
from lattice.execution.provider_evidence import channel_declarations, initial_membership
from lattice.observations import ObservationStore
from test_conversation_recovery import attempt
from test_recoverable_conversations import admit, create, success
from test_recovery_input_projection import compiled, continuation, input_record


def json_line(message):
    return (json.dumps(message, ensure_ascii=False, separators=(',', ':')) + '\n').encode()


def stream_frame(delta):
    return {
        'type': 'stream_event', 'session_id': 'fixture-session', 'uuid': 'frame-identity',
        'parent_tool_use_id': None, 'api_message_id': 'message-identity',
        'event': {'type': 'content_block_delta', 'index': 0, 'delta': delta},
    }


def transport(lattice_env, tmp_path, *, stdout=b'', admitted_input=None, matching_receipt=True):
    route = ProviderRoute(provider='anthropic', harness='claude', model='claude-fable-5-2', effort='medium')
    env = {**lattice_env, 'route': route}
    store = env['store']
    conversations, identity = create(env)
    service = ConversationService(store)
    admit(env, conversations, identity, 1)
    prior = service.seal(identity)
    success(store, attempt(env, prior), 'First complete response remains admitted.')
    pending = admit(env, conversations, identity, 2)
    initial = service.seal(identity)
    active = attempt(env, initial)['attempt_id']
    prompt, _ = compiled(store, initial['invocation_id'])
    journal = create_run_journal('claude', subject=initial['invocation_id'], model=route.model,
                                 effort=route.effort, timeout=5, runs_dir=tmp_path/'journals')
    bind_request(journal, prompt=prompt.decode(), response_format='json-schema', resume_strategy='claude',
                 metadata={'evidence_channels': channel_declarations(journal.root, 'anthropic', {}, has_input=True)})
    store.record_event(project_id=env['project']['project_id'], event_type='attempt.journal',
                       subject_type='attempt', subject_id=active, payload={
                           'invocation_id': initial['invocation_id'], **initial_membership(journal.root, store.blobs)})
    wire = json_line({'type': 'user', 'message': {'role': 'user', 'content': prompt.decode()},
                      'parent_tool_use_id': None, 'session_id': ''})
    raw_input = wire if admitted_input is None else admitted_input(wire)
    observer = ObservationStore(store)
    observer.admit_input(active, 0, raw_input)
    if stdout:
        observer.append(active, 'stdout', stdout)
    digest = store.blobs.put(stdout if matching_receipt else stdout + b'Unmatched tail')
    store.finish_attempt(active, state=AttemptState.failed, failure_kind='timeout', runtime_receipt={
        'driver': 'claude', 'files': {'stdout.log': {
            'sha256': digest, 'byte_count': len(stdout), 'ref': f'lattice:blob/{digest}'}}})
    return store, service, identity, pending, active, raw_input


@pytest.mark.oracle
@pytest.mark.parametrize('wrapped', [True, False])
def test_claude_sealed_input_reference_requires_exact_native_frame(lattice_env, tmp_path, wrapped):
    changed = None if wrapped else lambda line: line.replace(b'"session_id":""', b'"session_id":"future"')
    store, service, identity, _, active, wire = transport(lattice_env, tmp_path, admitted_input=changed)
    preview = service.preview(identity, policy='portable')
    record = input_record(preview, active)
    assert ObservationStore(store).input_bytes(active) == wire
    if wrapped:
        source, = preview['input_projections']
        assert source['sha256'] == record['sha256']
        assert store.blobs.get(source['source']['ref'].split('/')[-1]).decode() == json.loads(wire)['message']['content']
        assert 'content' not in record
    else:
        assert not preview.get('input_projections')
        assert record['content'].encode() == wire


@pytest.mark.oracle
@pytest.mark.parametrize('matching_receipt', [True, False])
def test_claude_retry_keeps_meaningful_output_and_bounds_transport_noise(lattice_env, tmp_path, matching_receipt):
    partial = json_line(stream_frame({'type': 'text_delta', 'text': 'An exposed partial answer.'}))
    unfamiliar = json_line(stream_frame({'type': 'signature_delta', 'signature': 'new', 'future_field': 'retain'}))
    unknown_tail = b'{"incomplete_tail":'
    native_signature = 'transport-signature-' * 5000
    signature = json_line(stream_frame({'type': 'signature_delta', 'signature': native_signature}))
    reported_thinking = json_line({'type': 'system', 'subtype': 'thinking_tokens', 'session_id': 'fixture-session',
                                  'uuid': 'frame-identity', 'estimated_tokens': 60000, 'estimated_tokens_delta': 100})
    assistant = json_line({'type': 'assistant', 'message': {'role': 'assistant', 'content': [
        {'type': 'thinking', 'thinking': '', 'signature': native_signature},
        {'type': 'text', 'text': 'A complete-looking block still needs its terminal receipt.'}], 'usage': {'output_tokens': 60000}}})
    stdout = signature + reported_thinking * 500 + partial + assistant + unfamiliar + unknown_tail
    store, service, identity, pending, active, _ = transport(lattice_env, tmp_path, stdout=stdout,
                                                              matching_receipt=matching_receipt)
    preview = service.preview(identity, policy='portable')
    record = next(item for item in preview['history']['unfinished_observations'] if item['channel'] == 'stdout')
    assert ObservationStore(store).bytes(active, 'stdout') == stdout
    if not matching_receipt:
        assert record['content'].encode() == stdout
        assert not preview.get('output_projections')
        return
    assert len(record['content']) < len(stdout) // 10
    assert partial in record['content'].encode()
    assert unfamiliar in record['content'].encode()
    assert record['content'].encode().endswith(unknown_tail)
    assert 'A complete-looking block' in record['content']
    assert 'output_tokens' in record['content']
    output, = preview['output_projections']
    assert store.blobs.get(output['source']['ref'].split('/')[-1]) == stdout
    assert preview['history']['completed_rounds'][0]['response'] == 'First complete response remains admitted.'
    sealed = service.seal(identity, continuation=continuation(preview, 'recover-claude-output', policy='portable'))
    raw, manifest = compiled(store, sealed['invocation_id'])
    assert sealed['round_id'] == pending['round_id']
    assert b'An exposed partial answer.' in raw
    assert native_signature.encode() not in raw
    history_segment = next(row for row in manifest['segments'] if row['semantic_type'] == 'conversation-history')
    with store._connect() as conn:
        transformation, = conn.execute('SELECT transformation_json FROM context_blocks WHERE block_id=?',
                                       (history_segment['block_id'],)).fetchone()
    assert json.loads(transformation)['output_projections'] == [output]
