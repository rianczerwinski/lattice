"""Observed Muse 1.3 MSP shapes with synthetic values, never personal exports."""
import json

import pytest

from lattice import LatticeStore
from lattice.contracts import AttemptState, ProviderRoute
from lattice.execution import create_run_journal, bind_request
from lattice.execution.provider_evidence import channel_declarations, initial_membership
from lattice.observations import ObservationStore, normalize
from test_recoverable_conversations import create, admit, execute


def frame(kind, **changes):
    payload = {'command_id': 'command-one', 'run_stream': {'kind': 'run', 'id': 'command-one'}}
    if kind == 'run.model.configured':
        payload.update(kind='run_model_configured', provider_id='meta', profile_id='native-profile',
            model_id='muse-spark-1.3-contributor', display_label='Muse', source='startup')
    elif kind == 'tool.result':
        payload.update(kind='tool_result', call_id='call-one', text='Source café',
            correlation_facts={'tool_name': 'web_search', 'outcome': 'success'})
    elif kind == 'run.output.delta':
        payload.update(kind='run_output_delta', text='Useful partial text.')
    else:
        payload.update(kind='run_terminal', terminal='completed', text='An ordinary answer.', reason=None)
    payload.update(changes)
    return dict(schema_version=1, id='native-event-one', stream={'kind': 'session', 'id': 'session-one'},
        sequence=1, recorded_at=1, record_type='status' if kind == 'run.output.delta' else 'event',
        durability='ephemeral' if kind == 'run.output.delta' else 'durable', causation_id='command-one',
        payload_type=kind, payload_schema_version=1, payload=payload)


def wire(message):
    return (json.dumps(message, ensure_ascii=False) + '\n').encode()


@pytest.mark.oracle
def test_muse_model_and_successful_tool_result_are_provider_facts():
    assert normalize(frame('run.model.configured')) == [
        {'kind': 'model', 'model': 'muse-spark-1.3-contributor', 'provider': 'meta'}]
    assert normalize(frame('tool.result')) == [
        {'kind': 'tool-result', 'id': 'call-one', 'name': 'web_search', 'result': 'Source café', 'is_error': False}]


@pytest.mark.oracle
def test_model_authored_json_is_text_and_never_a_tool_or_usage_record():
    text = json.dumps(frame('tool.result'))
    assert normalize(frame('run.output.delta', text=text)) == [
        {'kind': 'message', 'role': 'assistant', 'text': text, 'partial': True}]
    assert normalize(frame('run.terminal.completed', text='{"tokens": 0, "is_error": true}')) == [
        {'kind': 'terminal', 'success': True}]


@pytest.mark.oracle
@pytest.mark.parametrize('fault', ['version', 'boolean-version', 'extra-header', 'command', 'run',
    'payload-kind', 'unknown-outcome', 'extra-result', 'non-text', 'native-status'])
def test_unfamiliar_or_misbound_envelopes_remain_unknown_without_failing_response(fault):
    value = frame('tool.result')
    if fault == 'version': value['payload_schema_version'] = 2
    elif fault == 'boolean-version': value['schema_version'] = True
    elif fault == 'extra-header': value['future_effect'] = {'unresolved': True}
    elif fault == 'command': value['causation_id'] = 'other-command'
    elif fault == 'run': value['payload']['run_stream']['id'] = 'other-command'
    elif fault == 'payload-kind': value['payload']['kind'] = 'turn_input_user'
    elif fault == 'unknown-outcome': value['payload']['correlation_facts']['outcome'] = 'unclassified'
    elif fault == 'extra-result': value['payload']['unresolved_effect'] = True
    elif fault == 'non-text': value['payload']['text'] = {'unsupported': True}
    else: value['record_type'] = 'status'
    assert normalize(value) == []


def prepared(env, tmp_path, *, opaque=False):
    env = {**env, 'route': ProviderRoute(provider='meta', harness='muse', model='muse-spark-1.3-contributor')}
    cs, cid = create(env)
    submitted = admit(env, cs, cid, 1)
    attempt = execute(env, cs, submitted['round_id'], 'request 1')
    journal = create_run_journal('muse', subject=attempt['invocation_id'], model=env['route'].model,
        effort='high', timeout=10, runs_dir=tmp_path/'runs')
    channels = channel_declarations(journal.root, 'meta', {}, has_input=False)
    assert channels['stdout']['parser'] == 'provider-jsonl'
    if opaque:
        # Retain an earlier publisher's exact declaration, not a rewritten row.
        channels['stdout']['parser'] = 'opaque'
    bind_request(journal, prompt='Synthetic request.', response_format='json-schema', resume_strategy='muse',
        metadata={'evidence_channels': channels})
    membership = initial_membership(journal.root, env['store'].blobs)
    env['store'].record_event(project_id=env['project']['project_id'], event_type='attempt.journal',
        subject_type='attempt', subject_id=attempt['attempt_id'],
        payload={'invocation_id': attempt['invocation_id'], **membership})
    return attempt['attempt_id'], journal


def indexed(store, aid):
    with store._connect() as conn:
        return [json.loads(row[0]) for row in conn.execute("SELECT payload_json FROM events "
            "WHERE subject_type='attempt' AND subject_id=? AND event_type='attempt.observation' ORDER BY seq", (aid,))]


@pytest.mark.oracle
def test_muse_tool_fact_survives_split_utf8_timeout_and_replacement(lattice_env, tmp_path):
    env = lattice_env
    aid, journal = prepared(env, tmp_path)
    model = wire(frame('run.model.configured'))
    tool = wire(frame('tool.result'))
    raw = model + tool
    cut = raw.index('é'.encode()) + 1
    journal.stdout.write_bytes(raw[:cut])
    observations = ObservationStore(env['store'])
    observations.append(aid, 'stdout', raw[:cut])
    assert [r for item in indexed(env['store'], aid) for r in item['records']] == [
        {'kind': 'model', 'model': 'muse-spark-1.3-contributor', 'provider': 'meta'}]
    replacement = LatticeStore(env['config'])
    with journal.stdout.open('ab') as handle:
        handle.write(raw[cut:])
    ObservationStore(replacement).append(aid, 'stdout', raw[cut:])
    replacement.finish_attempt(aid, state=AttemptState.failed, failure_kind='timeout',
        error_text='Planted timeout after a completed native tool result.', journal_path=str(journal.root))
    ObservationStore(replacement).reindex(aid, 'stdout')
    items = indexed(replacement, aid)
    records = [r for item in items for r in item['records']]
    assert [r['kind'] for r in records] == ['model', 'tool-result']
    assert records[-1]['name'] == 'web_search' and records[-1]['result'] == 'Source café'
    assert replacement.blobs.get(items[-1]['sha256']) == tool
    assert replacement.get_attempt(aid)['state'] == 'failed'
    ObservationStore(replacement).reindex(aid, 'stdout')
    assert indexed(replacement, aid) == items
    with replacement._connect() as conn:
        chunks = [json.loads(r[0]) for r in conn.execute("SELECT payload_json FROM events WHERE subject_id=? "
            "AND event_type='attempt.chunk' ORDER BY seq", (aid,))]
    assert b''.join(replacement.blobs.get(c['sha256']) for c in chunks) == raw


@pytest.mark.oracle
def test_earlier_opaque_declaration_stays_opaque_with_raw_bytes_preserved(lattice_env, tmp_path):
    env = lattice_env
    aid, journal = prepared(env, tmp_path, opaque=True)
    raw = wire(frame('tool.result'))
    journal.stdout.write_bytes(raw)
    observations = ObservationStore(env['store'])
    observations.append(aid, 'stdout', raw)
    observations.reindex(aid, 'stdout')
    assert indexed(env['store'], aid) == []
    with env['store']._connect() as conn:
        chunk = json.loads(conn.execute("SELECT payload_json FROM events WHERE subject_id=? "
            "AND event_type='attempt.chunk'", (aid,)).fetchone()[0])
    assert env['store'].blobs.get(chunk['sha256']) == raw
