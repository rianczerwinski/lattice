"""Planted protocol/effect oracles; no commands or provider calls execute."""
import copy
import hashlib
import json
from pathlib import Path

import pytest

from lattice.contracts import AttemptState
from lattice.conversation_service import ConversationService
from lattice.observations import ObservationStore, normalize
from test_provider_evidence import prepared


SAMPLES = json.loads((Path(__file__).parent / 'fixtures/claude-metadata17.json').read_text())


def frames():
    return [copy.deepcopy(SAMPLES[name]) for name in ('task_started', 'tool_progress', 'task_notification')]


def request(*, partial=False, name='Bash'):
    block = {'type':'tool_use', 'id':'action-one', 'name':name, 'input':{} if partial else {'command':'planted; never executed'}}
    return {'type':'stream_event', 'event':{'type':'content_block_start', 'index':0, 'content_block':block}} if partial else {'type':'assistant', 'message':{'content':[block]}}


def result(*, error=False):
    return {'type':'user', 'message':{'content':[{'type':'tool_result', 'tool_use_id':'action-one', 'is_error':error, 'content':'planted result'}]}}


def preview(env, tmp_path, messages, *, suffix=b'', other_messages=None, index=False):
    identity, attempt, _, _ = prepared(env, tmp_path, mutating=True, sidecar=other_messages is not None, sidecar_parser='provider-jsonl')
    observations = ObservationStore(env['store'])
    raw = b''.join(json.dumps(m).encode() + b'\n' for m in messages) + suffix
    observations.append(attempt, 'stdout', raw, index=index)
    if other_messages is not None:
        other_raw = b''.join(json.dumps(m).encode() + b'\n' for m in other_messages)
        observations.append(attempt, 'sidecar:native', other_raw, source={'device':1,'inode':1}, index=False)
    env['store'].finish_attempt(attempt, state=AttemptState.failed, failure_kind='timeout')
    value = ConversationService(env['store']).preview(identity)
    assert observations.bytes(attempt, 'stdout') == raw
    retained = next(o for o in value['history']['unfinished_observations'] if o['channel']=='stdout')
    assert retained['content'].encode() == raw
    assert retained['sha256'] == hashlib.sha256(raw).hexdigest()
    return value


@pytest.mark.regression
@pytest.mark.parametrize('name', list(SAMPLES))
def test_observed_metadata_shapes_are_lifecycle_not_tool_results(name):
    message = SAMPLES[name]
    assert normalize(message) == [{'kind':'lifecycle','detail':message}]


@pytest.mark.oracle
@pytest.mark.parametrize('name', list(SAMPLES))
def test_added_action_payload_is_not_hidden_by_metadata_name(name):
    message = {**SAMPLES[name], 'command':'unaccounted mutation'}
    assert normalize(message) == []


@pytest.mark.oracle
@pytest.mark.parametrize('name,updates', [
    ('thinking_tokens', {'estimated_tokens':True}),
    ('thinking_tokens', {'estimated_tokens_delta':{}}),
    ('task_started', {'is_backgrounded':True}),
    ('task_started', {'task_type':'local_agent'}),
    ('task_notification', {'status':'future_success'}),
    ('tool_progress', {'heartbeat':False}),
    ('tool_progress', {'parent_tool_use_id':None}),
    ('vcs_state_changed', {'kind':'future_action'}),
    ('vcs_state_changed', {'cwd':{}}),
])
def test_malformed_future_and_child_variants_stay_unknown(name, updates):
    assert normalize({**SAMPLES[name], **updates}) == []


@pytest.mark.oracle
@pytest.mark.parametrize('index', [False, True])
def test_reported_population_leaves_only_genuine_partial_Bash(lattice_env, tmp_path, index):
    messages = [{**SAMPLES['thinking_tokens'], 'uuid':f'thinking-{i}'} for i in range(311)]
    for i in range(9):
        action = f'action-{i}'
        one = [request(partial=True), request(), *frames(), result()]
        if i >= 2:
            one = [m for m in one if m['type']!='tool_progress']
        one = json.loads(json.dumps(one).replace('action-one', action).replace('task-one', f'task-{i}').replace('run-one', f'run-{i}'))
        messages.extend(one)
    messages.extend([{**SAMPLES['vcs_state_changed'], 'uuid':f'vcs-{i}'} for i in range(2)])
    partial = request(partial=True)
    partial['event']['content_block']['id']='genuine-incomplete'
    messages.append(partial)
    value = preview(lattice_env, tmp_path, messages, index=index)
    effects = value['history']['uncertain_effects']
    assert len(effects) == 1
    assert effects[0]['request']['id'] == 'genuine-incomplete'
    assert effects[0]['request']['name'] == 'Bash'
    assert effects[0]['request']['partial'] is True
    assert any(b['code']=='uncertain_mutating_effect' for b in value['blockers'])


@pytest.mark.oracle
@pytest.mark.parametrize('fault', ['missing-request', 'missing-result', 'partial-request', 'failed-result', 'missing-start', 'wrong-reference', 'wrong-task', 'child', 'duplicate-action', 'wrong-tool', 'other-channel'])
def test_task_reports_never_discharge_missing_or_failed_actions(lattice_env, tmp_path, fault):
    metadata = frames()
    req, res = request(), result()
    messages = [req, *metadata, res]
    other = None
    if fault=='missing-request': messages = [*metadata, res]
    elif fault=='missing-result': messages = [req, *metadata]
    elif fault=='partial-request': messages = [request(partial=True), *metadata, res]
    elif fault=='failed-result': messages = [req, *metadata, result(error=True)]
    elif fault=='missing-start': messages = [req, *metadata[1:], res]
    elif fault=='wrong-reference':
        metadata[2]['tool_use_id']='missing-action'
    elif fault=='wrong-task': metadata[2]['task_id']='different-task'
    elif fault=='child': metadata[0]['is_backgrounded']=True
    elif fault=='duplicate-action': messages += [request(), result()]
    elif fault=='wrong-tool': messages[0] = request(name='Agent')
    elif fault=='other-channel':
        messages = [req, *metadata]; other = [res]
    value = preview(lattice_env, tmp_path, messages, other_messages=other)
    assert value['history']['uncertain_effects'], fault
    assert any(b['code']=='uncertain_mutating_effect' for b in value['blockers'])


@pytest.mark.oracle
@pytest.mark.parametrize('suffix', [b'{"type":"system","subtype":"thinking_tokens"', b'{"type":"future_action"}\n', b'{"type":"system","subtype":"future_action"}\n'])
def test_incomplete_malformed_and_future_records_stay_uncertain(lattice_env, tmp_path, suffix):
    value = preview(lattice_env, tmp_path, [SAMPLES['thinking_tokens']], suffix=suffix)
    assert len(value['history']['uncertain_effects']) == 1


@pytest.mark.oracle
def test_complete_foreground_reports_leave_no_effect_and_keep_exact_bytes(lattice_env, tmp_path):
    messages = [request(partial=True), request(), *frames(), result(), SAMPLES['thinking_tokens'], SAMPLES['vcs_state_changed']]
    value = preview(lattice_env, tmp_path, messages)
    assert value['history']['uncertain_effects'] == []
