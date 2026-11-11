"""Upgrade compatibility of effect identities; no provider actions execute."""
import copy
import hashlib
import json

import pytest

import lattice.conversation_service as recovery
from lattice.contracts import AttemptState
from lattice.conversation_contracts import ConversationContinue
from lattice.observations import ObservationStore
from test_metadata_recovery17 import SAMPLES, request, result, frames
from test_provider_evidence import prepared
from test_recoverable_conversations import create, admit, execute


def encode(messages):
    return b''.join(json.dumps(message).encode() + b'\n' for message in messages)


def setup_attempt(env, tmp_path, messages, declared):
    if declared:
        identity, attempt, _, _ = prepared(env, tmp_path, mutating=True)
    else:
        env = {**env, 'route':env['route'].model_copy(update={
            'execution_profile':'workspace-agent', 'workspace':str(tmp_path),
            'tools':['shell'], 'sandbox':'workspace-write'})}
        cs, identity = create(env)
        receipt = admit(env, cs, identity, 1)
        attempt = execute(env, cs, receipt['round_id'], 'request 1')['attempt_id']
    observations = ObservationStore(env['store'])
    observations.append(attempt, 'stdout', encode(messages), index=False)
    env['store'].finish_attempt(attempt, state=AttemptState.failed, failure_kind='timeout')
    return identity, attempt


def legacy_normalizer(message):
    # Before metadata17 these five exact planted shapes had no normalized facts.
    # The independently planted ordinal assertions below pin the old identities.
    if message.get('subtype') in ('thinking_tokens', 'vcs_state_changed', 'task_started', 'task_notification') or message.get('type') == 'tool_progress':
        return []
    return ORIGINAL_NORMALIZE(message)


ORIGINAL_NORMALIZE = recovery.normalize


def carry_old_dispositions(env, identity, monkeypatch):
    service = recovery.ConversationService(env['store'])
    with monkeypatch.context() as old:
        old.setattr(recovery, 'normalize', legacy_normalizer)
        before = service.preview(identity)
        effects = before['history']['uncertain_effects']
        dispositions = [{'attempt_id':effect['attempt_id'], 'tool_id':effect['tool_id'],
            'disposition':('confirmed_not_applied', 'do_not_repeat', 'confirmed_applied')[i % 3],
            'evidence':f'Planted operator choice for original record {i}.'} for i, effect in enumerate(effects)]
        preview = service.preview(identity, effect_dispositions=dispositions)
        assert not preview['blockers']
        receipt = service.seal(identity, continuation=ConversationContinue(
            expected_revision=preview['revision'], idempotency_key='legacy-disposition-upgrade',
            expected_preview_sha256=preview['preview_sha256'], effect_dispositions=dispositions))
    service.dispatch_failed(receipt['invocation_id'], RuntimeError('planted interruption before dispatch'))
    return before, dispositions


def immutable_records(store):
    with store._connect() as conn:
        return {table:[tuple(row) for row in conn.execute(f'SELECT * FROM {table} ORDER BY rowid')]
                for table in ('conversation_executions', 'events', 'conversation_rounds')}


@pytest.mark.regression
@pytest.mark.parametrize('declared', [False, True])
@pytest.mark.parametrize('layout', ['removed', 'deferred', 'reversed-deferred', 'duplicate-metadata'])
def test_upgrade_carries_only_original_record_dispositions(lattice_env, tmp_path, monkeypatch, declared, layout):
    unknown = {'type':'future_action', 'command':'planted; never executed'}
    partial = request(partial=True)
    if layout == 'removed':
        messages = [SAMPLES['thinking_tokens'], unknown, partial]
        expected_slots = [1, 2]
    elif layout == 'duplicate-metadata':
        messages = [SAMPLES['thinking_tokens'], SAMPLES['thinking_tokens'], unknown, partial]
        expected_slots = [2, 3]
    else:
        metadata = [copy.deepcopy(SAMPLES['task_notification']), copy.deepcopy(SAMPLES['task_started'])]
        if layout == 'reversed-deferred': metadata.reverse()
        messages = [metadata[0], unknown, metadata[1], partial]
        expected_slots = [0, 1, 2, 3]
    identity, attempt = setup_attempt(lattice_env, tmp_path, messages, declared)
    before, dispositions = carry_old_dispositions(lattice_env, identity, monkeypatch)
    if not declared:
        assert [effect['tool_id'] for effect in before['history']['uncertain_effects']] == [
            f'action-one:{i}' if message is partial else f'unparsed:{i}' for i, message in enumerate(messages)]
    old_by_id = {effect['tool_id']:effect for effect in before['history']['uncertain_effects']}
    retained = immutable_records(lattice_env['store'])
    after = recovery.ConversationService(lattice_env['store']).preview(identity)
    effects = after['history']['uncertain_effects']
    expected_ids = {f'action-one:{i}' if messages[i] is partial else
                    (f'unparsed:stdout:{hashlib.sha256(encode([messages[i]])[:-1]).hexdigest()}' if declared else f'unparsed:{i}')
                    for i in expected_slots}
    assert {effect['tool_id'] for effect in effects} == expected_ids
    for effect in effects:
        assert effect == old_by_id[effect['tool_id']]
    assert {d['tool_id']:d for d in after['effect_dispositions']} == {
        d['tool_id']:d for d in dispositions if d['tool_id'] in expected_ids}
    bash = next(effect for effect in effects if effect['request'].get('name') == 'Bash')
    assert bash['request']['partial'] is True
    assert immutable_records(lattice_env['store']) == retained
    assert ObservationStore(lattice_env['store']).bytes(attempt, 'stdout') == encode(messages)


@pytest.mark.regression
@pytest.mark.parametrize('declared', [False, True])
def test_new_partial_action_after_upgrade_does_not_inherit_metadata_choice(lattice_env, tmp_path, monkeypatch, declared):
    identity, attempt = setup_attempt(lattice_env, tmp_path, [SAMPLES['thinking_tokens'], {'type':'future_action'}], declared)
    before, choices = carry_old_dispositions(lattice_env, identity, monkeypatch)
    # A later admitted observation is a new action; the old disposition must not cover it.
    ObservationStore(lattice_env['store']).append(attempt, 'stdout', encode([request(partial=True)]), index=False)
    value = recovery.ConversationService(lattice_env['store']).preview(identity)
    blocker = next(b for b in value['blockers'] if b['code'] == 'uncertain_mutating_effect')
    assert [e['tool_id'] for e in blocker['effects']] == ['action-one:2']
    assert blocker['effects'][0]['request']['partial'] is True
    assert len(value['effect_dispositions']) == 1
    assert value['effect_dispositions'][0] == choices[1]


@pytest.mark.regression
@pytest.mark.parametrize('declared', [False, True])
def test_resolved_deferred_metadata_still_reserves_action_slots(lattice_env, tmp_path, monkeypatch, declared):
    messages = [request(partial=True), request(), *frames(), result(), SAMPLES['thinking_tokens'],
                {'type':'future_action'}, {**request(partial=True), 'event':{'type':'content_block_start', 'index':1,
                'content_block':{'type':'tool_use', 'id':'genuine-partial', 'name':'Bash', 'input':{}}}}]
    identity, _ = setup_attempt(lattice_env, tmp_path, messages, declared)
    before, choices = carry_old_dispositions(lattice_env, identity, monkeypatch)
    value = recovery.ConversationService(lattice_env['store']).preview(identity)
    effects = value['history']['uncertain_effects']
    assert len(effects) == 2
    assert effects[-1]['tool_id'] == 'genuine-partial:6'
    assert effects[-1]['request']['partial'] is True
    original_ids = {e['tool_id'] for e in effects}
    assert value['effect_dispositions'] == [d for d in choices if d['tool_id'] in original_ids]
    assert all(e in before['history']['uncertain_effects'] for e in effects)
