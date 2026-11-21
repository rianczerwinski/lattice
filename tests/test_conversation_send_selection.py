"""New questions choose retained history without failing a provider request first."""
import json

import pytest

from lattice.canonical import canonical_bytes, sha256_bytes
from lattice.conversation_contracts import ConversationSend
from lattice.conversation_service import ConversationService
from lattice.conversations import ConversationStore
from lattice.store import LatticeConflict
from test_conversation_recovery import attempt
from test_recoverable_conversations import admit, create, success


def completed_pair(env):
    conversations, cid = create(env)
    service = ConversationService(env['store'])
    for index, answer in [(1, 'UNIQUE_VIOLET'), (2, 'UNIQUE_AMBER')]:
        admit(env, conversations, cid, index)
        success(env['store'], attempt(env, service.seal(cid)), answer)
    return conversations, cid, service


@pytest.mark.oracle
def test_new_followup_selects_history_and_retains_exact_checkpoints(lattice_env):
    cs, cid, service = completed_pair(lattice_env)
    before = cs.get(cid)
    first, second = before['rounds']
    request = ConversationSend(expected_revision=before['revision'], idempotency_key='selected-followup',
        prompt='Compare the current result.', context_selection={
            'omitted_round_ids': [first['round_id']], 'reason': 'The second answer supersedes the first.'})
    receipt = cs.send(cid, request)
    assert cs.send(cid, request) == receipt
    with pytest.raises(LatticeConflict, match='different bytes'):
        cs.send(cid, request.model_copy(update={'context_selection': request.context_selection.model_copy(
            update={'reason': 'A different judgment over the same omitted source.'})}))
    preview = service.preview(cid)
    assert preview['mode'] == 'portable' and not preview['blockers']
    assert [r['round_id'] for r in preview['history']['completed_rounds']] == [second['round_id']]
    assert preview['omissions'] == [{'kind': 'omitted_round_ids', 'identity': first['round_id'],
        'sha256': first['response_sha256'], 'reason': 'The second answer supersedes the first.'}]
    sealed = service.seal(cid)
    prompt = lattice_env['lattice'].inspect(sealed['invocation_id'])['compiled_prompt']
    assert 'UNIQUE_VIOLET' not in prompt and 'UNIQUE_AMBER' in prompt
    assert 'Compare the current result.' in prompt
    after = cs.get(cid)
    assert [(r['request_sha256'], r['response_sha256'], r['checkpoint_id']) for r in after['rounds'][:2]] == [
        (r['request_sha256'], r['response_sha256'], r['checkpoint_id']) for r in before['rounds']]
    success(lattice_env['store'], attempt(lattice_env, sealed), 'UNIQUE_COBALT')
    admit(lattice_env, cs, cid, 4)
    next_prompt = lattice_env['lattice'].inspect(service.seal(cid)['invocation_id'])['compiled_prompt']
    assert 'UNIQUE_VIOLET' not in next_prompt and 'UNIQUE_COBALT' in next_prompt


@pytest.mark.oracle
def test_neutral_send_replays_pre_upgrade_request_bytes(lattice_env):
    cs, cid = create(lattice_env)
    legacy = {'action': 'send', 'expected_revision': 1, 'idempotency_key': 'legacy-neutral-send',
        'prompt': 'Retained question.', 'context_block_ids': [],
        'output_contract': {'mode': 'text'}}
    # Use the actual historical output-contract defaults, without the new field.
    parsed = ConversationSend(**{k: v for k, v in legacy.items() if k != 'action'})
    legacy['output_contract'] = parsed.output_contract.model_dump(mode='json')
    expected = {'conversation_id': cid, 'round_id': 'original-round', 'revision': 2, 'event_cursor': 42}
    with lattice_env['store'].transaction() as conn:
        conn.execute('INSERT INTO conversation_mutations VALUES(?,?,?,?,?)', (cid, legacy['idempotency_key'],
            sha256_bytes(canonical_bytes(legacy)), json.dumps(expected), '20261121T000000'))
    assert cs.send(cid, parsed) == expected
    assert cs.get(cid)['rounds'] == []


@pytest.mark.oracle
@pytest.mark.parametrize('identities', [['foreign-round'], ['same-round', 'same-round']])
def test_invalid_followup_selection_is_refused_before_round_admission(lattice_env, identities):
    cs, cid = create(lattice_env)
    with pytest.raises(LatticeConflict, match='context selection'):
        cs.send(cid, ConversationSend(expected_revision=1, idempotency_key='invalid-selection',
            prompt='Do not admit this.', context_selection={'omitted_round_ids': identities, 'reason': 'Invalid source.'}))
    state = cs.get(cid)
    assert state['revision'] == 1 and state['rounds'] == []


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_asker_send_preserves_selection_in_retained_request(lattice_env):
    from lattice.inquiries import InquiryOperator, InquiryStore
    from lattice.inquiry_contracts import InquiryAction
    from test_inquiries import NoProviderSupervisor, provider, setup_inquiry
    env = lattice_env
    inquiry, _ = setup_inquiry(env)
    cid = inquiry['respondent_conversation_id']
    cs = ConversationStore(env['store'])
    admit(env, cs, cid, 1)
    provider(env, cid, 'UNIQUE_OLD_FINDING', [])
    state = cs.get(cid)
    action = InquiryAction(operation='send', content='Continue from my checkpoint.', rationale='Keep the useful subset.',
        context_selection={'omitted_round_ids': [state['rounds'][0]['round_id']], 'reason': 'Superseded finding.'})
    op = InquiryOperator(env['store'], NoProviderSupervisor())
    await op._act(inquiry['inquiry_id'], inquiry, {'key': 'selected-asker-send',
        'action': action.model_dump(mode='json'), 'operator_round_id': 'test-operator-round',
        'respondent_revision': state['revision']})
    result = InquiryStore(env['store']).events(inquiry['inquiry_id'])[-1]['payload']['result']
    assert 'round_id' in result, result
    pending = cs.get(cid)['rounds'][-1]
    assert pending['request']['context_selection']['omitted_round_ids'] == [state['rounds'][0]['round_id']]
    preview = ConversationService(env['store']).preview(cid)
    assert preview['history']['completed_rounds'] == []


@pytest.mark.oracle
@pytest.mark.asyncio
@pytest.mark.parametrize('operation', ['send', 'continue'])
async def test_asker_cannot_select_unrelated_project_material(lattice_env, operation):
    from lattice.contracts import ContextBlockCreate
    from lattice.inquiries import InquiryOperator, InquiryStore
    from lattice.inquiry_contracts import InquiryAction
    from test_inquiries import NoProviderSupervisor, provider, setup_inquiry
    env = lattice_env
    inquiry, _ = setup_inquiry(env)
    cid = inquiry['respondent_conversation_id']
    cs = ConversationStore(env['store'])
    if operation == 'continue':
        admit(env, cs, cid, 1)
        provider(env, cid, '', [], failure='timeout')
    foreign = env['store'].create_context_block(ContextBlockCreate(project_id=env['project']['project_id'],
        semantic_type='private-other-inquiry', content='UNRELATED_SOURCE_SECRET'))
    state = cs.get(cid)
    op = InquiryOperator(env['store'], NoProviderSupervisor())
    action = InquiryAction(operation=operation, content='Continue the assigned inquiry.', rationale='Try an undeclared source.',
        context_selection={'context_block_ids': [foreign['block_id']], 'reason': 'Select a different source.'})
    await op._act(inquiry['inquiry_id'], inquiry, {'key': 'unrelated-block-selection',
        'action': action.model_dump(mode='json'), 'operator_round_id': 'test-operator-round',
        'respondent_revision': state['revision']})
    result = InquiryStore(env['store']).events(inquiry['inquiry_id'])[-1]['payload']['result']
    assert result.get('ok') is False and 'outside' in result['error'], result
    assert cs.get(cid)['revision'] == state['revision']


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_asker_can_reselect_context_already_bound_to_respondent(lattice_env):
    from lattice.contracts import ContextBlockCreate
    from lattice.inquiries import InquiryOperator, InquiryStore
    from lattice.inquiry_contracts import InquiryAction
    from test_inquiries import NoProviderSupervisor, provider, setup_inquiry
    env = lattice_env
    inquiry, _ = setup_inquiry(env)
    cid = inquiry['respondent_conversation_id']
    cs = ConversationStore(env['store'])
    note = env['store'].create_context_block(ContextBlockCreate(project_id=env['project']['project_id'],
        semantic_type='assigned-evidence', content='UNIQUE_BOUND_EVIDENCE'))
    cs.send(cid, ConversationSend(expected_revision=1, idempotency_key='owner-selected-evidence',
        prompt='Read the assigned evidence.', context_block_ids=[note['block_id']]))
    provider(env, cid, 'The assigned note is useful.', [])
    state = cs.get(cid)
    action = InquiryAction(operation='send', content='Investigate the remaining question.', rationale='Retain the assigned note.',
        context_selection={'context_block_ids': [note['block_id']], 'reason': 'The assigned note remains relevant.'})
    await InquiryOperator(env['store'], NoProviderSupervisor())._act(inquiry['inquiry_id'], inquiry, {
        'key': 'bound-context-reselection', 'action': action.model_dump(mode='json'),
        'operator_round_id': 'test-operator-round', 'respondent_revision': state['revision']})
    result = InquiryStore(env['store']).events(inquiry['inquiry_id'])[-1]['payload']['result']
    assert 'round_id' in result, result
    sealed = ConversationService(env['store']).seal(cid)
    assert 'UNIQUE_BOUND_EVIDENCE' in env['lattice'].inspect(sealed['invocation_id'])['compiled_prompt']


@pytest.mark.oracle
def test_recovery_choice_supersedes_initial_followup_selection(lattice_env):
    from lattice.contracts import AttemptState
    from test_conversation_context_selection import continue_request
    cs, cid, service = completed_pair(lattice_env)
    state = cs.get(cid)
    first, second = state['rounds']
    cs.send(cid, ConversationSend(expected_revision=state['revision'], idempotency_key='initial-followup-choice',
        prompt='Follow up.', context_selection={'omitted_round_ids': [first['round_id']], 'reason': 'Initial choice.'}))
    active = attempt(lattice_env, service.seal(cid))
    lattice_env['store'].finish_attempt(active['attempt_id'], state=AttemptState.failed, failure_kind='timeout')
    revised = {'omitted_round_ids': [second['round_id']], 'reason': 'Use the first result after reassessment.'}
    preview = service.preview(cid, context_selection=revised)
    sealed = service.seal(cid, continuation=continue_request(preview, context_selection=revised,
        confirmed_reason_sha256s=[r['reason_sha256'] for r in preview['required_confirmations']]))
    active = attempt(lattice_env, sealed)
    lattice_env['store'].finish_attempt(active['attempt_id'], state=AttemptState.failed, failure_kind='timeout')
    recovered = service.preview(cid)
    assert recovered['context_selection']['omitted_round_ids'] == [second['round_id']]
    assert [r['round_id'] for r in recovered['history']['completed_rounds']] == [first['round_id']]
