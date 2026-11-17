"""Native persistence plus a separate provider-action oracle for the asker MVP."""
from __future__ import annotations

import json
import pytest
from jsonschema import Draft202012Validator

from lattice.conversation_contracts import ConversationCreate, ConversationSend, ConversationSteer
from lattice.conversation_service import ConversationService
from lattice.conversations import ConversationStore
from lattice.contracts import AttemptState, OutputContractV2, ProjectCreate
from lattice.inquiries import InquiryOperator, InquiryStore
from lattice.inquiry_contracts import InquiryAction, InquiryCreate, InquiryControl
from lattice.store import LatticeConflict


class NoProviderSupervisor:
    def kick_conversations(self):
        pass

    async def execute(self, invocation_id, request):
        # Admission is real; the test's independent provider helper completes it.
        return {'invocation_id': invocation_id}


def setup_inquiry(env, *, assignment='Obtain a proposal, challenge it, and report the revision.'):
    cs = ConversationStore(env['store'])
    respondent = cs.create(ConversationCreate(project_id=env['project']['project_id'],
        title='Independent respondent', owning_task_ref='task:inquiry-test',
        route=env['route'], idempotency_key='test-respondent'))['conversation_id']
    request = InquiryCreate(project_id=env['project']['project_id'], owning_task_ref='task:inquiry-test',
        assignment=assignment, authorization='Owner authorizes this scoped model conversation only.',
        respondent_conversation_id=respondent, operator_route=env['route'], idempotency_key='test-inquiry')
    inquiry = InquiryStore(env['store']).create(request)
    return inquiry, request


def provider(env, cid, text, action_log, *, failure=None):
    store = env['store']
    cs = ConversationStore(store)
    state = cs.get(cid)
    pending = state['pending']
    assert pending
    row = next(r for r in state['rounds'] if r['round_id'] == pending['round_id'])
    if row['state'] == 'queued':
        sealed = ConversationService(store).seal(cid)
        iid = sealed['invocation_id']
    else:
        iid = row['executions'][-1]['invocation_id']
    attempt = store.create_attempt(iid, 'oracle:' + iid, 'oracle-boot', 2_000_000_000)
    store.mark_attempt_running(attempt['attempt_id'])
    action_log.append((cid, pending['round_id'], iid, row['request']['prompt']))
    if failure:
        store.finish_attempt(attempt['attempt_id'], state=AttemptState.failed,
            failure_kind=failure, error_text='planted provider failure')
    else:
        store.finish_successful_attempt(attempt['attempt_id'], response=text, artifacts=[],
            journal_path='oracle', runtime_receipt={'oracle': 'independent action log'})


async def operator_action(env, op, inquiry, operation, content, log):
    iid = inquiry['inquiry_id']
    assert await op.step(iid)  # Retain request.
    assert not await op.step(iid)  # Admit once, then wait.
    provider(env, inquiry['operator_conversation_id'], json.dumps({
        'operation': operation, 'content': content, 'rationale': 'Independent test instruction'}), log)
    assert await op.step(iid)  # Retain decision.
    assert await op.step(iid)  # Apply it.


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_asker_conducts_and_finishes_native_conversation(lattice_env):
    env = lattice_env
    inquiry, request = setup_inquiry(env)
    records = InquiryStore(env['store'])
    assert records.create(request)['inquiry_id'] == inquiry['inquiry_id']
    op = InquiryOperator(env['store'], NoProviderSupervisor())
    log = []
    await operator_action(env, op, inquiry, 'send', 'Give your independent proposal.', log)
    assert not await op.step(inquiry['inquiry_id'])
    provider(env, inquiry['respondent_conversation_id'], 'Candidate violet; assumption amber.', log)
    await operator_action(env, op, inquiry, 'send', 'Attack the amber assumption and revise.', log)
    provider(env, inquiry['respondent_conversation_id'], 'Revised candidate cobalt; amber rejected.', log)
    await operator_action(env, op, inquiry, 'finish', 'Cobalt replaces violet after the amber objection.', log)
    state = records.get(inquiry['inquiry_id'])
    assert state['state'] == 'completed'
    assert 'Cobalt' in state['report']
    respondent_calls = [r for r in log if r[0] == inquiry['respondent_conversation_id']]
    assert [r[3] for r in respondent_calls] == ['Give your independent proposal.', 'Attack the amber assumption and revise.']


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_lost_ack_and_replacement_do_not_repeat_admitted_question(lattice_env):
    env = lattice_env
    inquiry, _ = setup_inquiry(env)
    records = InquiryStore(env['store'])
    op = InquiryOperator(env['store'], NoProviderSupervisor())
    log = []
    assert await op.step(inquiry['inquiry_id'])
    assert not await op.step(inquiry['inquiry_id'])
    provider(env, inquiry['operator_conversation_id'], json.dumps({
        'operation': 'send', 'content': 'One exact violet question.', 'rationale': 'test'}), log)
    assert await op.step(inquiry['inquiry_id'])
    original = records.append

    def lost_ack(iid, kind, payload, key):
        if kind == 'action-result':
            raise RuntimeError('operator died after conversation admission')
        return original(iid, kind, payload, key)

    op.inquiries.append = lost_ack
    with pytest.raises(RuntimeError, match='operator died'):
        await op.step(inquiry['inquiry_id'])
    replacement = InquiryOperator(env['store'], NoProviderSupervisor())
    assert await replacement.step(inquiry['inquiry_id'])
    result = next(e['payload']['result'] for e in reversed(records.events(inquiry['inquiry_id'])) if e['event_type'] == 'inquiry.action-result')
    assert 'round_id' in result and result.get('ok') is not False
    provider(env, inquiry['respondent_conversation_id'], 'One exact answer.', log)
    state = ConversationStore(env['store']).get(inquiry['respondent_conversation_id'])
    assert len(state['rounds']) == 1
    assert len([r for r in log if r[0] == inquiry['respondent_conversation_id']]) == 1


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_asker_recovers_failed_request_without_repeating_completed_work(lattice_env):
    env = lattice_env
    inquiry, _ = setup_inquiry(env)
    cid = inquiry['respondent_conversation_id']
    cs = ConversationStore(env['store'])
    log = []
    for key, question, answer, failure in [('first-good', 'First question.', 'Retained first answer.', None),
                                          ('second-bad', 'Second question.', '', 'timeout')]:
        cs.send(cid, ConversationSend(expected_revision=cs.get(cid)['revision'], idempotency_key=key, prompt=question))
        provider(env, cid, answer, log, failure=failure)
    before = cs.get(cid)['rounds'][0]['response_sha256']
    op = InquiryOperator(env['store'], NoProviderSupervisor())
    await operator_action(env, op, inquiry, 'continue', '', log)
    provider(env, cid, 'Recovered second answer.', log)
    rounds = cs.get(cid)['rounds']
    assert len(rounds) == 2
    assert rounds[0]['response_sha256'] == before
    assert rounds[1]['response'] == 'Recovered second answer.'
    assert len(rounds[1]['executions']) == 2
    assert len([r for r in log if r[0] == cid and r[3] == 'First question.']) == 1


@pytest.mark.contract
def test_inquiry_scope_and_controller_exclusivity(lattice_env):
    env = lattice_env
    inquiry, request = setup_inquiry(env)
    other = env['store'].create_project(ProjectCreate(title='Other scope'))
    with pytest.raises(LatticeConflict, match='outside'):
        InquiryStore(env['store']).create(request.model_copy(update={'project_id': other['project_id'], 'idempotency_key': 'cross-project'}))
    with pytest.raises(LatticeConflict, match='already controlled'):
        InquiryStore(env['store']).create(request.model_copy(update={'idempotency_key': 'second-controller'}))


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_pause_and_human_revision_stop_stale_operator_action(lattice_env):
    env = lattice_env
    inquiry, _ = setup_inquiry(env)
    records = InquiryStore(env['store'])
    op = InquiryOperator(env['store'], NoProviderSupervisor())
    iid = inquiry['inquiry_id']
    records.control(iid, InquiryControl(action='pause', idempotency_key='pause-inquiry'))
    assert not await op.step(iid)
    assert not ConversationStore(env['store']).get(inquiry['operator_conversation_id'])['rounds']
    records.control(iid, InquiryControl(action='resume', idempotency_key='resume-inquiry'))
    assert await op.step(iid)
    assert not await op.step(iid)
    log = []
    provider(env, inquiry['operator_conversation_id'], json.dumps({
        'operation': 'send', 'content': 'Stale question.', 'rationale': 'test'}), log)
    assert await op.step(iid)
    cs = ConversationStore(env['store'])
    cid = inquiry['respondent_conversation_id']
    cs.send(cid, ConversationSend(expected_revision=cs.get(cid)['revision'],
        idempotency_key='human-correction', prompt='Owner changes the question.'))
    assert await op.step(iid)
    assert [r['request']['prompt'] for r in cs.get(cid)['rounds']] == ['Owner changes the question.']
    result = next(e['payload']['result'] for e in reversed(records.events(iid)) if e['event_type'] == 'inquiry.action-result')
    assert result['ok'] is False and 'revision changed' in result['error']


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_continue_lost_ack_reuses_its_original_preview_and_admission(lattice_env):
    env = lattice_env
    inquiry, _ = setup_inquiry(env)
    iid = inquiry['inquiry_id']
    cid = inquiry['respondent_conversation_id']
    cs = ConversationStore(env['store'])
    log = []
    cs.send(cid, ConversationSend(expected_revision=cs.get(cid)['revision'], idempotency_key='failed-original', prompt='Retain this request.'))
    provider(env, cid, '', log, failure='timeout')
    op = InquiryOperator(env['store'], NoProviderSupervisor())
    assert await op.step(iid)
    assert not await op.step(iid)
    provider(env, inquiry['operator_conversation_id'], json.dumps({
        'operation': 'continue', 'rationale': 'Recover exact pending request.'}), log)
    assert await op.step(iid)
    original = op.inquiries.append

    def lost_ack(identity, kind, payload, key):
        if kind == 'action-result':
            raise RuntimeError('lost continuation acknowledgment')
        return original(identity, kind, payload, key)

    op.inquiries.append = lost_ack
    with pytest.raises(RuntimeError, match='lost continuation'):
        await op.step(iid)
    assert len(cs.get(cid)['rounds'][0]['executions']) == 2
    replacement = InquiryOperator(env['store'], NoProviderSupervisor())
    assert await replacement.step(iid)
    result = next(e['payload']['result'] for e in reversed(replacement.inquiries.events(iid)) if e['event_type'] == 'inquiry.action-result')
    assert 'round_id' in result and result.get('ok') is not False
    provider(env, cid, 'Recovered once.', log)
    assert len(cs.get(cid)['rounds'][0]['executions']) == 2
    assert len(log) == 3  # failed respondent, asker decision, recovered respondent


@pytest.mark.regression
@pytest.mark.asyncio
async def test_blocked_asker_recovery_does_not_hot_loop(lattice_env, monkeypatch):
    env = lattice_env
    inquiry, _ = setup_inquiry(env)
    op = InquiryOperator(env['store'], NoProviderSupervisor())
    iid = inquiry['inquiry_id']
    assert await op.step(iid)
    assert not await op.step(iid)
    provider(env, inquiry['operator_conversation_id'], '', [], failure='timeout')
    calls = []

    async def blocked(*args, **kwargs):
        calls.append(1)
        return {'ok': False, 'blockers': [{'code': 'actual-unresolved-boundary'}]}

    monkeypatch.setattr(op, '_continue', blocked)
    assert await op.step(iid)
    assert not await op.step(iid)
    assert calls == [1]
    assert InquiryStore(env['store']).get(iid)['state'] == 'needs_attention'


@pytest.mark.contract
def test_action_wire_schema_satisfies_native_required_fields():
    # Independent native contract: Structured Outputs requires ALL properties,
    # even nullable ones. The captured pre-fix Codex refusal named missing 'after'.
    # https://developers.openai.com/api/docs/guides/structured-outputs
    def check(node):
        if isinstance(node, dict):
            if node.get('type') == 'object':
                assert set(node['required']) == set(node['properties'])
                assert node['additionalProperties'] is False
            for value in node.values():
                check(value)
        elif isinstance(node, list):
            for value in node:
                check(value)

    schema = InquiryAction.response_schema()
    check(schema)
    provider_schema = OutputContractV2(mode='json', json_schema=schema).provider_schema()
    validator = Draft202012Validator(provider_schema)
    validator.validate({'payload': InquiryAction(operation='send', rationale='Next question.').model_dump(mode='json')})
    selection = {'omitted_round_ids': [], 'omitted_observation_ids': [], 'omitted_artifact_ids': [],
        'context_block_ids': None, 'reason': 'Use retained context.'}
    validator.validate({'payload': InquiryAction(operation='continue', rationale='Recover.', context_selection=selection).model_dump(mode='json')})
    assert {'type': 'null'} in schema['properties']['effort']['anyOf']
    assert {'type': 'null'} in schema['properties']['context_selection']['anyOf']
    malformed = InquiryAction.response_schema()
    malformed['required'].remove('after')
    with pytest.raises(AssertionError):
        check(malformed)


@pytest.mark.regression
@pytest.mark.asyncio
async def test_native_schema_failure_escalates_without_repeated_execution(lattice_env, monkeypatch):
    env = lattice_env
    inquiry, _ = setup_inquiry(env)
    op = InquiryOperator(env['store'], NoProviderSupervisor())
    iid = inquiry['inquiry_id']
    assert await op.step(iid)
    assert not await op.step(iid)
    provider(env, inquiry['operator_conversation_id'], '', [], failure='harness_failure')

    async def forbidden_retry(*args, **kwargs):
        pytest.fail('a source contract failure requires repair, not another provider attempt')

    monkeypatch.setattr(op, '_continue', forbidden_retry)
    assert await op.step(iid)
    assert not await op.step(iid)
    assert InquiryStore(env['store']).get(iid)['state'] == 'needs_attention'


@pytest.mark.regression
@pytest.mark.parametrize('terminal', ['completed', 'stopped'])
def test_terminal_inquiry_cannot_be_reopened_by_pause_or_replayed_resume(lattice_env, terminal):
    inquiry, _ = setup_inquiry(lattice_env)
    records = InquiryStore(lattice_env['store'])
    iid = inquiry['inquiry_id']
    resume = InquiryControl(action='resume', idempotency_key='retained-resume-control')
    records.control(iid, resume)
    records.append(iid, 'settled', {'state': terminal, 'content': 'Retained terminal result.'}, 'terminal-result')
    before = records.get(iid)['event_cursor']
    assert records.control(iid, resume)['state'] == terminal  # lost-ack replay
    for action in ('pause', 'resume', 'stop'):
        with pytest.raises(LatticeConflict, match='new explicit assignment'):
            records.control(iid, InquiryControl(action=action, idempotency_key='new-control-' + action))
    assert records.get(iid)['event_cursor'] == before


@pytest.mark.oracle
def test_asker_reads_complete_admitted_observations_in_bounded_scoped_pages(lattice_env):
    from lattice.observations import ObservationStore
    env = lattice_env
    inquiry, _ = setup_inquiry(env)
    cs = ConversationStore(env['store'])
    other = cs.create(ConversationCreate(project_id=env['project']['project_id'],
        title='Unrelated respondent', owning_task_ref='task:other-source', route=env['route'],
        idempotency_key='other-observation-source'))['conversation_id']
    own_text = 'α' * 1200 + 'useful search result beyond the live preview' + 'β' * 160
    for cid, raw in [(other, b'FOREIGN PRIVATE SOURCE'), (inquiry['respondent_conversation_id'], own_text.encode())]:
        cs.send(cid, ConversationSend(expected_revision=cs.get(cid)['revision'], idempotency_key='observe-native-source', prompt='Research this source.'))
        invocation = ConversationService(env['store']).seal(cid)['invocation_id']
        attempt = env['store'].create_attempt(invocation, 'observe-' + cid, 'oracle', 2_000_000_000)
        env['store'].mark_attempt_running(attempt['attempt_id'])
        ObservationStore(env['store']).append(attempt['attempt_id'], 'stdout', raw, index=False)
    records = InquiryStore(env['store'])
    cursor, offset, pieces, identities = 0, 0, [], set()
    for _ in range(30):
        page = records.observations(inquiry['inquiry_id'], after=cursor, offset=offset, limit=1, characters=100)
        assert sum(len(item['content']) for item in page['items']) <= 100
        pieces.extend(item['content'] for item in page['items'])
        identities.update(item['content_ref'] for item in page['items'])
        cursor, offset = page['cursor'], page['next_offset']
        if not page['has_more']:
            break
    else:
        pytest.fail('observation pagination made no finite progress')
    assert ''.join(pieces) == own_text
    assert 'FOREIGN' not in ''.join(pieces)
    assert len(identities) == 1  # one acquisition, not its duplicated index view
    assert not records.observations(inquiry['inquiry_id'], after=cursor)['items']
    assert env['store'].blobs.get(next(iter(identities)).removeprefix('lattice:blob/')) == own_text.encode()


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_asker_checkpoint_survives_operator_replacement(lattice_env):
    inquiry, _ = setup_inquiry(lattice_env)
    op = InquiryOperator(lattice_env['store'], NoProviderSupervisor())
    await operator_action(lattice_env, op, inquiry, 'checkpoint', 'Cobalt supported; amber unresolved; ask for a counterexample.', [])
    recovered = InquiryStore(lattice_env['store']).get(inquiry['inquiry_id'])
    assert recovered['working_checkpoint']['content'] == 'Cobalt supported; amber unresolved; ask for a counterexample.'
    assert recovered['working_checkpoint']['operator_round_id']
    assert recovered['state'] == 'active'
