"""Actual execution leases are the capacity oracle; no provider is invoked."""
from concurrent.futures import ThreadPoolExecutor
import threading

import pytest

from lattice import LatticeStore
from lattice.contracts import ProviderRoute
from lattice.conversation_contracts import ConversationCreate, ConversationSend
from lattice.conversation_service import ConversationService
from lattice.conversations import ConversationStore
from lattice.inquiry_contracts import InquiryCreate
from lattice.inquiry_group_contracts import InquiryGroupAction, InquiryGroupCreate, InquiryMember, InquiryScheduling
from lattice.inquiry_groups import InquiryGroupStore, InquiryGroupOperator
from lattice.supervisor import ExecutionSupervisor
from lattice.security import ensure_cli_token
from lattice.server import create_app
from fastapi.testclient import TestClient


def group(env, providers, *, settings=None, key='capacity-group'):
    conversations = ConversationStore(env['store'])
    members = []
    for index, provider in enumerate(providers):
        route = env['route'] if provider == 'openai' else ProviderRoute(
            provider='anthropic', harness='claude', model='opus', effort='high')
        cid = conversations.create(ConversationCreate(project_id=env['project']['project_id'],
            owning_task_ref='task:scheduling', title=f'Participant {index}', route=route,
            idempotency_key=f'{key}:respondent:{index}'))['conversation_id']
        members.append(InquiryMember(key=f'm{index}', respondent_conversation_id=cid,
            assignment='Develop the approved independent contribution.'))
    values = dict(project_id=env['project']['project_id'], owning_task_ref='task:scheduling',
        assignment='Conduct independent consultations.', authorization='Synthetic local scheduling checks.',
        operator_route=InquiryCreate.model_fields['operator_route'].default_factory(),
        members=members, idempotency_key=key)
    if settings is not None:
        values['scheduling'] = settings
    return InquiryGroupStore(env['store']).create(InquiryGroupCreate(**values))


def seal(env, cid, key):
    state = ConversationStore(env['store']).get(cid)
    ConversationStore(env['store']).send(cid, ConversationSend(expected_revision=state['revision'],
        idempotency_key=key, prompt='A bounded synthetic question.'))
    return ConversationService(env['store']).seal(cid)['invocation_id']


def lease(store, invocation, key):
    return store.create_attempt(invocation, key, 'scheduling-oracle', 2_000_000_000)


def finish(store, attempt):
    store.finish_successful_attempt(attempt['attempt_id'], response='Retained answer.', artifacts=[],
        journal_path='synthetic-oracle', runtime_receipt={'oracle': 'capacity release'})


def test_provider_limit_defers_third_lease_without_losing_the_sealed_round(lattice_env):
    env = lattice_env
    scope = group(env, ['openai'] * 3)
    invocations = [seal(env, m['respondent_conversation_id'], f'question:{i}')
        for i, m in enumerate(scope['members'])]
    first = lease(env['store'], invocations[0], 'lease:first')
    lease(env['store'], invocations[1], 'lease:second')
    with pytest.raises(RuntimeError, match='provider_limit'):
        lease(env['store'], invocations[2], 'lease:third')
    retained = env['store'].get_invocation(invocations[2])
    assert retained['state'] == 'sealed' and retained['attempts'] == []
    assert lease(env['store'], invocations[0], 'lease:first')['attempt_id'] == first['attempt_id']
    finish(env['store'], first)
    replacement = LatticeStore(env['config'])
    assert lease(replacement, invocations[2], 'lease:third')['state'] == 'leased'


def test_total_limit_counts_providers_together_but_not_another_inquiry(lattice_env):
    env = lattice_env
    scope = group(env, ['openai', 'openai', 'anthropic', 'anthropic', 'openai'])
    invocations = [seal(env, m['respondent_conversation_id'], f'total-question:{i}')
        for i, m in enumerate(scope['members'])]
    for i in range(4):
        lease(env['store'], invocations[i], f'total-lease:{i}')
    with pytest.raises(RuntimeError, match='inquiry_limit'):
        lease(env['store'], invocations[4], 'total-lease:four')
    other = group(env, ['openai'], key='independent-capacity-group')
    iid = seal(env, other['members'][0]['respondent_conversation_id'], 'independent-question')
    assert lease(env['store'], iid, 'independent-lease')['state'] == 'leased'


def test_concurrent_fresh_operators_cannot_overbook_the_last_provider_slot(lattice_env):
    env = lattice_env
    scope = group(env, ['openai'] * 3)
    invocations = [seal(env, m['respondent_conversation_id'], f'racing-question:{i}')
        for i, m in enumerate(scope['members'])]
    lease(env['store'], invocations[0], 'racing-lease:0')
    stores = [LatticeStore(env['config']), LatticeStore(env['config'])]
    start = threading.Barrier(2)
    def admit(index):
        start.wait(timeout=10)
        try:
            return lease(stores[index], invocations[index + 1], f'racing-lease:{index + 1}')
        except RuntimeError as error:
            assert 'provider_limit' in str(error)
            return None
    with ThreadPoolExecutor(max_workers=2) as pool:
        admitted = list(pool.map(admit, range(2)))
    assert sum(result is not None for result in admitted) == 1
    with env['store']._connect() as conn:
        assert conn.execute("SELECT count(*) FROM attempts WHERE state='leased'").fetchone()[0] == 2


def test_pending_operator_has_priority_without_consuming_a_respondent_slot(lattice_env):
    env = lattice_env
    scope = group(env, ['openai'])
    respondent = seal(env, scope['members'][0]['respondent_conversation_id'], 'priority-respondent')
    operator = seal(env, scope['operator_conversation_id'], 'priority-operator')
    with pytest.raises(RuntimeError, match='operator_priority'):
        lease(env['store'], respondent, 'priority-respondent-lease')
    lease(env['store'], operator, 'priority-operator-lease')
    assert lease(env['store'], respondent, 'priority-respondent-lease')['state'] == 'leased'
    status = InquiryGroupStore(env['store']).get(scope['group_id'])['scheduling']
    assert status['active_respondents'] == 1 and status['active_by_provider'] == {'openai': 1}
    assert status['pending_operators'] == []


@pytest.mark.asyncio
async def test_capacity_wait_resumes_same_sealed_execution_through_fresh_dispatcher(lattice_env, monkeypatch):
    env = lattice_env
    scope = group(env, ['openai'] * 3)
    admitted = []
    def supervisor():
        value = ExecutionSupervisor(env['store'])
        async def execute(iid, request):
            result = lease(env['store'], iid, request.idempotency_key)
            admitted.append(result)
            return result
        monkeypatch.setattr(value, 'execute', execute)
        return value
    first = supervisor()
    invocations = []
    for index, member in enumerate(scope['members']):
        cid = member['respondent_conversation_id']
        cs = ConversationStore(env['store'])
        cs.send(cid, ConversationSend(expected_revision=cs.get(cid)['revision'],
            idempotency_key=f'dispatch-question:{index}', prompt='A synthetic question.'))
        result = await ConversationService(env['store'], first).dispatch(cid)
        invocations.append(result['invocation_id'])
    assert len(admitted) == 2
    assert result['scheduling']['reason'] == 'provider_limit'
    before = env['store'].get_invocation(invocations[-1])
    waiting = InquiryGroupStore(env['store']).get(scope['group_id'])['scheduling']['waiting']
    assert waiting == [{'conversation_id': scope['members'][-1]['respondent_conversation_id'],
        'invocation_id': invocations[-1], 'reason': 'provider_limit', 'provider': 'openai'}]
    finish(env['store'], admitted[0])
    await supervisor()._dispatch_queued_conversations()
    after = env['store'].get_invocation(invocations[-1])
    assert [a['invocation_id'] for a in admitted] == invocations
    assert before['manifest_sha256'] == after['manifest_sha256']
    assert len(after['attempts']) == 1
    state = ConversationStore(env['store']).get(scope['members'][-1]['respondent_conversation_id'])
    assert len(state['rounds']) == 1 and len(state['rounds'][0]['executions']) == 1


@pytest.mark.asyncio
async def test_explicit_limits_and_revision_bound_reconfiguration_do_not_preempt(lattice_env):
    env = lattice_env
    scope = group(env, ['openai'] * 3, settings={'max_respondents': 3, 'max_per_provider': 3})
    invocations = [seal(env, m['respondent_conversation_id'], f'configure-question:{i}')
        for i, m in enumerate(scope['members'])]
    active = [lease(env['store'], invocations[i], f'configure-lease:{i}') for i in range(2)]
    op = InquiryGroupOperator(env['store'], type('Wake', (), {'kick_conversations': lambda self: None})())
    await op.act(scope['group_id'], InquiryGroupAction(operation='group_configure',
        content='{"max_respondents": 1, "max_per_provider": 1}', rationale='Reduce future admission.'),
        key='configured-capacity')
    assert all(env['store'].get_attempt(a['attempt_id'])['state'] == 'leased' for a in active)
    current = InquiryGroupStore(env['store']).get(scope['group_id'])
    assert current['revision'] > scope['revision']
    assert current['scheduling']['limits'] == {'max_respondents': 1, 'max_per_provider': 1}
    with pytest.raises(RuntimeError, match='inquiry_limit'):
        lease(env['store'], invocations[-1], 'configure-lease:2')
    for attempt in active:
        finish(env['store'], attempt)
    assert lease(env['store'], invocations[-1], 'configure-lease:2')['state'] == 'leased'


def test_neutral_settings_keep_legacy_creation_request_bytes(lattice_env):
    scope = group(lattice_env, ['openai'])
    assert 'scheduling' not in scope['request']
    request = InquiryGroupCreate(**scope['request'])
    assert InquiryGroupStore(lattice_env['store']).create(request)['group_id'] == scope['group_id']


def test_public_execute_returns_capacity_wait_instead_of_request_failure(lattice_env):
    env = lattice_env
    scope = group(env, ['openai'] * 3)
    invocations = [seal(env, member['respondent_conversation_id'], f'http-question:{index}')
        for index, member in enumerate(scope['members'])]
    for index in range(2):
        lease(env['store'], invocations[index], f'http-lease:{index}')
    # No lifespan startup: the planted existing leases must not be orphaned.
    # The actual authenticated endpoint still calls its real supervisor.
    client = TestClient(create_app(env['config']), base_url='http://127.0.0.1:9010')
    response = client.post(f'/api/v1/invocations/{invocations[-1]}/execute',
        headers={'Authorization': 'Bearer ' + ensure_cli_token(env['config'].operator_token)},
        json={'idempotency_key': 'http-capacity-wait'})
    assert response.status_code == 202, response.text
    assert response.json()['state'] == 'deferred'
    assert response.json()['scheduling']['reason'] == 'provider_limit'
    assert env['store'].get_invocation(invocations[-1])['attempts'] == []


@pytest.mark.asyncio
async def test_dispatch_cursor_does_not_revisit_queued_capacity_wait(lattice_env, monkeypatch):
    env = lattice_env
    scope = group(env, ['openai'])
    cid = scope['members'][0]['respondent_conversation_id']
    cs = ConversationStore(env['store'])
    cs.send(cid, ConversationSend(expected_revision=cs.get(cid)['revision'],
        idempotency_key='queued-page-question', prompt='A bounded question.'))
    # A later, ineligible row keeps the high-water census beyond this queued
    # row. Otherwise a one-row fixture exits before a broken cursor can repeat.
    later = cs.create(ConversationCreate(project_id=env['project']['project_id'],
        owning_task_ref='task:scheduling', title='Later completed work', route=env['route'],
        idempotency_key='later-census-marker'))['conversation_id']
    later_invocation = seal(env, later, 'later-census-question')
    finish(env['store'], lease(env['store'], later_invocation, 'later-census-lease'))
    calls = []
    async def waiting(_service, conversation_id, **kwargs):
        calls.append(conversation_id)
        if len(calls) > 1:
            raise RuntimeError('the finite dispatch census revisited a queued row')
        return {'state': 'deferred'}
    monkeypatch.setattr(ConversationService, 'dispatch', waiting)
    await ExecutionSupervisor(env['store'])._dispatch_queued_conversations()
    assert calls == [cid]
    assert cs.get(cid)['pending']['state'] == 'queued'


@pytest.mark.parametrize('value', [0, -1, True, 2.5, 65])
def test_invalid_limit_is_not_silently_coerced(value):
    with pytest.raises(ValueError):
        InquiryScheduling(max_respondents=value)
