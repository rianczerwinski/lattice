"""Explicit new assignments retain respondent history without reviving old authority."""
import asyncio
from threading import Event
from types import SimpleNamespace

import httpx
import pytest

from lattice.contracts import AttemptState
from lattice.conversation_contracts import ConversationContinue, ConversationMutation, ConversationSend
from lattice.conversation_service import ConversationService
from lattice.conversations import ConversationStore
from lattice.inquiries import InquiryOperator, InquiryStore
from lattice.inquiry_contracts import InquiryAction, InquiryControl, InquiryCreate
from lattice.inquiry_gateway import InquiryGatewayRequest
from lattice.inquiry_group_contracts import InquiryGroupAction
from lattice.inquiry_groups import InquiryGroupOperator, InquiryGroupStore
from lattice.inquiry_supervisor import InquirySupervisor
from lattice.security import ensure_cli_token
from lattice.server import create_app
from lattice.store import LatticeConflict
from test_inquiries import NoProviderSupervisor, provider, setup_inquiry
from test_inquiry_groups import Supervisor, delegate, setup as setup_group
from test_inquiry_native import actor, complete, setup as setup_native


def settle(records, inquiry_id, state='completed'):
    records.append(inquiry_id, 'settled', {'state': state,
        'content': 'Original assignment report.'}, 'original-assignment-result')


def successor(request, **updates):
    return request.model_copy(update={'assignment': 'Investigate the retained proposal further.',
        'idempotency_key': 'explicit-successor-assignment', **updates})


@pytest.mark.regression
@pytest.mark.parametrize('terminal', ['completed', 'stopped'])
def test_new_assignment_reuses_respondent_without_reopening_old_assignment(lattice_env, terminal):
    env = lattice_env
    old, request = setup_inquiry(env)
    records, conversations = InquiryStore(env['store']), ConversationStore(env['store'])
    cid = old['respondent_conversation_id']
    conversations.send(cid, ConversationSend(expected_revision=1,
        idempotency_key='original-question', prompt='Give the original proposal.'))
    log = []
    provider(env, cid, 'Retained original answer.', log)
    before = conversations.get(cid)
    settle(records, old['inquiry_id'], terminal)
    closed = records.get(old['inquiry_id'])
    value = successor(request)
    new = records.create(value)
    assert new == records.create(value)
    assert new['inquiry_id'] != old['inquiry_id']
    assert new['respondent_conversation_id'] == cid
    assert new['operator_conversation_id'] != old['operator_conversation_id']
    after = conversations.get(cid)
    assert {key: value for key, value in after.items() if key != 'event_cursor'} == {
        key: value for key, value in before.items() if key != 'event_cursor'}
    assert records.get(old['inquiry_id']) == closed
    assert records.view(new['inquiry_id'])['rounds'][0]['response'] == 'Retained original answer.'
    assert len(log) == 1
    with pytest.raises(LatticeConflict, match='new explicit assignment'):
        records.control(old['inquiry_id'], InquiryControl(action='resume', idempotency_key='old-resume'))
    with pytest.raises(LatticeConflict, match='already controlled'):
        records.create(successor(request, idempotency_key='competing-successor'))


@pytest.mark.contract
@pytest.mark.parametrize('state', ['active', 'paused', 'needs_attention'])
def test_unfinished_assignment_keeps_exclusive_control(lattice_env, state):
    old, request = setup_inquiry(lattice_env)
    records = InquiryStore(lattice_env['store'])
    if state == 'paused':
        records.control(old['inquiry_id'], InquiryControl(action='pause', idempotency_key='pause-original'))
    elif state == 'needs_attention':
        settle(records, old['inquiry_id'], state)
    with pytest.raises(LatticeConflict, match='already controlled'):
        records.create(successor(request))


@pytest.mark.regression
@pytest.mark.asyncio
@pytest.mark.parametrize('work', ['respondent-running', 'asker-running', 'respondent-queued', 'respondent-legacy'])
async def test_standalone_stop_does_not_release_until_owned_work_settles(lattice_env, monkeypatch, work):
    env = lattice_env
    store = env['store']
    prior, request = setup_inquiry(env)
    records = InquiryStore(store)
    conversations = ConversationStore(store)
    role, phase = work.split('-')
    cid = prior['respondent_conversation_id' if role == 'respondent' else 'operator_conversation_id']
    retained = conversations.send(cid, ConversationSend(expected_revision=1,
        idempotency_key='last-pending-work', prompt='Do not repeat this request.'))
    app = create_app(env['config'])
    monkeypatch.setattr(app.state.supervisor.inquiries, 'start', lambda: None)
    attempt = None
    cancel = Event()
    if phase == 'running':
        invocation = ConversationService(store).seal(cid)['invocation_id']
        attempt = store.create_attempt(invocation, 'standalone-stop-owner', 'old-process', 2_000_000_000)
        store.mark_attempt_running(attempt['attempt_id'])
        app.state.supervisor._cancellations[attempt['attempt_id']] = cancel
    stop = InquiryControl(action='stop', idempotency_key='settle-standalone-stop')
    parent = '/api/v1/inquiries'
    path = f"{parent}/{prior['inquiry_id']}/control"
    headers = {'Authorization': 'Bearer ' + ensure_cli_token(env['config'].operator_token)}
    followup = successor(request).model_dump(mode='json')
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://127.0.0.1:9010') as client:
        if attempt:
            stopped = await client.post(path, headers=headers, json=stop.model_dump(mode='json'))
            assert stopped.status_code == 200 and stopped.json()['phase'] == 'stopping'
            assert cancel.is_set()
            before_retry = conversations.get(cid)['revision']
            repeated = await client.post(path, headers=headers, json=stop.model_dump(mode='json'))
            assert repeated.status_code == 200 and not repeated.json()['stop_errors']
            assert conversations.get(cid)['revision'] == before_retry
        else:
            # An interrupted caller committed Stop before advancing cancellation.
            records.control(prior['inquiry_id'], stop, track_stop=phase != 'legacy')
        refused = await client.post(parent, headers=headers, json=followup)
        assert refused.status_code == 409
        if attempt:
            store.finish_attempt(attempt['attempt_id'], state=AttemptState.interrupted,
                failure_kind='operator_interruption', error_text='Planted process settled after cancellation.')
        if phase == 'queued':
            replacement = InquirySupervisor(store, SimpleNamespace(boot_id='new-stop-owner'))
            assert replacement.has_work()
            await asyncio.wait_for(replacement._run(), 5)
            assert records.get(prior['inquiry_id'])['phase'] == 'stopped'
        acknowledged = await client.post(path, headers=headers, json=stop.model_dump(mode='json'))
        assert acknowledged.status_code == 200 and acknowledged.json()['phase'] == 'stopped'
        admitted = await client.post(parent, headers=headers, json=followup)
        assert admitted.status_code == 200
        pending = conversations.get(cid)['pending']
        assert pending['round_id'] == retained['round_id'] and pending['state'] == 'needs_attention'
        if role == 'respondent':
            service = ConversationService(store)
            preview = service.preview(cid, policy='portable')
            following = service.seal(cid, continuation=ConversationContinue(expected_revision=preview['revision'],
                expected_preview_sha256=preview['preview_sha256'], idempotency_key='successor-owns-exact-round',
                policy='portable'))['invocation_id']
            new_attempt = store.create_attempt(following, 'successor-attempt', 'new-process', 2_000_000_000)
            store.mark_attempt_running(new_attempt['attempt_id'])
            successor_cancel = Event()
            app.state.supervisor._cancellations[new_attempt['attempt_id']] = successor_cancel
            replayed = await client.post(path, headers=headers, json=stop.model_dump(mode='json'))
            assert replayed.status_code == 200 and replayed.json() == acknowledged.json()
            assert not successor_cancel.is_set()
    assert admitted.json()['respondent_conversation_id'] == prior['respondent_conversation_id']
    assert admitted.json()['operator_conversation_id'] != prior['operator_conversation_id']


@pytest.mark.regression
@pytest.mark.asyncio
@pytest.mark.parametrize('new_work', ['new-round', 'continuation', 'queued-continuation'])
async def test_pending_stop_does_not_cancel_later_direct_owner_work(lattice_env, new_work):
    store = lattice_env['store']
    old, _ = setup_inquiry(lattice_env)
    records = InquiryStore(store)
    conversations = ConversationStore(store)
    service = ConversationService(store)
    cid = old['respondent_conversation_id']
    conversations.send(cid, ConversationSend(expected_revision=1,
        idempotency_key='older-work-at-stop', prompt='Keep the original questions.'))
    if new_work != 'queued-continuation':
        service.seal(cid)
    stop = records.control(old['inquiry_id'], InquiryControl(action='stop',
        idempotency_key='record-stop-before-caller-exit'), track_stop=True)
    assert stop['phase'] == 'stopping'
    conversations.interrupt(cid, ConversationMutation(expected_revision=conversations.get(cid)['revision'],
        idempotency_key='direct-owner-interrupt'))
    if new_work == 'new-round':
        conversations.withdraw(cid, ConversationMutation(expected_revision=conversations.get(cid)['revision'],
            idempotency_key='direct-owner-withdraw'))
        conversations.send(cid, ConversationSend(expected_revision=conversations.get(cid)['revision'],
            idempotency_key='direct-owner-next-round', prompt='This later work belongs to the owner.'))
        invocation = service.seal(cid)
    else:
        preview = service.preview(cid, policy='portable')
        invocation = service.seal(cid, continuation=ConversationContinue(expected_revision=preview['revision'],
            expected_preview_sha256=preview['preview_sha256'], idempotency_key='direct-owner-continuation',
            policy='portable'))
    attempt = store.create_attempt(invocation['invocation_id'], 'later-owner', 'fake-process', 2_000_000_000)
    store.mark_attempt_running(attempt['attempt_id'])

    cancelled = []

    async def cancel(identity):
        cancelled.append(identity)

    owner = InquiryOperator(store, SimpleNamespace(cancel=cancel))
    await owner.step(old['inquiry_id'])
    assert not cancelled
    assert records.get(old['inquiry_id'])['phase'] == 'stopped'
    assert store.get_attempt(attempt['attempt_id'])['state'] == 'running'


@pytest.mark.regression
@pytest.mark.asyncio
@pytest.mark.parametrize('delegated', [False, True])
@pytest.mark.parametrize('legacy', [False, True])
async def test_group_stop_does_not_cancel_later_owner_continuation(lattice_env, delegated, legacy):
    store = lattice_env['store']
    group, _ = setup_group(lattice_env, count=1)
    supervisor = Supervisor()
    operator = InquiryGroupOperator(store, supervisor)
    if delegated:
        await delegate(operator, group)
    cid = group['members'][0]['respondent_conversation_id']
    conversations = ConversationStore(store)
    service = ConversationService(store)
    conversations.send(cid, ConversationSend(expected_revision=1,
        idempotency_key='old-question-at-group-stop', prompt='Retain the original question.'))
    service.seal(cid)
    if legacy:
        # The old format persisted a control without a cancellation scope.
        with store.transaction() as conn:
            store._event(conn, project_id=group['request']['project_id'], event_type='inquiry-group.control',
                subject_type='inquiry-group', subject_id=group['group_id'], payload={'action': 'stop', 'key': 'older-stop'})
    else:
        operator.groups.control(group['group_id'], InquiryControl(action='stop', idempotency_key='initial-group-stop'))
    conversations.interrupt(cid, ConversationMutation(expected_revision=conversations.get(cid)['revision'],
        idempotency_key='direct-owner-interrupt'))
    preview = service.preview(cid, policy='portable')
    following = service.seal(cid, continuation=ConversationContinue(expected_revision=preview['revision'],
        expected_preview_sha256=preview['preview_sha256'], idempotency_key='later-direct-owner-continuation',
        policy='portable'))
    attempt = store.create_attempt(following['invocation_id'], 'later-owner', 'fake-process', 2_000_000_000)
    store.mark_attempt_running(attempt['attempt_id'])
    await operator.step(group['group_id'])
    assert not supervisor.cancelled
    assert operator.groups.get(group['group_id'])['stop_acknowledged']
    assert store.get_attempt(attempt['attempt_id'])['state'] == 'running'


@pytest.mark.regression
@pytest.mark.asyncio
async def test_group_stop_includes_durable_asker_whose_member_link_was_not_acknowledged(lattice_env):
    store = lattice_env['store']
    group, _ = setup_group(lattice_env, count=1)
    supervisor = Supervisor()
    operator = InquiryGroupOperator(store, supervisor)
    member = group['members'][0]
    request = group['request']
    child = operator.inquiries.create(InquiryCreate(project_id=request['project_id'], owning_task_ref=request['owning_task_ref'],
        authorization=request['authorization'], assignment=member['assignment'], operator_route=member['operator_route'],
        respondent_conversation_id=member['respondent_conversation_id'], idempotency_key='child-before-link'),
        supervising_group_id=group['group_id'])
    cid = child['operator_conversation_id']
    ConversationStore(store).send(cid, ConversationSend(expected_revision=1,
        idempotency_key='unlinked-owned-asker-work', prompt='This admitted asker already belongs to the group.'))
    invocation = ConversationService(store).seal(cid)['invocation_id']
    attempt = store.create_attempt(invocation, 'unlinked-owner', 'fake-process', 2_000_000_000)
    store.mark_attempt_running(attempt['attempt_id'])
    operator.groups.control(group['group_id'], InquiryControl(action='stop', idempotency_key='stop-owned-unlinked'))
    assert not await operator.step(group['group_id'])
    assert supervisor.cancelled == [attempt['attempt_id']]
    assert operator.inquiries.get(child['inquiry_id'])['state'] == 'stopped'
    assert not operator.groups.get(group['group_id'])['stop_acknowledged']
    store.finish_attempt(attempt['attempt_id'], state=AttemptState.interrupted,
        failure_kind='operator_interruption', error_text='Planted stop settled.')
    assert await operator.step(group['group_id'])
    assert operator.groups.get(group['group_id'])['stop_acknowledged']


@pytest.mark.regression
@pytest.mark.asyncio
async def test_group_stop_retries_owned_cancellation_without_duplicate_interrupt(lattice_env):
    store = lattice_env['store']
    group, _ = setup_group(lattice_env, count=1)
    supervisor = Supervisor()
    operator = InquiryGroupOperator(store, supervisor)
    cid = group['members'][0]['respondent_conversation_id']
    conversations = ConversationStore(store)
    conversations.send(cid, ConversationSend(expected_revision=1,
        idempotency_key='group-cancel-owned-question', prompt='Retain the pending request.'))
    invocation = ConversationService(store).seal(cid)['invocation_id']
    attempt = store.create_attempt(invocation, 'owned-at-stop', 'fake-process', 2_000_000_000)
    store.mark_attempt_running(attempt['attempt_id'])
    operator.groups.control(group['group_id'], InquiryControl(action='stop', idempotency_key='group-stop-owner'))
    await operator.step(group['group_id'])
    revision = conversations.get(cid)['revision']
    replacement = InquiryGroupOperator(store, supervisor)
    await replacement.step(group['group_id'])
    state = replacement.groups.get(group['group_id'])
    assert not state['stop_failures'] and not state['stop_acknowledged']
    assert supervisor.cancelled == [attempt['attempt_id']] * 2
    assert conversations.get(cid)['revision'] == revision


@pytest.mark.regression
@pytest.mark.asyncio
async def test_member_stop_replay_does_not_cancel_later_direct_work(lattice_env):
    store = lattice_env['store']
    group, _ = setup_group(lattice_env, count=1)
    supervisor = Supervisor()
    operator = InquiryGroupOperator(store, supervisor)
    assigned = await delegate(operator, group)
    child = InquiryStore(store).get(assigned['inquiry_id'])
    cid = child['respondent_conversation_id']
    stop = InquiryGroupAction(operation='member_stop', member='m0',
        expected_member_cursor=child['event_cursor'], rationale='Stop the asker and its current work.')
    await operator.act(group['group_id'], stop, key='same-member-stop')
    conversations = ConversationStore(store)
    conversations.send(cid, ConversationSend(expected_revision=1,
        idempotency_key='later-direct-question', prompt='My later direct question.'))
    invocation = ConversationService(store).seal(cid)['invocation_id']
    attempt = store.create_attempt(invocation, 'direct-after-stop', 'fake-process', 2_000_000_000)
    store.mark_attempt_running(attempt['attempt_id'])
    await operator.act(group['group_id'], stop, key='same-member-stop')
    assert not supervisor.cancelled


@pytest.mark.contract
@pytest.mark.parametrize('reuse_as', ['respondent', 'operator'])
def test_historical_operator_conversation_cannot_acquire_another_assignment(lattice_env, reuse_as):
    old, request = setup_inquiry(lattice_env)
    records = InquiryStore(lattice_env['store'])
    settle(records, old['inquiry_id'])
    field = 'respondent_conversation_id' if reuse_as == 'respondent' else 'operator_conversation_id'
    with pytest.raises(LatticeConflict, match='already controlled|operator conversation'):
        records.create(successor(request, **{field: old['operator_conversation_id']}))


@pytest.mark.regression
@pytest.mark.asyncio
@pytest.mark.parametrize('terminal', ['completed', 'stopped'])
async def test_new_group_can_assign_same_respondent_after_old_group_releases_it(lattice_env, terminal):
    env = lattice_env
    old, request = setup_group(env, count=1)
    op = InquiryGroupOperator(env['store'], Supervisor())
    assigned = await delegate(op, old)
    old_inquiry_id = assigned['inquiry_id']
    settle(op.inquiries, old_inquiry_id)
    groups = InquiryGroupStore(env['store'])
    if terminal == 'completed':
        groups.append(old['group_id'], 'settled', {'state': 'completed',
            'content': 'Original group report.'}, 'original-group-report')
    else:
        groups.control(old['group_id'], InquiryControl(action='stop', idempotency_key='stop-original-group'))
    value = request.model_copy(update={'idempotency_key': 'followup-group'})
    if terminal == 'stopped':
        with pytest.raises(LatticeConflict, match='already supervised'):
            groups.create(value)
        assert await op.step(old['group_id'])
        assert groups.get(old['group_id'])['stop_acknowledged']
        groups.control(old['group_id'], InquiryControl(action='stop', idempotency_key='repeat-acknowledged-stop'))
    closed = groups.get(old['group_id'])
    new = groups.create(value)
    result = await delegate(op, new)
    assert result['inquiry_id'] != old_inquiry_id
    current = op.inquiries.get(result['inquiry_id'])
    assert current['respondent_conversation_id'] == old['members'][0]['respondent_conversation_id']
    assert current['supervising_group_id'] == new['group_id']
    assert groups.get(old['group_id']) == closed


@pytest.mark.regression
@pytest.mark.asyncio
async def test_stopped_group_releases_interrupted_round_only_after_cancellation_settles(lattice_env, monkeypatch):
    env = lattice_env
    store = env['store']
    previous, request = setup_group(env, count=1)
    old_roles = InquiryGroupOperator(store, Supervisor())
    old_child = await delegate(old_roles, previous)
    old_id = previous['group_id']
    cid = previous['members'][0]['respondent_conversation_id']
    conversations = ConversationStore(store)
    conversations.send(cid, ConversationSend(expected_revision=1, idempotency_key='remember-first',
        prompt='Return the original proposal.'))
    responses = []
    provider(env, cid, 'The first proposal is retained.', responses)
    accepted = conversations.get(cid)['rounds'][0]
    pending = conversations.send(cid, ConversationSend(expected_revision=conversations.get(cid)['revision'],
        idempotency_key='interrupted-followup', prompt='Keep investigating this exact question.'))
    invocation = ConversationService(store).seal(cid)['invocation_id']
    attempt = store.create_attempt(invocation, 'interrupted-owner', 'old-process', 2_000_000_000)
    store.mark_attempt_running(attempt['attempt_id'])
    parent = '/api/v1/inquiry-groups'
    stop = {'action': 'stop', 'idempotency_key': 'release-after-interruption'}
    followup = request.model_copy(update={'idempotency_key': 'take-over-retained-interruption'})
    headers = {'Authorization': 'Bearer ' + ensure_cli_token(env['config'].operator_token)}

    app = create_app(env['config'])
    monkeypatch.setattr(app.state.supervisor.inquiries, 'start', lambda: None)
    cancel = Event()
    app.state.supervisor._cancellations[attempt['attempt_id']] = cancel
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://127.0.0.1:9010') as client:
        stopped = await client.post(f'{parent}/{old_id}/control', headers=headers, json=stop)
        assert stopped.status_code == 200 and stopped.json()['state'] == 'stopped'
        assert cancel.is_set() and not stopped.json()['stop_acknowledged']
        refused = await client.post(parent, headers=headers, json=followup.model_dump(mode='json'))
        assert refused.status_code == 409
    store.finish_attempt(attempt['attempt_id'], state=AttemptState.interrupted,
        failure_kind='operator_interruption', error_text='Planted process settled after cancellation.')

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://127.0.0.1:9010') as client:
        settled = await client.post(f'{parent}/{old_id}/control', headers=headers, json=stop)
        assert settled.status_code == 200 and settled.json()['stop_acknowledged']
        admitted = await client.post(parent, headers=headers, json=followup.model_dump(mode='json'))
        assert admitted.status_code == 200
        reopened = await client.post(f'{parent}/{old_id}/control', headers=headers,
            json={'action': 'resume', 'idempotency_key': 'do-not-reopen-old'})
        assert reopened.status_code == 409
    chosen = await delegate(InquiryGroupOperator(store, Supervisor()), admitted.json())
    records = InquiryStore(store)
    child = records.get(chosen['inquiry_id'])
    assert child['inquiry_id'] != old_child['inquiry_id']
    assert child['respondent_conversation_id'] == cid
    assert records.get(old_child['inquiry_id'])['state'] == 'stopped'
    asker = InquiryOperator(store, NoProviderSupervisor())
    gateway, scope = await actor(env, child, asker)
    retained = conversations.get(cid)
    assert retained['pending']['round_id'] == pending['round_id']
    assert retained['pending']['state'] == 'needs_attention'
    result = await gateway.invoke(scope, InquiryGatewayRequest(request_id='continue-owned-request',
        expected_respondent_revision=retained['revision'],
        action=InquiryAction(operation='continue', rationale='Continue the retained interrupted question.')))
    assert result['round_id'] == pending['round_id']
    rounds = conversations.get(cid)['rounds']
    assert len(rounds) == 2 and rounds[0] == accepted
    assert rounds[1]['request_sha256'] == retained['rounds'][1]['request_sha256']
    assert [entry['invocation_id'] for entry in rounds[1]['executions']] == [invocation, result['invocation_id']]


@pytest.mark.contract
@pytest.mark.asyncio
@pytest.mark.parametrize('state', ['active', 'paused', 'needs_attention'])
async def test_closed_member_cannot_escape_a_group_with_live_cancellation_authority(lattice_env, state):
    env = lattice_env
    group, _ = setup_group(env, count=1)
    op = InquiryGroupOperator(env['store'], Supervisor())
    assigned = await delegate(op, group)
    records = InquiryStore(env['store'])
    old = records.get(assigned['inquiry_id'])
    settle(records, old['inquiry_id'])
    if state == 'paused':
        op.groups.control(group['group_id'], InquiryControl(action='pause', idempotency_key='pause-group'))
    elif state == 'needs_attention':
        op.groups.append(group['group_id'], 'settled', {'state': state,
            'content': 'An unresolved supervising request.'}, 'group-attention')
    with pytest.raises(LatticeConflict, match='already supervised'):
        records.create(successor(InquiryCreate.model_validate(old['request'])))


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_old_native_actor_stays_closed_while_new_actor_follows_up(lattice_env):
    env = lattice_env
    old = setup_native(env)
    records = InquiryStore(env['store'])
    conversations = ConversationStore(env['store'])
    cid = old['respondent_conversation_id']
    op = InquiryOperator(env['store'], NoProviderSupervisor())
    gateway, old_scope = await actor(env, old, op)
    finish = InquiryGatewayRequest(request_id='finish-original', expected_respondent_revision=1,
        action=InquiryAction(operation='finish', content='Original completed result.', rationale='Assignment fulfilled.'))
    accepted = await gateway.invoke(old_scope, finish)
    new = records.create(successor(InquiryCreate.model_validate(old['request'])))
    new_gateway, new_scope = await actor(env, new, op)
    assert new_gateway.scope_for_attempt(new_scope[2]) == new_scope
    with pytest.raises(LatticeConflict, match='not active'):
        await gateway.invoke(old_scope, InquiryGatewayRequest(request_id='stale-new-question',
            expected_respondent_revision=1, action=InquiryAction(operation='send',
                content='Stale controller question.', rationale='Should be rejected.')))
    assert await gateway.invoke(old_scope, finish) == accepted
    await new_gateway.invoke(new_scope, InquiryGatewayRequest(request_id='followup-question',
        expected_respondent_revision=1, action=InquiryAction(operation='send',
            content='New explicitly assigned question.', rationale='Continue the inquiry.')))
    current = conversations.get(cid)
    pending = next(row for row in current['rounds'] if row['round_id'] == current['pending']['round_id'])
    assert pending['request']['prompt'] == 'New explicitly assigned question.'
    complete(env, old_scope)
    complete(env, new_scope)


@pytest.mark.oracle
def test_admission_rechecks_succession_under_the_writer_boundary(lattice_env, monkeypatch):
    old, request = setup_inquiry(lattice_env)
    records = InquiryStore(lattice_env['store'])
    settle(records, old['inquiry_id'])
    original = records._operator_role
    winner = {}

    def race(*args, **kwargs):
        monkeypatch.setattr(records, '_operator_role', original)
        winner.update(records.create(successor(request, idempotency_key='racing-assignment')))
        return original(*args, **kwargs)

    monkeypatch.setattr(records, '_operator_role', race)
    with pytest.raises(LatticeConflict, match='already controlled'):
        records.create(successor(request))
    active = [item for item in records.list() if item['state'] == 'active']
    assert [item['inquiry_id'] for item in active] == [winner['inquiry_id']]


@pytest.mark.regression
@pytest.mark.asyncio
async def test_group_scope_survives_lost_member_link_acknowledgment(lattice_env, monkeypatch):
    env = lattice_env
    group, _ = setup_group(env, count=1)
    op = InquiryGroupOperator(env['store'], Supervisor())
    original = op.groups.append

    def lose_link(group_id, kind, *args, **kwargs):
        if kind == 'member-linked':
            raise RuntimeError('lost member-link acknowledgment')
        return original(group_id, kind, *args, **kwargs)

    monkeypatch.setattr(op.groups, 'append', lose_link)
    with pytest.raises(RuntimeError, match='lost member-link'):
        await delegate(op, group)
    retained, = op.inquiries.list()
    op.groups.control(group['group_id'], InquiryControl(action='pause', idempotency_key='pause-before-link'))
    assert not await InquiryOperator(env['store'], NoProviderSupervisor()).step(retained['inquiry_id'])
    monkeypatch.setattr(op.groups, 'append', original)
    op.groups.control(group['group_id'], InquiryControl(action='resume', idempotency_key='resume-link'))
    linked = await delegate(op, group)
    assert linked['inquiry_id'] == retained['inquiry_id']
    assert len(op.inquiries.list()) == 1
