"""Explicit new assignments retain respondent history without reviving old authority."""
import pytest

from lattice.conversation_contracts import ConversationSend
from lattice.conversations import ConversationStore
from lattice.inquiries import InquiryOperator, InquiryStore
from lattice.inquiry_contracts import InquiryAction, InquiryControl, InquiryCreate
from lattice.inquiry_gateway import InquiryGatewayRequest
from lattice.inquiry_groups import InquiryGroupOperator, InquiryGroupStore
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
