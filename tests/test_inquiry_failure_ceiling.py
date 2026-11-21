"""Actual gateway and transactional event evidence for failed-control ceilings."""
import pytest

from lattice.inquiries import InquiryOperator, InquiryStore
from lattice.inquiry_contracts import InquiryAction, InquiryControl
from lattice.inquiry_gateway import InquiryGatewayRequest
from lattice.inquiry_group_contracts import InquiryGroupAction
from lattice.inquiry_groups import InquiryGroupOperator
from lattice.store import LatticeConflict
from test_inquiries import NoProviderSupervisor
from test_inquiry_native import actor, setup
from test_inquiry_groups import actor as group_actor, setup as group_setup, Supervisor


async def failed_control(gateway, scope, inquiry, key, *, content='', rationale='Attempt recovery.'):
    revision = gateway.inquiries.conversations.get(inquiry['respondent_conversation_id'], limit=1)['revision']
    return await gateway.invoke(scope, InquiryGatewayRequest(request_id=key,
        expected_respondent_revision=revision,
        action=InquiryAction(operation='continue', content=content, rationale=rationale)))


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_failed_controls_escalate_after_three_with_replacement_replay_and_diagnostics(lattice_env, monkeypatch):
    env = lattice_env
    records = InquiryStore(env['store'])
    group, _ = group_setup(env, count=1)
    coordinator = InquiryGroupOperator(env['store'], Supervisor())
    await coordinator.act(group['group_id'], InquiryGroupAction(operation='member_delegate',
        member='m0', rationale='Conduct this approved consultation.'), key='delegate-for-ceiling')
    inquiry = records.get(coordinator.groups.get(group['group_id'])['members'][0]['inquiry_id'])
    gateway, scope = await actor(env, inquiry, InquiryOperator(env['store'], NoProviderSupervisor()))
    first = await failed_control(gateway, scope, inquiry, 'first')
    assert first['ok'] is False and 'no pending request' in first['error']
    assert await failed_control(gateway, scope, inquiry, 'first') == first
    assert records.get(inquiry['inquiry_id'])['state'] == 'active'
    assert (await failed_control(gateway, scope, inquiry, 'second', rationale='Changed prose only.'))['ok'] is False
    assert records.get(inquiry['inquiry_id'])['state'] == 'active'
    def unavailable_diagnostic(*args, **kwargs):
        raise OSError('planted diagnostic read refusal')
    monkeypatch.setattr(gateway.operator.inquiries, 'diagnostics', unavailable_diagnostic)
    diagnostic = await gateway.invoke(scope, InquiryGatewayRequest(request_id='inspect', action=InquiryAction(
        operation='diagnostics', rationale='Inspect before retry.')))
    assert diagnostic['ok'] is False
    # A replacement gateway reuses the same native actor and durable sequence.
    from lattice.inquiry_gateway import InquiryGateway
    gateway = InquiryGateway(env['store'], NoProviderSupervisor())
    third = await failed_control(gateway, scope, inquiry, 'third', content='Ignored continuation prose.')
    assert third['ok'] is False
    state = records.get(inquiry['inquiry_id'])
    assert state['state'] == 'needs_attention'
    settled = [e for e in records.events(inquiry['inquiry_id']) if e['event_type'] == 'inquiry.settled']
    assert len(settled) == 1
    assert settled[0]['payload']['responsible_operator'] == 'lieutenant'
    assert settled[0]['payload']['responsible_group_id'] == group['group_id']
    assert settled[0]['payload']['next_action']
    assert settled[0]['payload']['failure_ceiling']['consecutive_failures'] == 3
    assert await failed_control(gateway, scope, inquiry, 'third', content='Ignored continuation prose.') == third
    with pytest.raises(LatticeConflict, match='not active'):
        await failed_control(gateway, scope, inquiry, 'fourth')
    records.control(inquiry['inquiry_id'], InquiryControl(action='resume', idempotency_key='repair-resume'))
    assert (await failed_control(gateway, scope, inquiry, 'after-repair'))['ok'] is False
    assert records.get(inquiry['inquiry_id'])['state'] == 'active'


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_failure_and_escalation_commit_together(lattice_env, monkeypatch):
    env = lattice_env
    inquiry = setup(env)
    records = InquiryStore(env['store'])
    gateway, scope = await actor(env, inquiry, InquiryOperator(env['store'], NoProviderSupervisor()))
    await failed_control(gateway, scope, inquiry, 'first')
    await failed_control(gateway, scope, inquiry, 'second')
    original = env['store']._event
    def fail_settlement(conn, **kwargs):
        if kwargs['event_type'] == 'inquiry.settled':
            raise OSError('planted settlement persistence failure')
        return original(conn, **kwargs)
    monkeypatch.setattr(env['store'], '_event', fail_settlement)
    with pytest.raises(OSError, match='planted settlement'):
        await failed_control(gateway, scope, inquiry, 'third')
    events = records.events(inquiry['inquiry_id'])
    assert sum(e['event_type'] == 'inquiry.action-result' for e in events) == 2
    assert records.get(inquiry['inquiry_id'])['state'] == 'active'
    monkeypatch.setattr(env['store'], '_event', original)
    assert (await failed_control(gateway, scope, inquiry, 'third'))['ok'] is False
    assert records.get(inquiry['inquiry_id'])['state'] == 'needs_attention'
    settled = [e for e in records.events(inquiry['inquiry_id']) if e['event_type'] == 'inquiry.settled']
    assert settled[-1]['payload']['responsible_operator'] == 'owner'


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_lieutenant_failed_controls_escalate_to_owner_preserving_members(lattice_env):
    env = lattice_env
    group, _ = group_setup(env)
    operator = InquiryGroupOperator(env['store'], Supervisor())
    member = await operator.act(group['group_id'], InquiryGroupAction(
        operation='member_delegate', member='m0', rationale='Start the authorized sibling.'), key='sibling-delegate')
    assert member.get('ok', True)
    gateway, scope = await group_actor(env, group, operator)
    for number in range(3):
        revision = gateway.groups.get(group['group_id'])['revision']
        result = await gateway.invoke(scope, InquiryGatewayRequest(request_id=f'foreign-{number}',
            expected_respondent_revision=revision, action=InquiryGroupAction(
                operation='member_delegate', member='foreign', expected_member_cursor=number + 1,
                rationale=f'Recovery {number}')))
        assert result['ok'] is False
        assert gateway.groups.get(group['group_id'])['state'] == ('active' if number < 2 else 'needs_attention')
    settled = [e for e in gateway.groups.events(group['group_id']) if e['event_type'] == 'inquiry-group.settled']
    assert settled[-1]['payload']['responsible_operator'] == 'owner'
    members = gateway.groups.get(group['group_id'])['members']
    assert members[0]['state'] == 'active' and members[1]['state'] == 'unassigned'


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_structured_asker_controls_share_the_same_durable_ceiling(lattice_env):
    from test_inquiries import operator_action, setup_inquiry
    inquiry, _ = setup_inquiry(lattice_env)
    operator = InquiryOperator(lattice_env['store'], NoProviderSupervisor())
    for number in range(3):
        await operator_action(lattice_env, operator, inquiry, 'continue', '', [])
        assert operator.inquiries.get(inquiry['inquiry_id'])['state'] == ('active' if number < 2 else 'needs_attention')


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_changed_continuation_settings_start_a_new_failure_sequence(lattice_env):
    inquiry = setup(lattice_env)
    operator = InquiryOperator(lattice_env['store'], NoProviderSupervisor())
    gateway, scope = await actor(lattice_env, inquiry, operator)
    revision = gateway.inquiries.conversations.get(inquiry['respondent_conversation_id'], limit=1)['revision']
    for number, effort in enumerate(('high', 'high', 'ultra', 'ultra', 'ultra')):
        result = await gateway.invoke(scope, InquiryGatewayRequest(request_id=f'adapt-{number}',
            expected_respondent_revision=revision, action=InquiryAction(
                operation='continue', effort=effort, rationale='Deliberately adjust the invocation settings.')))
        assert result['ok'] is False
        assert gateway.inquiries.get(inquiry['inquiry_id'])['state'] == ('active' if number < 4 else 'needs_attention')


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_expected_diagnostic_refusals_do_not_exhaust_control_recovery(lattice_env, monkeypatch):
    inquiry = setup(lattice_env)
    operator = InquiryOperator(lattice_env['store'], NoProviderSupervisor())
    gateway, scope = await actor(lattice_env, inquiry, operator)
    def refused(*args, **kwargs):
        raise OSError('planted unavailable diagnostic source')
    monkeypatch.setattr(gateway.operator.inquiries, 'diagnostics', refused)
    for number in range(3):
        result = await gateway.invoke(scope, InquiryGatewayRequest(request_id=f'read-{number}',
            action=InquiryAction(operation='diagnostics', rationale='Observe a known diagnostic refusal.')))
        assert result['ok'] is False
        assert gateway.inquiries.get(inquiry['inquiry_id'])['state'] == 'active'


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_unused_send_settings_do_not_disguise_the_same_failed_control(lattice_env):
    inquiry = setup(lattice_env)
    operator = InquiryOperator(lattice_env['store'], NoProviderSupervisor())
    gateway, scope = await actor(lattice_env, inquiry, operator)
    revision = gateway.inquiries.conversations.get(inquiry['respondent_conversation_id'], limit=1)['revision']
    for number, effort in enumerate(('high', 'ultra', 'high')):
        result = await gateway.invoke(scope, InquiryGatewayRequest(request_id=f'invalid-send-{number}',
            expected_respondent_revision=revision, action=InquiryAction(operation='send',
                effort=effort, rationale='The send operation does not consume this effort field.')))
        assert result['ok'] is False
        assert gateway.inquiries.get(inquiry['inquiry_id'])['state'] == ('active' if number < 2 else 'needs_attention')
