"""The cockpit must distinguish deliberate waiting from runnable asker work."""
import pytest

from lattice.inquiries import InquiryOperator, InquiryStore
from lattice.inquiry_contracts import InquiryAction, InquiryControl
from lattice.inquiry_gateway import InquiryGatewayRequest
from test_inquiries import NoProviderSupervisor, operator_action, setup_inquiry
from test_inquiry_native import actor, complete, setup
from test_inquiry_wait_race import answer


@pytest.mark.regression
@pytest.mark.asyncio
@pytest.mark.parametrize('explicit', [True, False])
async def test_delivery_ack_and_information_do_not_hide_a_native_wait(lattice_env, explicit):
    env = lattice_env
    inquiry = setup(env)
    iid = inquiry['inquiry_id']
    records = InquiryStore(env['store'])
    op = InquiryOperator(env['store'], NoProviderSupervisor())
    gateway, scope = await actor(env, inquiry, op)
    await gateway.invoke(scope, InquiryGatewayRequest(request_id='wait',
        expected_respondent_revision=1 if explicit else None,
        action=InquiryAction(operation='wait', rationale='No new respondent input yet.')))
    await gateway.invoke(scope, InquiryGatewayRequest(request_id='read-after-wait',
        action=InquiryAction(operation='read', rationale='Inspect the retained scoped view.')))
    complete(env, scope)
    assert not await op.step(iid)  # Records the delivery acknowledgment, then yields.
    assert records.get(iid)['last_event']['kind'] == 'inquiry.delivery-ack'
    assert records.get(iid)['phase'] == 'waiting'
    records.control(iid, InquiryControl(action='pause', idempotency_key='visible-pause'))
    assert records.get(iid)['phase'] == 'paused'
    records.control(iid, InquiryControl(action='resume', idempotency_key='visible-resume'))
    assert records.get(iid)['phase'] == 'waiting'
    assert not await op.step(iid)
    current = records.get(iid)
    records.direct(iid, content='Reconsider the assignment before more waiting.',
        expected_event_cursor=current['event_cursor'], key='new-owner-direction')
    assert records.get(iid)['phase'] == 'operator_ready'
    assert await op.step(iid)
    assert not await op.step(iid)
    assert records.get(iid)['phase'] == 'asker_queued'


@pytest.mark.regression
@pytest.mark.asyncio
async def test_legacy_receipt_does_not_hide_an_unseen_completed_answer(lattice_env):
    env = lattice_env
    inquiry = setup(env)
    iid = inquiry['inquiry_id']
    records = InquiryStore(env['store'])
    op = InquiryOperator(env['store'], NoProviderSupervisor())
    gateway, scope = await actor(env, inquiry, op)
    observed = answer(env, inquiry)
    async def legacy_wait(iid, inquiry, decision):
        current = op.conversations.get(inquiry['respondent_conversation_id'])
        records.append(iid, 'action-result', {'key': decision['key'],
            'result': {'revision': current['revision'], 'waiting': True}}, decision['key'] + ':result')
    gateway.operator._act = legacy_wait
    await gateway.invoke(scope, InquiryGatewayRequest(request_id='legacy-wait',
        expected_respondent_revision=observed,
        action=InquiryAction(operation='wait', rationale='Yield at the older observed revision.')))
    complete(env, scope)
    assert records.get(iid)['phase'] == 'operator_ready'
    assert await op.step(iid)
    assert not await op.step(iid)
    assert records.get(iid)['phase'] == 'asker_queued'


@pytest.mark.contract
@pytest.mark.asyncio
async def test_structured_wait_becomes_ready_when_the_answer_changes(lattice_env):
    env = lattice_env
    inquiry, _ = setup_inquiry(env)
    iid = inquiry['inquiry_id']
    records = InquiryStore(env['store'])
    op = InquiryOperator(env['store'], NoProviderSupervisor())
    await operator_action(env, op, inquiry, 'wait', '', [])
    assert records.get(iid)['phase'] == 'waiting'
    answer(env, inquiry)
    assert records.get(iid)['phase'] == 'operator_ready'
    assert await op.step(iid)
