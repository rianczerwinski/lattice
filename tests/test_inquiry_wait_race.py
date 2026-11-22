"""A completed answer must not disappear between observing it and waiting.

Real stores and gateway admissions preserve the race; only model execution is
substituted. A replacement operator must also recover old wait receipts without
rewriting them or repeating the respondent's completed question.
"""
import json

import pytest

from lattice.conversation_contracts import ConversationSend
from lattice.conversations import ConversationStore
from lattice.inquiries import InquiryOperator, InquiryStore
from lattice.inquiry_contracts import InquiryAction
from lattice.inquiry_gateway import InquiryGatewayRequest
from test_inquiries import NoProviderSupervisor, provider, setup_inquiry
from test_inquiry_native import actor, complete, setup


def answer(env, inquiry):
    conversations = ConversationStore(env['store'])
    cid = inquiry['respondent_conversation_id']
    conversations.send(cid, ConversationSend(expected_revision=conversations.get(cid)['revision'],
        idempotency_key='one-question', prompt='One retained question.'))
    observed = conversations.get(cid)['revision']
    provider(env, cid, 'One retained answer.', [])
    return observed


@pytest.mark.regression
@pytest.mark.asyncio
@pytest.mark.parametrize('explicit,changed,legacy', [
    (True, True, False), (False, True, False),
    (True, False, False), (False, False, False),
    (True, True, True), (False, True, True),
])
async def test_native_wait_uses_observed_revision_across_admission_and_restart(lattice_env, explicit, changed, legacy):
    env = lattice_env
    inquiry = setup(env)
    iid = inquiry['inquiry_id']
    op = InquiryOperator(env['store'], NoProviderSupervisor())
    gateway, scope = await actor(env, inquiry, op)
    # Capture the queued revision, then complete the response before wait admission.
    observed = answer(env, inquiry) if changed else 1
    if legacy:
        async def old_wait(iid, inquiry, decision):
            current = ConversationStore(env['store']).get(inquiry['respondent_conversation_id'])
            InquiryStore(env['store']).append(iid, 'action-result', {'key': decision['key'],
                'result': {'revision': current['revision'], 'waiting': True}}, decision['key'] + ':action:result')
        gateway.operator._act = old_wait
    request = InquiryGatewayRequest(request_id='wait-at-observed-cut',
        expected_respondent_revision=observed if explicit else None,
        action=InquiryAction(operation='wait', rationale='Yield until the respondent changes.'))
    receipt = await gateway.invoke(scope, request)
    if not legacy:
        assert receipt['after_revision'] == (observed if explicit else 1)
        assert receipt['waiting'] is (not changed)
    assert await gateway.invoke(scope, request) == receipt
    complete(env, scope)
    before = InquiryStore(env['store']).events(iid)
    replacement = InquiryOperator(env['store'], NoProviderSupervisor())
    if not changed:
        assert not await replacement.step(iid)
        assert not await replacement.step(iid)
        answer(env, inquiry)
    assert await replacement.step(iid), 'unseen completed answer was swallowed by wait admission'
    assert not await replacement.step(iid)
    after = InquiryStore(env['store']).events(iid)
    assert [e for e in after if e['event_type'] == 'inquiry.action-result'] == [
        e for e in before if e['event_type'] == 'inquiry.action-result']
    requests = [e['payload'] for e in after if e['event_type'] == 'inquiry.operator-request']
    assert len(requests) == 2 and 'One retained answer.' in requests[-1]['request']['prompt']
    respondent = ConversationStore(env['store']).get(inquiry['respondent_conversation_id'])
    assert len(respondent['rounds']) == 1 and respondent['rounds'][0]['response'] == 'One retained answer.'


@pytest.mark.regression
@pytest.mark.asyncio
async def test_unacknowledged_wait_recovers_from_delivered_cut(lattice_env):
    env = lattice_env
    inquiry = setup(env)
    iid = inquiry['inquiry_id']
    op = InquiryOperator(env['store'], NoProviderSupervisor())
    gateway, scope = await actor(env, inquiry, op)
    answer(env, inquiry)
    # The intent survives, but the action receipt is lost before persistence.
    append = gateway.operator.inquiries.append
    def lost_ack(iid, kind, payload, key):
        if kind == 'action-result':
            raise RuntimeError('planted lost wait receipt')
        return append(iid, kind, payload, key)
    gateway.operator.inquiries.append = lost_ack
    with pytest.raises(RuntimeError, match='planted lost wait receipt'):
        await gateway.invoke(scope, InquiryGatewayRequest(request_id='lost-wait',
            action=InquiryAction(operation='wait', rationale='Yield at the delivered cut.')))
    complete(env, scope)
    replacement = InquiryOperator(env['store'], NoProviderSupervisor())
    assert await replacement.step(iid)  # Reconcile the same admitted intent.
    results = [e['payload']['result'] for e in InquiryStore(env['store']).events(iid)
        if e['event_type'] == 'inquiry.action-result']
    assert len(results) == 1 and results[0]['after_revision'] == 1 and not results[0]['waiting']
    assert await replacement.step(iid)  # Deliver the completed answer, never send it again.
    respondent = ConversationStore(env['store']).get(inquiry['respondent_conversation_id'])
    assert len(respondent['rounds']) == 1 and respondent['rounds'][0]['response'] == 'One retained answer.'


@pytest.mark.regression
@pytest.mark.asyncio
@pytest.mark.parametrize('changed_before_action', [True, False])
async def test_structured_wait_uses_delivered_revision_not_action_time_head(lattice_env, changed_before_action):
    env = lattice_env
    inquiry, _ = setup_inquiry(env)
    iid = inquiry['inquiry_id']
    op = InquiryOperator(env['store'], NoProviderSupervisor())
    assert await op.step(iid)
    assert not await op.step(iid)
    provider(env, inquiry['operator_conversation_id'], json.dumps({
        'operation': 'wait', 'rationale': 'Wait for a new answer.'}), [])
    assert await op.step(iid)  # Retain decision bound to the delivered revision.
    if changed_before_action:
        answer(env, inquiry)
    assert await op.step(iid)  # Admit wait after the answer, if already completed.
    replacement = InquiryOperator(env['store'], NoProviderSupervisor())
    if not changed_before_action:
        assert not await replacement.step(iid)
        answer(env, inquiry)
    assert await replacement.step(iid), 'structured wait swallowed a completed answer'
    requests = [e['payload'] for e in InquiryStore(env['store']).events(iid)
        if e['event_type'] == 'inquiry.operator-request']
    assert len(requests) == 2 and 'One retained answer.' in requests[-1]['request']['prompt']
