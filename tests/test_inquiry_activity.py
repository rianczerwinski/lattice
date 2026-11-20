"""Attempt state, not an admitted question, establishes working activity."""
import pytest

from lattice import LatticeStore
from lattice.contracts import AttemptState
from lattice.conversations import ConversationStore
from lattice.conversation_contracts import ConversationSend
from lattice.conversation_service import ConversationService
from lattice.inquiries import InquiryStore
from lattice.inquiry_contracts import InquiryControl
from test_inquiries import setup_inquiry


@pytest.mark.oracle
@pytest.mark.parametrize('role', ['asker', 'respondent'])
def test_queued_sealed_and_leased_requests_are_not_reported_as_running(lattice_env, role):
    env = lattice_env
    inquiry, _ = setup_inquiry(env)
    cid = inquiry['operator_conversation_id' if role == 'asker' else 'respondent_conversation_id']
    cs = ConversationStore(env['store'])
    records = InquiryStore(env['store'])
    for ordinal in (1, 2):
        cs.send(cid, ConversationSend(expected_revision=cs.get(cid)['revision'],
            idempotency_key=f'activity-{ordinal}', prompt=f'Question {ordinal}'))
        assert records.get(inquiry['inquiry_id'])['phase'] == role + '_queued'
        invocation = ConversationService(env['store']).seal(cid)['invocation_id']
        assert records.get(inquiry['inquiry_id'])['phase'] == role + '_queued'
        attempt = env['store'].create_attempt(invocation, f'activity-attempt-{ordinal}', 'activity-oracle', 2_000_000_000)
        assert records.get(inquiry['inquiry_id'])['phase'] == role + '_queued'
        env['store'].mark_attempt_running(attempt['attempt_id'])
        replacement = InquiryStore(LatticeStore(env['config']))
        assert replacement.get(inquiry['inquiry_id'])['phase'] == role + '_running'
        if ordinal == 1:
            env['store'].finish_successful_attempt(attempt['attempt_id'], response='Retained first result.',
                artifacts=[], journal_path='oracle', runtime_receipt={'oracle': 'completed'})
            assert records.get(inquiry['inquiry_id'])['phase'] == 'operator_ready'
        else:
            env['store'].finish_attempt(attempt['attempt_id'], state=AttemptState.failed,
                failure_kind='timeout', error_text='Planted native timeout.')
            assert records.get(inquiry['inquiry_id'])['phase'] == (
                'recovering_asker' if role == 'asker' else 'recovery_pending')
    records.control(inquiry['inquiry_id'], InquiryControl(action='pause', idempotency_key='activity-pause'))
    assert records.get(inquiry['inquiry_id'])['phase'] == 'paused'
