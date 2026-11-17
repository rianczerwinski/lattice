"""Native gateway authority and replay at the actual service/store boundaries."""
import pytest
from fastapi.testclient import TestClient

from lattice.contracts import AttemptState
from lattice.conversation_service import ConversationService
from lattice.inquiries import InquiryOperator, InquiryStore
from lattice.inquiry_contracts import InquiryAction
from lattice.inquiry_gateway import InquiryGateway, InquiryGatewayRequest
from lattice.security import OperatorSessions, ensure_cli_token
from lattice.server import create_app
from lattice.store import LatticeConflict
from test_inquiries import setup_inquiry, NoProviderSupervisor


def active_actor(env):
    inquiry, _ = setup_inquiry(env)
    op = InquiryOperator(env['store'], NoProviderSupervisor())
    import asyncio
    asyncio.run(op.step(inquiry['inquiry_id']))
    asyncio.run(op.step(inquiry['inquiry_id']))
    cid = inquiry['operator_conversation_id']
    invocation = ConversationService(env['store']).seal(cid)['invocation_id']
    attempt = env['store'].create_attempt(invocation, 'gateway-actor-attempt', 'oracle', 2_000_000_000)
    env['store'].mark_attempt_running(attempt['attempt_id'])
    rid = InquiryStore(env['store']).conversations.get(cid)['pending']['round_id']
    return inquiry, (inquiry['inquiry_id'], rid, attempt['attempt_id'])


@pytest.mark.contract
def test_inquiry_session_is_immutable_expiring_revocable_and_not_owner_authority():
    now = [100.0]
    sessions = OperatorSessions(clock=lambda: now[0], max_sessions=2)
    scope = ('inquiry_one', 'round_one', 'attempt_one')
    token = sessions.issue_inquiry(*scope, lifetime_seconds=2)
    assert sessions.inquiry_scope(token) == scope
    assert sessions.csrf_for(token) is None
    assert not sessions.valid(token, token)
    now[0] = 102.0
    assert sessions.inquiry_scope(token) is None
    fresh = sessions.issue_inquiry(*scope)
    sessions.revoke_inquiry(fresh)
    assert sessions.inquiry_scope(fresh) is None


@pytest.mark.oracle
def test_gateway_rechecks_actual_attempt_ownership(lattice_env):
    env = lattice_env
    inquiry, scope = active_actor(env)
    gateway = InquiryGateway(env['store'], NoProviderSupervisor())
    sessions = OperatorSessions()
    token = gateway.issue(sessions, scope)
    assert sessions.inquiry_scope(token) == scope
    with pytest.raises(LatticeConflict, match='active asker attempt'):
        gateway.issue(sessions, (scope[0], 'foreign-round', scope[2]))
    env['store'].finish_attempt(scope[2], state=AttemptState.interrupted, failure_kind='operator_interruption')
    with pytest.raises(LatticeConflict, match='active asker attempt'):
        gateway.validate_actor(scope)


@pytest.mark.oracle
def test_gateway_replacement_resolves_lost_send_acknowledgment(lattice_env):
    import asyncio
    env = lattice_env
    inquiry, scope = active_actor(env)
    gateway = InquiryGateway(env['store'], NoProviderSupervisor())
    request = InquiryGatewayRequest(request_id='native-rpc-1', expected_respondent_revision=1,
        action=InquiryAction(operation='send', content='One exact native tool question.', rationale='Obtain evidence.'))
    original = gateway.operator.inquiries.append

    def lost_ack(iid, kind, payload, key):
        if kind == 'action-result':
            raise RuntimeError('proxy lost the admitted send acknowledgment')
        return original(iid, kind, payload, key)

    gateway.operator.inquiries.append = lost_ack
    with pytest.raises(RuntimeError, match='lost the admitted'):
        asyncio.run(gateway.invoke(scope, request))
    replacement = InquiryGateway(env['store'], NoProviderSupervisor())
    result = asyncio.run(replacement.invoke(scope, request))
    assert result.get('ok') is not False and result['round_id']
    assert asyncio.run(replacement.invoke(scope, request)) == result
    rounds = replacement.inquiries.conversations.get(inquiry['respondent_conversation_id'])['rounds']
    assert [r['request']['prompt'] for r in rounds] == ['One exact native tool question.']
    with pytest.raises(LatticeConflict, match='different bytes'):
        asyncio.run(replacement.invoke(scope, request.model_copy(update={'expected_respondent_revision': 2})))


@pytest.mark.contract
def test_scoped_session_only_reaches_gateway_and_cannot_select_another_target(lattice_env):
    env = lattice_env
    app = create_app(env['config'])
    owner = {'Authorization': 'Bearer ' + ensure_cli_token(env['config'].operator_token)}
    with TestClient(app, base_url='http://127.0.0.1:9010') as client:
        # Keep the real API/auth/store. No provider may run in this boundary test.
        client.portal.call(app.state.supervisor.stop)
        inquiry, scope = active_actor(env)
        gateway = app.state.inquiry_gateway
        gateway.operator = InquiryOperator(app.state.store, NoProviderSupervisor())
        token = gateway.issue(app.state.operator_sessions, scope)
        headers = {'Authorization': 'Bearer ' + token}
        assert client.get('/api/v1/projects', headers=headers).status_code == 403
        assert client.post('/api/v1/conversations', headers=headers, json={}).status_code == 403
        assert client.post('/api/v1/inquiry-gateway', headers=owner, json={'request_id': 'rpc-owner'}).status_code == 403
        payload = {'request_id': 'rpc-assignment'}
        response = client.post('/api/v1/inquiry-gateway', headers=headers, json=payload)
        assert response.status_code == 200, response.text
        assert response.json()['inquiry_id'] == inquiry['inquiry_id']
        assert client.post('/api/v1/inquiry-gateway', headers=headers, json=payload).json() == response.json()
        assert client.post('/api/v1/inquiry-gateway', headers=headers, json={**payload, 'inquiry_id': 'foreign'}).status_code == 422
        assert client.post('/api/v1/inquiry-gateway', headers=headers, json={
            'request_id': 'rpc-send', 'action': {'operation': 'send', 'content': 'Missing revision.', 'rationale': 'test'}}).status_code == 409
        app.state.operator_sessions.revoke_inquiry(token)
        assert client.post('/api/v1/inquiry-gateway', headers=headers, json=payload).status_code == 403
