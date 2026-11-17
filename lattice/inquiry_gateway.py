"""Attempt-bound native tool gateway over the existing inquiry action ledger.

The operator session supplies identity. No model argument selects an inquiry,
conversation, project, provider, credential or workspace. Calls are durable
before effects and replay their native conversation receipts after lost acks.
"""
from __future__ import annotations

from fastapi import APIRouter, HTTPException, Request
from pydantic import Field

from .contracts import StrictModel
from .inquiries import InquiryOperator, InquiryStore
from .inquiry_contracts import InquiryAction
from .store import LatticeConflict


class InquiryGatewayRequest(StrictModel):
    request_id: str = Field(min_length=1, max_length=120)
    # No action asks for the assignment and current scoped situation.
    action: InquiryAction | None = None
    expected_respondent_revision: int | None = Field(default=None, ge=1)


class InquiryGateway:
    def __init__(self, store, supervisor):
        self.store = store
        self.inquiries = InquiryStore(store)
        self.operator = InquiryOperator(store, supervisor)

    def validate_actor(self, scope):
        iid, round_id, attempt_id = scope
        inquiry = self.inquiries.get(iid)
        if inquiry['state'] != 'active':
            raise LatticeConflict('inquiry is not active')
        with self.store._connect() as conn:
            actor = conn.execute("""SELECT 1 FROM attempts a
                JOIN conversation_executions x USING(invocation_id)
                JOIN conversation_rounds r USING(round_id)
                WHERE a.attempt_id=? AND a.state IN ('leased','running')
                AND r.round_id=? AND r.state='active' AND r.conversation_id=?""",
                (attempt_id, round_id, inquiry['operator_conversation_id'])).fetchone()
        if actor is None:
            raise LatticeConflict('gateway authority does not name an active asker attempt')
        return inquiry

    def issue(self, sessions, scope, *, lifetime_seconds=1800):
        self.validate_actor(scope)
        return sessions.issue_inquiry(*scope, lifetime_seconds=lifetime_seconds)

    def scope_for_attempt(self, attempt_id):
        with self.store._connect() as conn:
            rows = conn.execute("""SELECT e.subject_id,r.round_id FROM attempts a
                JOIN conversation_executions x USING(invocation_id)
                JOIN conversation_rounds r USING(round_id)
                JOIN events e ON e.event_type='inquiry.created'
                  AND json_extract(e.payload_json,'$.operator_conversation_id')=r.conversation_id
                WHERE a.attempt_id=?""", (attempt_id,)).fetchall()
        if len(rows) != 1:
            raise LatticeConflict('operator execution is not owned by exactly one inquiry')
        scope = (rows[0][0], rows[0][1], attempt_id)
        self.validate_actor(scope)
        return scope

    async def invoke(self, scope, value: InquiryGatewayRequest):
        iid, round_id, attempt_id = scope
        key = f'{iid}:gateway:{attempt_id}:{value.request_id}'
        request = value.model_dump(mode='json')
        events = self.inquiries.events(iid)
        intent = next((e['payload'] for e in events if e['event_type'] == 'inquiry.gateway-intent' and e['payload']['key'] == key), None)
        if intent:
            if intent['request'] != request:
                raise LatticeConflict('gateway request identity was reused with different bytes')
            result = next((e['payload']['result'] for e in events if e['event_type'] == 'inquiry.action-result' and e['payload']['key'] == key), None)
            if result is not None:
                return result
        inquiry = self.validate_actor(scope)
        mutation = value.action is not None and value.action.operation not in ('read', 'observations', 'diagnostics', 'wait')
        if mutation and value.expected_respondent_revision is None:
            raise LatticeConflict('a mutating gateway action requires the observed respondent revision')
        current = self.inquiries.conversations.get(inquiry['respondent_conversation_id'], limit=1)
        if intent is None:
            if mutation and value.expected_respondent_revision != current['revision']:
                raise LatticeConflict('respondent revision changed before gateway admission')
            self.inquiries.append(iid, 'gateway-intent', {'key': key, 'request': request,
                'actor': {'round_id': round_id, 'attempt_id': attempt_id}}, key + ':intent')
        if value.action is None:
            result = {'inquiry_id': iid, 'assignment': inquiry['request']['assignment'],
                'authorization': inquiry['request']['authorization'], 'phase': inquiry['phase'],
                'working_checkpoint': inquiry.get('working_checkpoint'),
                'respondent': self.inquiries.view(iid, limit=1),
                'recent_operations': [e['payload'] for e in events if e['event_type'] == 'inquiry.action-result'][-5:]}
            self.inquiries.append(iid, 'action-result', {'key': key, 'result': result}, key + ':result')
            return result
        await self.operator._act(iid, inquiry, {'key': key, 'action': value.action.model_dump(mode='json'),
            'operator_round_id': round_id, 'respondent_revision': value.expected_respondent_revision or current['revision']})
        for event in reversed(self.inquiries.events(iid)):
            if event['event_type'] == 'inquiry.action-result' and event['payload']['key'] == key:
                return event['payload']['result']
        raise LatticeConflict('inquiry control changed before gateway action; inspect retained state')


def inquiry_gateway_router(gateway):
    router = APIRouter(prefix='/api/v1')

    @router.post('/inquiry-gateway')
    async def invoke(request: Request, value: InquiryGatewayRequest):
        scope = getattr(request.state, 'inquiry_gateway_scope', None)
        if scope is None:
            raise HTTPException(403, 'attempt-bound inquiry authority required')
        return await gateway.invoke(scope, value)

    return router
