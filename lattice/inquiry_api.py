"""Inquiry controls share the existing authenticated Lattice API."""
from fastapi import APIRouter

from .inquiries import InquiryStore
from .inquiry_contracts import InquiryCreate, InquiryControl
from .conversation_contracts import ConversationMutation


def inquiry_router(store, supervisor):
    router = APIRouter(prefix='/api/v1')
    inquiries = InquiryStore(store)

    @router.post('/inquiries')
    async def create(value: InquiryCreate):
        result = inquiries.create(value)
        supervisor.inquiries.start()
        return result

    @router.get('/inquiries')
    async def list_inquiries(project_id: str | None = None):
        return {'items': inquiries.list(project_id)}

    @router.get('/inquiries/{inquiry_id}')
    async def show(inquiry_id: str):
        return inquiries.get(inquiry_id)

    @router.post('/inquiries/{inquiry_id}/control')
    async def control(inquiry_id: str, value: InquiryControl):
        result = inquiries.control(inquiry_id, value)
        if value.action == 'stop':
            for cid in (result['operator_conversation_id'], result['respondent_conversation_id']):
                state = inquiries.conversations.get(cid, limit=1)
                if state['pending']:
                    stopped = inquiries.conversations.interrupt(cid, ConversationMutation(
                        expected_revision=state['revision'], idempotency_key=value.idempotency_key + ':' + cid))
                    if stopped.get('attempt_id'):
                        await supervisor.cancel(stopped['attempt_id'])
        supervisor.inquiries.start()
        return result

    return router
