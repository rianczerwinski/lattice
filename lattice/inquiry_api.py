"""Inquiry controls share the existing authenticated Lattice API."""
import asyncio
from fastapi import APIRouter

from .inquiries import InquiryStore
from .inquiry_contracts import InquiryCreate, InquiryControl, InquiryDirection
from .conversation_contracts import ConversationMutation
from .inquiry_group_contracts import InquiryGroupCreate
from .inquiry_groups import InquiryGroupStore, InquiryGroupOperator


def inquiry_router(store, supervisor):
    router = APIRouter(prefix='/api/v1')
    inquiries = InquiryStore(store)
    groups = InquiryGroupStore(store)

    @router.post('/inquiry-groups')
    async def create_group(value: InquiryGroupCreate):
        result = await asyncio.to_thread(groups.create, value)
        supervisor.inquiries.start()
        return result

    @router.get('/inquiry-groups')
    def list_groups(project_id: str | None = None):
        return {'items': groups.list(project_id)}

    @router.get('/inquiry-groups/{group_id}')
    def show_group(group_id: str):
        return groups.get(group_id)

    @router.post('/inquiry-groups/{group_id}/control')
    async def control_group(group_id: str, value: InquiryControl):
        result = groups.control(group_id, value)
        try:
            if value.action == 'stop':
                await InquiryGroupOperator(store, supervisor).step(group_id)
                result = groups.get(group_id)
        finally:
            supervisor.inquiries.start()
        return result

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

    @router.post('/inquiries/{inquiry_id}/direction')
    async def direct(inquiry_id: str, value: InquiryDirection):
        result = await asyncio.to_thread(inquiries.direct, inquiry_id, content=value.content,
            expected_event_cursor=value.expected_event_cursor, key=value.idempotency_key, origin='operator-api')
        supervisor.inquiries.start()
        return result

    return router
