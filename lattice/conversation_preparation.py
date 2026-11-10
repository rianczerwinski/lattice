"""Finite conversation preparation on the daemon loop's shared executor.

Only the singleton queued dispatcher may wait for capacity. Public requests
refuse before submission; cancellation never releases a running thread's slot.
"""
from __future__ import annotations

import asyncio
from contextvars import copy_context
from functools import partial

# Two simultaneous histories/seals allow a second foreground request without
# an unbounded executor backlog. This is an admission default, not an RSS cap.
MAX_CONVERSATION_PREPARATIONS = 2


class PreparationBusy(RuntimeError):
    def __init__(self):
        super().__init__('conversation preparation capacity is full; retry after active preparation completes')


async def join_owned(work):
    """Drain actual completion despite waiter cancellation, then propagate it."""
    interrupted = False
    while True:
        try:
            result = await asyncio.shield(work)
            break
        except asyncio.CancelledError:
            if work.cancelled():
                raise
            interrupted = True
    if interrupted:
        raise asyncio.CancelledError
    return result


class ConversationPreparation:
    """One instance per Store; admission/set mutation belong to its daemon loop."""
    def __init__(self, owners):
        self.owners = owners
        self.active = set()

    async def run(self, function, *args, wait=False, **kwargs):
        while len(self.active) >= MAX_CONVERSATION_PREPARATIONS:
            if not wait:
                raise PreparationBusy()
            # asyncio.wait does not cancel the actual futures when its single
            # queued-dispatch waiter is cancelled. No executor item is queued.
            await asyncio.wait(tuple(self.active), return_when=asyncio.FIRST_COMPLETED)
        call = partial(function, *args, **kwargs)
        context = copy_context()
        work = self.owners.start('conversation-preparation', lambda:
            asyncio.get_running_loop().run_in_executor(None, context.run, call))
        self.active.add(work)
        work.add_done_callback(self.active.discard)
        try:
            return await join_owned(work)
        finally:
            # A future already complete at await may have callbacks scheduled
            # for the next loop turn. Do not falsely refuse immediate reuse.
            if work.done():
                self.active.discard(work)
