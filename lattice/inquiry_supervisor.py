"""Service-owned inquiry wakeups; waiting does not allocate model calls."""
from __future__ import annotations

import asyncio
import logging

from .inquiries import InquiryOperator, InquiryStore
from .inquiry_failures import record_controller_failure
from .inquiry_groups import InquiryGroupStore, InquiryGroupOperator, group_for_inquiry
from .maintenance import Maintenance, MaintenanceDeferred


class InquirySupervisor:
    def __init__(self, store, execution):
        self.store = store
        self.execution = execution
        self._wake = asyncio.Event()
        self._task = None
        self._stopping = False

    def start(self):
        if self._task is None or self._task.done():
            self._stopping = False
            self._task = asyncio.create_task(self._run(), name='lattice-inquiry-operators')
        self.kick()

    def kick(self):
        self._wake.set()

    def has_work(self):
        return (any(item['state'] == 'active' or item['phase'] == 'stopping' for item in InquiryStore(self.store).list()) or
            any(item['state'] in ('active', 'provisioning') or (item['state'] == 'stopped' and not item['stop_acknowledged'])
                for item in InquiryGroupStore(self.store).list()))

    async def stop(self):
        self._stopping = True
        self.kick()
        if self._task:
            await self._task

    async def _failure(self, observed, error, *, parent=None):
        logging.getLogger(__name__).exception('Inquiry controller failed: %s',
            observed.get('inquiry_id') or observed.get('group_id'))
        try:
            content = type(error).__name__ + ': ' + str(error)
            if await asyncio.to_thread(record_controller_failure, self.store, observed, content, parent=parent):
                self.kick()
        except MaintenanceDeferred:
            # The owner transaction remains authoritative. The next service
            # cycle reconciles the same retained work after release.
            pass

    async def _run(self):
        operator = InquiryOperator(self.store, self.execution)
        inquiries = InquiryStore(self.store)
        groups = InquiryGroupStore(self.store)
        lieutenant = InquiryGroupOperator(self.store, self.execution)
        while not self._stopping:
            self._wake.clear()
            if not await asyncio.to_thread(Maintenance(self.store).held):
                active = [item for item in await asyncio.to_thread(inquiries.list)
                          if item['state'] == 'active' or item['phase'] == 'stopping']
                coordinated = [item for item in await asyncio.to_thread(groups.list) if item['state'] in ('active', 'provisioning')
                    or (item['state'] == 'stopped' and not item['stop_acknowledged'])]
                if not active and not coordinated:
                    if self._wake.is_set():
                        continue
                    return
                for inquiry in active:
                    if self._stopping:
                        return
                    parent = await asyncio.to_thread(group_for_inquiry, self.store, inquiry['inquiry_id'])
                    if inquiry['phase'] != 'stopping' and parent and parent['state'] != 'active':
                        continue
                    try:
                        from .inquiry_limits import observe_execution_limits
                        await asyncio.to_thread(observe_execution_limits, self.store, self.execution.boot_id,
                            scope_id=inquiry['inquiry_id'])
                        unit = self.store.publication_owners.start('inquiry.operator:' + inquiry['inquiry_id'],
                            lambda: asyncio.create_task(operator.step(inquiry['inquiry_id'])))
                        if await unit:
                            self.kick()
                    except MaintenanceDeferred:
                        continue
                    except Exception as error:
                        # A failed controller must not strand or terminate siblings.
                        await self._failure(inquiry, error, parent=parent)
                for group in coordinated:
                    if self._stopping:
                        return
                    try:
                        from .inquiry_limits import observe_execution_limits
                        await asyncio.to_thread(observe_execution_limits, self.store, self.execution.boot_id,
                            scope_id=group['group_id'])
                        unit = self.store.publication_owners.start('inquiry.lieutenant:' + group['group_id'],
                            lambda: asyncio.create_task(lieutenant.step(group['group_id'])))
                        if await unit:
                            self.kick()
                    except MaintenanceDeferred:
                        continue
                    except Exception as error:
                        await self._failure(group, error)
            if self._wake.is_set():
                await asyncio.sleep(0)
                continue
            try:
                # Completion callbacks wake immediately; this bounded fallback
                # reconciles human controls and a missed in-process notification.
                await asyncio.wait_for(self._wake.wait(), timeout=5)
            except TimeoutError:
                continue
