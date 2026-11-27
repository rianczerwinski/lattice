"""Service-owned inquiry wakeups; waiting does not allocate model calls."""
from __future__ import annotations

import asyncio
import logging

from .conversation_preparation import PreparationBusy, join_owned
from .inquiries import InquiryOperator, InquiryStore
from .inquiry_failures import record_controller_failure
from .inquiry_groups import InquiryGroupStore, InquiryGroupOperator, group_for_inquiry
from .inquiry_limits import observe_execution_limits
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

    async def _advance(self, item, subject, controller):
        parent = None
        try:
            if 'inquiry_id' in item:
                parent = await asyncio.to_thread(group_for_inquiry, self.store, subject)
                if item['phase'] != 'stopping' and parent and parent['state'] != 'active':
                    return False
            warned = await asyncio.to_thread(observe_execution_limits, self.store, self.execution.boot_id, scope_id=subject)
            if self._stopping:
                return False
            return bool(await controller.step(subject) or warned)
        except (MaintenanceDeferred, PreparationBusy):
            # Shared admission pressure leaves the same durable step runnable.
            return False
        except Exception as error:
            await self._failure(item, error, parent=parent)
            return False

    async def _run(self):
        operator = InquiryOperator(self.store, self.execution)
        inquiries = InquiryStore(self.store)
        groups = InquiryGroupStore(self.store)
        lieutenant = InquiryGroupOperator(self.store, self.execution)
        running = {}

        def finished(label, task):
            running.pop(label)
            try:
                if task.result():
                    self.kick()
            except asyncio.CancelledError:
                pass
            except Exception:
                logging.getLogger(__name__).exception('Could not retain inquiry step failure: %s', label)

        def schedule(item, subject, controller, label):
            if label not in running and not self._stopping:
                task = self.store.publication_owners.start(label,
                    lambda: asyncio.create_task(self._advance(item, subject, controller), name=label))
                running[label] = task
                task.add_done_callback(lambda done: finished(label, done))

        try:
            while not self._stopping:
                self._wake.clear()
                if not await asyncio.to_thread(Maintenance(self.store).held):
                    active = [item for item in await asyncio.to_thread(inquiries.list)
                              if item['state'] == 'active' or item['phase'] == 'stopping']
                    coordinated = [item for item in await asyncio.to_thread(groups.list) if item['state'] in ('active', 'provisioning')
                        or (item['state'] == 'stopped' and not item['stop_acknowledged'])]
                    if not active and not coordinated and not running:
                        if self._wake.is_set():
                            continue
                        return
                    # Own one step per role without waiting for unrelated roles.
                    for item in active:
                        schedule(item, item['inquiry_id'], operator, 'inquiry.operator:' + item['inquiry_id'])
                    for item in coordinated:
                        schedule(item, item['group_id'], lieutenant, 'inquiry.lieutenant:' + item['group_id'])
                if self._wake.is_set():
                    await asyncio.sleep(0)
                    continue
                try:
                    # Completion wakes immediately. The fallback covers lost
                    # notifications and retry after shared admission pressure.
                    await asyncio.wait_for(self._wake.wait(), timeout=5)
                except TimeoutError:
                    continue
        finally:
            # Maintenance and shutdown must still observe the real lifetime of
            # each owned step, including preparation that cannot be cancelled.
            await join_owned(asyncio.gather(*running.values(), return_exceptions=True))
