"""Durable leased execution of sealed Lattice invocations."""

from __future__ import annotations

import asyncio
import json
import queue
import threading
import time
import uuid
from collections import deque
from pathlib import Path
from typing import Any

from .execution import (
    route_adapter,
    MAX_MODEL_OUTPUT_BYTES,
    SubscriptionInvocationFailed,
    SubscriptionRouteUnavailable,
    invoke_subscription,
    require_current_adapter_qualification,
    write_new_json,
)

from .canonical import canonical_bytes
from .contracts import AttemptState, ExecuteRequest, ExecutionSubmissionV1, OutputContractV2, execution_policy
from .manifest_reader import verify_and_reconstruct
from .store import AttemptStartRefused, LatticeConflict, LatticeStore
from .observations import ObservationStore
from . import native_approvals
from .execution.native_approval import NativeApprovalCallback
from .execution.provider_evidence import initial_membership
from .material_dispatch import authorize_material_dispatch


MAX_RUNTIME_CONTROL_BYTES = 1024 * 1024
# One off-drain quantum: bounded CAS population and source bytes, using the
# existing line format. A complete line larger than the byte quantum advances
# alone; the execution kernel's overall output budget still applies.
INDEX_QUANTUM_LINES = 32
INDEX_QUANTUM_BYTES = 256 * 1024


def _read_runtime_control(path: Any) -> bytes:
    # Checkpoints include the bounded observable-work projection (including
    # image/tool data), not just the small request/terminal control metadata.
    limit = MAX_MODEL_OUTPUT_BYTES if path.name == "checkpoint.json" else MAX_RUNTIME_CONTROL_BYTES
    size = path.stat().st_size
    if size > limit:
        raise OSError(f"model journal control file exceeds {limit} bytes: {path.name}")
    content = path.read_bytes()
    if len(content) != size:
        raise OSError(f"model journal control file changed while being read: {path.name}")
    return content


def _runtime_receipt(journal: Any, blob_store) -> dict[str, Any]:
    root = __import__("pathlib").Path(journal)
    files: dict[str, dict[str, Any]] = {}
    raw_files: dict[str, bytes] = {}
    for path in sorted(root.iterdir(), key=lambda item: item.name):
        if not path.is_file() or path.is_symlink():
            continue
        digest, byte_count = blob_store.put_file(path)
        files[path.name] = {"ref": f"lattice:blob/{digest}", "sha256": digest, "byte_count": byte_count}
        if path.name in {"request.json", "checkpoint.json", "terminal.json"}:
            raw_files[path.name] = _read_runtime_control(path)
    if "request.json" not in raw_files or "checkpoint.json" not in raw_files:
        raise OSError("model journal is missing its bound request or checkpoint")
    request = json.loads(raw_files["request.json"].decode("utf-8", errors="strict"))
    checkpoint = json.loads(raw_files["checkpoint.json"].decode("utf-8", errors="strict"))
    terminal = json.loads(raw_files["terminal.json"].decode("utf-8", errors="strict")) if "terminal.json" in raw_files else None
    return {
        "kind": "lattice-model-runtime-receipt",
        "journal_path": str(root),
        "request_sha256": files["request.json"]["sha256"],
        "checkpoint_sha256": files["checkpoint.json"]["sha256"],
        "terminal_sha256": files.get("terminal.json", {}).get("sha256"),
        "driver": request["driver"],
        "model": request["model"],
        "cli_version": request["metadata"].get("cli_version"),
        "binary": request["metadata"].get("binary"),
        "isolation": request["metadata"].get("isolation"),
        "native_session": checkpoint.get("native_session"),
        "observed": checkpoint.get("observed"),
        "terminal": terminal,
        "files": files,
    }


from .maintenance import Maintenance, MaintenanceDeferred


class ExecutionSupervisor:
    def __init__(self, store: LatticeStore) -> None:
        self.store = store
        self.boot_id = f"boot_{uuid.uuid4().hex}"
        self._tasks: dict[str, asyncio.Task[None]] = {}
        self._cancellations: dict[str, threading.Event] = {}
        self._conversation_dispatch_tasks: set[asyncio.Task] = set()
        self._conversation_dispatch_lock = asyncio.Lock()
        self._stopping = False
        self._recovery_stop = threading.Event()
        self._recovery_queue = queue.Queue(maxsize=32)
        self._legacy_steps = {}
        self._legacy_pin_steps = {}
        self._index_steps = {}
        self._recovery_pending = {}
        self._recovery_lock = threading.Lock()
        self._recovery_scan = False
        self._recovery_running = False
        self._recovery_notified = False
        self._recovery_loop = None
        self._recovery_work: asyncio.Future | None = None
        self._startup_recovery_failures = deque(maxlen=32)
        self._startup_recovery_lock = threading.Lock()
        # Fixed component summaries retain current errors independently of the
        # bounded diagnostic window. A retry clears only its own full pass.
        self._startup_recovery_status = {
            component: {'state':'pending', 'failure':None}
            for component in ('batch', 'conversations', 'observations')
        }
        self._observation_progress = {'quanta':0,'failures':0,'queue_highwater':0,'active':None,'discovered':0}
        from .inquiry_supervisor import InquirySupervisor
        self.inquiries = InquirySupervisor(store, self)
        self.inquiry_gateway = None
        self.operator_sessions = None

    @property
    def startup_recovery_failures(self) -> list[dict[str, str]]:
        with self._startup_recovery_lock:
            return [dict(item['failure']) for item in self._startup_recovery_status.values()
                    if item['failure'] is not None]

    @property
    def startup_recovery_history(self) -> list[dict[str, str]]:
        # Per-attempt ledger receipts remain durable beyond this boot's window.
        with self._startup_recovery_lock:
            return [dict(item) for item in self._startup_recovery_failures]

    @property
    def startup_recovery_status(self) -> dict:
        with self._startup_recovery_lock:
            return {key: {'state':item['state'], 'error':(item['failure'] or {}).get('error')}
                    for key, item in self._startup_recovery_status.items()}

    def _set_startup_recovery_state(self, component, state, failure=None):
        with self._startup_recovery_lock:
            current = self._startup_recovery_status[component]
            current['state'] = state
            if state == 'ready':
                current['failure'] = None
            elif failure is not None:
                current['failure'] = failure

    def _startup_failed(self, component, failure):
        with self._startup_recovery_lock:
            self._startup_recovery_status[component] = {'state':'failed', 'failure':failure}
            self._startup_recovery_failures.append(failure)

    async def start(self, *, recovering: bool = False) -> int:
        if not recovering and await asyncio.to_thread(Maintenance(self.store).held):
            return 0
        from .historical_restore import check_boundary, is_historical
        self.store.historical_restore = await asyncio.to_thread(check_boundary, self.store.config.data_root.resolve())
        # Maintenance release retains its recovery fence until finite orphan
        # receipts commit. Direct startup schedules pinning on the shared worker.
        attempts = await asyncio.to_thread(self.store.reconcile_orphans, self.boot_id) if recovering else 0
        commands = await asyncio.to_thread(self.store.reconcile_workflow_commands, self.boot_id)
        # Readiness never waits for historical per-line CAS work. Recovery is
        # inspectable through raw/index frontiers and joined during shutdown.
        with self._recovery_lock:
            self._recovery_scan = True
        if not recovering:
            self._ensure_recovery_worker()
        return attempts + commands + (0 if recovering else await self.dispatch_pending())

    async def dispatch_pending(self) -> int:
        if await asyncio.to_thread(Maintenance(self.store).held):
            return 0
        if await asyncio.to_thread(self.inquiries.has_work):
            self.inquiries.start()
        self._set_startup_recovery_state('batch', 'running')
        try:
            from .historical_restore import is_historical
            pages = self.store._startup_pages(
                'invocation_batch_members',
                "SELECT m.rowid AS _cursor,b.batch_id,b.project_id,m.spec_id,m.invocation_id,"
                "b.idempotency_key AS batch_key,o.external_project_key,o.operation_key FROM invocation_batch_members m "
                "JOIN invocation_batches b USING(batch_id) JOIN invocations i USING(invocation_id) "
                "LEFT JOIN external_operations o ON o.invocation_id=m.invocation_id "
                "WHERE i.state='sealed' AND NOT EXISTS (SELECT 1 FROM attempts a WHERE a.invocation_id=m.invocation_id)",
                cursor_column='m.rowid',
            )
            dispatched = 0
            complete = True
            async for member in self._startup_items(pages):
                if await asyncio.to_thread(is_historical, self.store, 'invocations', member['invocation_id']):
                    continue
                try:
                    external_project_key = member["external_project_key"]
                    operation_key = member["operation_key"]
                    if external_project_key is None and member["batch_key"].startswith("external:"):
                        recovered = await asyncio.to_thread(
                            self.store.recover_unbound_external_batch,
                            project_id=member["project_id"], batch_id=member["batch_id"],
                            batch_key=member["batch_key"], invocation_id=member["invocation_id"],
                        )
                        if recovered is not None:
                            external_project_key = recovered["external_project_key"]
                            operation_key = recovered["operation_key"]
                    if external_project_key is None:
                        request = ExecuteRequest(idempotency_key=f"batch:{member['batch_id']}:{member['spec_id']}")
                    else:
                        operation = await asyncio.to_thread(
                            self.store.mark_external_submission_dispatched,
                            external_project_key, operation_key, expected_invocation_id=member["invocation_id"],
                        )
                        request = ExecuteRequest.for_external_submission(operation["idempotency_key"])
                    attempt = await self.execute(member["invocation_id"], request)
                    if not attempt or attempt.get('state') != 'deferred':
                        dispatched += 1
                except MaintenanceDeferred:
                    self._set_startup_recovery_state('batch', 'pending')
                    complete = False
                    break
                except Exception as error:
                    failure = {"batch_id": member["batch_id"], "spec_id": member["spec_id"], "invocation_id": member["invocation_id"], "error": f"{type(error).__name__}: {error}"}
                    self._startup_failed('batch', failure)
                    complete = False
                    from .conversation_service import ConversationService
                    await asyncio.to_thread(ConversationService(self.store).dispatch_failed, member['invocation_id'],error)
                    try:
                        await asyncio.to_thread(self.store.record_event, project_id=member["project_id"], event_type="invocation-batch.recovery-failed", subject_type="invocation", subject_id=member["invocation_id"], payload=failure)
                    except Exception as receipt_error:
                        failure["receipt_error"] = f"{type(receipt_error).__name__}: {receipt_error}"
            if complete:
                self._set_startup_recovery_state('batch', 'ready')
        except Exception as error:
            self._startup_failed('batch', {'error':f'{type(error).__name__}: {error}'})
            raise
        await self._dispatch_queued_conversations()
        return dispatched

    @staticmethod
    async def _startup_items(pages):
        while True:
            page = await asyncio.to_thread(next, pages, None)
            if page is None:
                return
            for row in page:
                yield row

    def kick_conversations(self) -> None:
        if self._stopping:
            return
        if any(not task.done() for task in self._conversation_dispatch_tasks):
            self._conversation_kick_pending = True
            return
        self._conversation_kick_pending = False
        task = self.store.publication_owners.start('conversation-dispatch:lattice-conversation-admission',
            lambda: asyncio.create_task(self._dispatch_queued_conversations(), name='lattice-conversation-admission'))
        self._conversation_dispatch_tasks.add(task)
        def finished(completed):
            self._conversation_dispatch_tasks.discard(completed)
            if not completed.cancelled():
                # The dispatch boundary records the failure before this callback.
                completed.exception()
            if self._conversation_kick_pending and not self._stopping:
                self.kick_conversations()
        task.add_done_callback(finished)

    async def _dispatch_queued_conversations(self) -> None:
        from .conversation_service import ConversationService
        async with self._conversation_dispatch_lock:
            if await asyncio.to_thread(Maintenance(self.store).held):
                return
            self._set_startup_recovery_state('conversations', 'running')
            try:
                pages = self.store._startup_pages('conversation_rounds',
                    "SELECT r.rowid AS _cursor,r.conversation_id,r.round_id FROM conversation_rounds r "
                    "WHERE (r.state='queued' OR (r.state='active' AND EXISTS (SELECT 1 FROM conversation_executions e "
                    "JOIN invocations i USING(invocation_id) WHERE e.round_id=r.round_id AND i.state='sealed' "
                    "AND e.ordinal=(SELECT MAX(x.ordinal) FROM conversation_executions x WHERE x.round_id=r.round_id) "
                    "AND NOT EXISTS (SELECT 1 FROM attempts a WHERE a.invocation_id=i.invocation_id))))", cursor_column='r.rowid')
                async for row in self._startup_items(pages):
                    from .historical_restore import is_historical
                    if await asyncio.to_thread(is_historical, self.store, 'conversation_rounds', row['round_id']):
                        continue
                    if self._stopping:
                        self._set_startup_recovery_state('conversations', 'pending')
                        return
                    try:
                        await ConversationService(self.store,self).dispatch(row['conversation_id'], wait_for_preparation=True)
                    except MaintenanceDeferred:
                        self._set_startup_recovery_state('conversations', 'pending')
                        return
                    except Exception as error:
                        await asyncio.to_thread(self._queued_dispatch_failed, row, error)
                self._set_startup_recovery_state('conversations', 'ready')
            except Exception as error:
                self._startup_failed('conversations', {'error':f'{type(error).__name__}: {error}'})
                raise

    def _queued_dispatch_failed(self, row, error):
        from .conversations import current, bump
        with self.store.transaction() as conn:
            changed = conn.execute("UPDATE conversation_rounds SET state='needs_attention' WHERE round_id=? AND state='queued'",(row['round_id'],)).rowcount
            if changed:
                conversation=current(self.store,conn,row['conversation_id'])
                bump(self.store,conn,conversation,'dispatch-blocked',{'round_id':row['round_id'],'detail':f'{type(error).__name__}: {error}'})
            else:
                conversation=current(self.store,conn,row['conversation_id'])
                self.store._event(conn,project_id=conversation['project_id'],event_type='conversation.dispatch-failed',subject_type='conversation',subject_id=row['conversation_id'],payload={'round_id':row['round_id'],'detail':f'{type(error).__name__}: {error}'})

    def _schedule_observation(self, attempt_id: str, *, continuation: bool = False) -> None:
        # Notifications are hints, never custody. Overflow requests a paged
        # ledger sweep; admitted raw data remains authoritative on disk.
        with self._recovery_lock:
            if self._stopping:
                return
            if attempt_id in self._recovery_pending:
                # A fresh request upgrades a queued continuation. Coalescing
                # must not discard the request to revalidate failed recovery.
                self._recovery_pending[attempt_id] &= continuation
                return
            try:
                self._recovery_queue.put_nowait(attempt_id)
                self._recovery_pending[attempt_id] = continuation
                self._observation_progress['queue_highwater'] = max(self._observation_progress['queue_highwater'], self._recovery_queue.qsize())
            except queue.Full:
                self._recovery_scan = True
            loop = self._recovery_loop
            notify = loop is not None and not self._recovery_running and not self._recovery_notified
            if notify:
                self._recovery_notified = True
        if notify:
            loop.call_soon_threadsafe(self._ensure_recovery_worker)

    def _ensure_recovery_worker(self) -> None:
        self._recovery_loop = asyncio.get_running_loop()
        retrying_failure = self.startup_recovery_status['observations']['error'] is not None
        with self._recovery_lock:
            self._recovery_notified = False
            if self._stopping or self._recovery_running:
                return
            self._recovery_running = True
            if retrying_failure:
                self._recovery_scan = True
        self._set_startup_recovery_state('observations', 'running')
        self._recovery_work = self.store.publication_owners.start('observation-recovery',
            lambda: self._recovery_loop.run_in_executor(None, self._reconcile_observations))
        self._recovery_work.add_done_callback(self._recovery_finished)

    def _recovery_finished(self, future) -> None:
        if future.cancelled():
            self._set_startup_recovery_state('observations', 'pending')
        if not future.cancelled() and future.exception() is not None:
            self._startup_failed('observations', {'error':str(future.exception())})
        with self._recovery_lock:
            self._recovery_running = False
            pending = self._recovery_scan or not self._recovery_queue.empty()
        if not self._stopping and pending:
            self._ensure_recovery_worker()

    async def wait_observation_idle(self) -> None:
        """Join actual discovery/quanta, including work spilled beyond hints."""
        while self._recovery_work is not None:
            await asyncio.shield(self._recovery_work)
            await asyncio.sleep(0)
            with self._recovery_lock:
                pending = self._recovery_scan or not self._recovery_queue.empty()
            if not pending:
                return
            self._ensure_recovery_worker()

    def observation_work_status(self) -> dict:
        with self._recovery_lock:
            return {**self._observation_progress, 'queued':self._recovery_queue.qsize(),
                    'discovery_pending':self._recovery_scan, 'queue_limit':32,
                    'worker_limit':1, 'quantum_records':INDEX_QUANTUM_LINES,
                    'quantum_bytes':INDEX_QUANTUM_BYTES,
                    'legacy_streams':len(self._legacy_steps), 'legacy_stream_limit':32,
                    'legacy_pins':len(self._legacy_pin_steps), 'legacy_pin_limit':32,
                    'stopped':self._recovery_stop.is_set()}

    def _index_terminal_attempt(self, attempt_id: str, *, import_legacy: bool = False) -> bool:
        """Settle a durable finite legacy receipt, then one CAS index quantum."""
        observations = ObservationStore(self.store)
        # The queue flag grants no authority. Only a receipt committed with
        # orphaning can admit bytes; restored generations detach that authority.
        state = self.store.get_attempt(attempt_id)
        if state['state'] in ('leased','running') and state['owner_boot_id'] != self.boot_id:
            if attempt_id not in self._legacy_pin_steps:
                if len(self._legacy_pin_steps) == 32:
                    return True
                self._legacy_pin_steps[attempt_id] = self.store._reconcile_orphan_steps(attempt_id, self.boot_id)
            try:
                progress = next(self._legacy_pin_steps[attempt_id])
                self._observation_progress['legacy'] = {'attempt_id':attempt_id, **progress}
                return True
            except StopIteration as completed:
                self._legacy_pin_steps.pop(attempt_id).close()
                orphaned = completed.value
            except BaseException:
                self._legacy_pin_steps.pop(attempt_id).close()
                raise
            if orphaned:
                self._observation_progress['orphaned'] = self._observation_progress.get('orphaned',0)+1
            else:
                recovery = observations.legacy_recovery_status(attempt_id)
                if recovery.get('stage') == 'before-orphan':
                    self._set_startup_recovery_state('observations', 'failed',
                        {'attempt_id':attempt_id, 'error':recovery['error']})
                return False
        elif attempt_id in self._legacy_pin_steps:
            # A concurrent terminal receipt supersedes uncommitted pinning.
            self._legacy_pin_steps.pop(attempt_id).close()
        membership = observations.membership(attempt_id)
        if membership is None:
            return False
        recovery = observations.legacy_recovery_status(attempt_id)
        if recovery['state'] in ('pending','failed') and recovery.get('stage')!='before-orphan':
            if attempt_id not in self._legacy_steps:
                if len(self._legacy_steps)==32:
                    return True
                self._legacy_steps[attempt_id] = observations.legacy_recovery_steps(attempt_id)
            try:
                progress = next(self._legacy_steps[attempt_id])
                self._observation_progress['legacy'] = {'attempt_id':attempt_id, **progress}
                return True
            except StopIteration:
                self._legacy_steps.pop(attempt_id).close()
            except BaseException:
                self._legacy_steps.pop(attempt_id).close()
                raise
        before = observations.index_status(attempt_id)
        if before['state'] in ('complete', 'not-indexed'):
            steps = self._index_steps.pop(attempt_id, None)
            if steps is not None:
                steps.close()
            return False
        if membership.get('evidence_contract'):
            # Declared controls and output are retained in CAS. Recovery has no
            # raw-journal-directory prerequisite and never promotes raw tails.
            self.store.blobs.get(membership['request_ref'].removeprefix('lattice:blob/'))
        if attempt_id not in self._index_steps:
            if len(self._index_steps) == 32:
                return True
            self._index_steps[attempt_id] = observations.reindex_steps(
                attempt_id, 'stdout', max_lines=INDEX_QUANTUM_LINES,
                max_bytes=INDEX_QUANTUM_BYTES, cancel_event=self._recovery_stop)
        try:
            progress = next(self._index_steps[attempt_id])
            return progress['work_remaining']
        except StopIteration as finished:
            self._index_steps.pop(attempt_id).close()
            remaining = bool(finished.value and finished.value.get('work_remaining'))
        except BaseException:
            self._index_steps.pop(attempt_id).close()
            raise
        after = observations.index_status(attempt_id)
        if after['state'] == 'failed':
            self._set_startup_recovery_state('observations', 'failed',
                {'attempt_id':attempt_id, 'error':after.get('error', 'observation recovery remains failed')})
        return after['state'] not in ('complete', 'not-indexed') and remaining

    def _reconcile_observations(self) -> None:
        # A singleton alternates one hinted quantum with one discovered attempt.
        # Rowid paging prevents continued arrivals from overtaking older rows.
        # The fixed page and hint window bound aggregate outstanding metadata.
        cursor = 0
        scanning = False
        page = deque()
        failed = False
        def quantum(attempt_id):
            self._observation_progress['active'] = attempt_id
            # Preserve the current error while distinguishing this quantum's
            # outcome from a failure reported by an earlier attempt.
            self._set_startup_recovery_state('observations', 'running')
            quantum_failed = False
            try:
                if self._index_terminal_attempt(attempt_id):
                    self._schedule_observation(attempt_id, continuation=True)
                if self.startup_recovery_status['observations']['state'] == 'failed':
                    quantum_failed = True
            except Exception as error:
                steps = self._index_steps.pop(attempt_id, None)
                if steps is not None:
                    steps.close()
                self._observation_progress['failures'] += 1
                failure = {'attempt_id':attempt_id, 'error':f'{type(error).__name__}: {error}'}
                self._startup_failed('observations', failure)
                quantum_failed = True
                try:
                    ObservationStore(self.store).index_failed(attempt_id, 'stdout', error)
                except Exception as receipt_error:
                    failure['receipt_error'] = f'{type(receipt_error).__name__}: {receipt_error}'
            finally:
                self._observation_progress['quanta'] += 1
                self._observation_progress['active'] = None
            # Deliberate foreground opportunity between bounded publications;
            # neither this interval nor Python scheduling bounds OS I/O latency.
            self._recovery_stop.wait(.01)
            return quantum_failed
        while not self._recovery_stop.is_set():
            did_work = False
            try:
                attempt_id = self._recovery_queue.get_nowait()
            except queue.Empty:
                pass
            else:
                with self._recovery_lock:
                    continuation = self._recovery_pending.pop(attempt_id)
                try:
                    failed = quantum(attempt_id) or failed
                    # A fresh request may repair an already visited row, so
                    # revalidate the census before clearing its current error.
                    # Internal continuations belong to that finite pass: their
                    # failure must settle it, never renew it indefinitely.
                    if not continuation and self.startup_recovery_status['observations']['error'] is not None:
                        with self._recovery_lock:
                            self._recovery_scan = True
                finally:
                    self._recovery_queue.task_done()
                did_work = True
            with self._recovery_lock:
                if not scanning and self._recovery_scan:
                    self._recovery_scan = False
                    scanning = True
                    cursor = 0
                    failed = False
                    with self.store._connect() as conn:
                        highwater = conn.execute('SELECT COALESCE(MAX(rowid),0) FROM attempts').fetchone()[0]
            if scanning:
                if not page:
                    page.extend(self.store.observation_attempt_page(cursor, through_rowid=highwater))
                if page:
                    row = page.popleft()
                    cursor = row['cursor']
                    self._observation_progress['discovered'] += 1
                    failed = quantum(row['attempt_id']) or failed
                    did_work = True
                else:
                    scanning = False
            if not did_work and not scanning:
                with self._recovery_lock:
                    if self._recovery_scan:
                        continue
                if not failed:
                    self._set_startup_recovery_state('observations', 'ready')
                else:
                    self._set_startup_recovery_state('observations', 'failed')
                return
        self._set_startup_recovery_state('observations', 'pending')

    async def stop(self) -> None:
        self._stopping = True
        await self.inquiries.stop()
        self._recovery_stop.set()
        if self._conversation_dispatch_tasks:
            await asyncio.gather(*list(self._conversation_dispatch_tasks),return_exceptions=True)
        owned = list(self._cancellations.items())
        errors = []
        try:
            for attempt_id, cancel in owned:
                try:
                    await self._close_approvals(attempt_id, "supervisor stopping")
                except Exception as error:
                    errors.append(error)
                finally:
                    cancel.set()
        finally:
            # Even interruption of shutdown itself must signal every owned job.
            for _attempt_id, cancel in owned:
                cancel.set()
            if self._tasks:
                await asyncio.gather(*self._tasks.values(), return_exceptions=True)
            try:
                if self._recovery_work is not None:
                    interrupted = None
                    while not self._recovery_work.done():
                        try:
                            await asyncio.shield(self._recovery_work)
                        except asyncio.CancelledError as error:
                            interrupted = error
                    self._recovery_work.result()
                    if interrupted is not None:
                        raise interrupted
            finally:
                # Join actual worker completion before closing its iterators,
                # including failed workers and directly driven private steps.
                for steps in self._legacy_pin_steps.values():
                    steps.close()
                self._legacy_pin_steps.clear()
                for steps in self._legacy_steps.values():
                    steps.close()
                self._legacy_steps.clear()
                for steps in self._index_steps.values():
                    steps.close()
                self._index_steps.clear()
        if errors:
            raise ExceptionGroup("Native approval closure failed during shutdown", errors)

    def _adapter(self, route: dict[str, Any]):
        if route.get("route_kind", "execution") != "execution":
            raise SubscriptionRouteUnavailable("historical imports are evidence records and cannot execute")
        selected = route_adapter(route)
        if route.get("provider_profile_id") not in {None, selected.profile_id}:
            raise SubscriptionRouteUnavailable("sealed provider profile identity disagrees with the installed execution profile")
        require_current_adapter_qualification(selected)
        return selected

    async def execute(self, invocation_id: str, request: ExecuteRequest) -> dict[str, Any]:
        from .inquiry_scheduling import InquiryAdmissionDeferred
        expires_at = int(time.time()) + self.store.config.lease_seconds
        try:
            attempt = await asyncio.to_thread(self.store.create_attempt, invocation_id, request.idempotency_key, self.boot_id, expires_at)
        except InquiryAdmissionDeferred as deferred:
            # Waiting for an inquiry slot is a successful admission response,
            # including through the public execute/batch entry points.
            return {'invocation_id': invocation_id, 'state': 'deferred', 'scheduling': deferred.status,
                'event_cursor': await asyncio.to_thread(self.store.latest_event_seq)}
        # Capture the replay cursor before scheduling provider work so the cockpit
        # cannot miss a chunk emitted between the HTTP response and EventSource.
        event_cursor = await asyncio.to_thread(self.store.latest_event_seq)
        result = self.store.get_attempt(attempt["attempt_id"])
        if (
            result["state"] == AttemptState.leased.value
            and result["owner_boot_id"] == self.boot_id
            and result["attempt_id"] not in self._tasks
        ):
            cancel = threading.Event()
            self._cancellations[attempt["attempt_id"]] = cancel
            task = self.store.publication_owners.start('provider-task:' + attempt['attempt_id'],
                lambda: asyncio.create_task(self._run(attempt["attempt_id"], cancel), name=f"lattice-{attempt['attempt_id']}"))
            self._tasks[attempt["attempt_id"]] = task
            task.add_done_callback(lambda _task, attempt_id=attempt["attempt_id"]: self._complete_task(attempt_id))
        result["event_cursor"] = event_cursor
        return result

    def _complete_task(self, attempt_id: str) -> None:
        self.inquiries.kick()
        self._tasks.pop(attempt_id, None)
        self._cancellations.pop(attempt_id, None)
        if not self._stopping:
            self._schedule_observation(attempt_id)
            self._ensure_recovery_worker()
        self.kick_conversations()

    async def cancel(self, attempt_id: str) -> dict[str, Any]:
        cancel = self._cancellations.get(attempt_id)
        if cancel is None:
            attempt = self.store.get_attempt(attempt_id)
            if attempt["state"] in {AttemptState.succeeded.value, AttemptState.failed.value, AttemptState.interrupted.value, AttemptState.orphaned.value}:
                return attempt
            raise LatticeConflict("attempt is not owned by this Lattice process")
        try:
            attempt = self.store.get_attempt(attempt_id)
            await self._close_approvals(attempt_id, "operator cancelled attempt")
        finally:
            cancel.set()
        return attempt

    async def _close_approvals(self, attempt_id: str, reason: str) -> None:
        attempt = self.store.get_attempt(attempt_id)
        invocation = self.store.get_invocation(attempt["invocation_id"])
        if invocation["route"]["approval_policy"] == "on-request":
            await asyncio.to_thread(native_approvals.close, self.store, attempt_id, owner_boot_id=self.boot_id, reason=reason)

    async def _run(self, attempt_id: str, cancel: threading.Event) -> None:
        attempt = self.store.get_attempt(attempt_id)
        invocation = self.store.get_invocation(attempt["invocation_id"])
        project_id = invocation["project_id"]
        journal: Path | None = None
        interrupted = None
        inquiry_token = None
        inquiry_tools = None

        def bound_runtime_receipt(path: Path) -> dict[str, Any]:
            receipt = _runtime_receipt(path, self.store.blobs)
            from .native_recovery import capture_head
            try:
                status = ObservationStore(self.store).index_status(attempt_id)
            except Exception as error:
                status = {'state':'failed', 'error':f'{type(error).__name__}: {error}'}
            receipt['observation_index'] = status
            receipt['conversation_native_boundary'] = capture_head(self.store, invocation, receipt)
            return receipt

        def recover_runtime_receipt(path: Path | None) -> dict[str, Any] | None:
            if path is None or not (path / "request.json").is_file():
                return None
            try:
                return bound_runtime_receipt(path)
            except BaseException as receipt_error:
                return {"kind": "lattice-runtime-receipt-failure", "error": f"{type(receipt_error).__name__}: {receipt_error}"}

        async def join_work(function, *args):
            nonlocal interrupted
            work = asyncio.get_running_loop().run_in_executor(None, function, *args)
            while True:
                try:
                    return await asyncio.shield(work)
                except asyncio.CancelledError as error:
                    # A cancelled asyncio waiter is not thread completion.
                    cancel.set()
                    interrupted = error


        try:
            self.store.mark_attempt_running(attempt_id, owner_boot_id=self.boot_id)
        except AttemptStartRefused:
            # A replay that never acquired this transition cannot settle it.
            return
        try:
            if invocation["manifest"].get("contract_version") not in {"LatticeContextManifest/2.0", "LatticeContextManifest/3.0", "LatticeContextManifest/4.0", "LatticeContextManifest/5.0", "LatticeContextManifest/6.0", "LatticeContextManifest/7.0", "LatticeContextManifest/8.0", "LatticeContextManifest/9.0", "LatticeContextManifest/10.0", "LatticeContextManifest/11.0", "LoomContextManifest/2.0", "LoomContextManifest/3.0"} or invocation["manifest"].get("response_contract") != invocation["response_schema"]:
                raise LatticeConflict("invocation response contract is not execution-bound by an executable context manifest")
            prompt = verify_and_reconstruct(self.store, invocation["manifest"]).decode("utf-8")
            boundary = invocation["manifest"].get("provider_boundary", {})
            declared_system = boundary.get("system_instructions")
            assistant_history = [
                (self.store.blobs.get(turn["prompt_sha256"]).decode("utf-8"),
                 self.store.blobs.get(turn["reply_sha256"]).decode("utf-8"))
                for turn in boundary.get("assistant_history", {}).get("turns", [])
            ]
            system_prompt = declared_system["content"] if isinstance(declared_system, dict) else None
            adapter = self._adapter(invocation["route"])
            output_contract = OutputContractV2.from_stored(invocation["response_schema"])
            if invocation['route']['execution_profile'] == 'conversation-operator':
                if self.inquiry_gateway is None or self.operator_sessions is None:
                    raise LatticeConflict('native inquiry gateway is not assembled in this service')
                from .execution.providers.codex import InquiryTools
                scope = self.inquiry_gateway.scope_for_attempt(attempt_id)
                lifetime = min(int(self.store.config.provider_execution_seconds) + 60, self.operator_sessions.ttl_seconds)
                inquiry_token = self.inquiry_gateway.issue(self.operator_sessions, scope, lifetime_seconds=lifetime)
                inquiry_tools = InquiryTools(endpoint=f'http://127.0.0.1:{self.store.config.port}',
                    capability=inquiry_token, inquiry_id=scope[0], round_id=scope[1], attempt_id=scope[2])

            observations = ObservationStore(self.store)

            def on_chunk(channel: str, chunk: bytes) -> None:
                # Raw admission precedes reactions; derived work has its own
                # bounded worker and never holds up the pipe-draining callback.
                observations.append(attempt_id, channel, chunk, index=False)
                if channel == 'stdout' and b'\n' in chunk:
                    self._schedule_observation(attempt_id)
                self.store.heartbeat_attempt(attempt_id, int(time.time()) + self.store.config.lease_seconds)

            def on_journal(root: Path) -> None:
                nonlocal journal
                journal = root
                membership = initial_membership(root, self.store.blobs)
                self.store.record_event(project_id=project_id, event_type="attempt.journal", subject_type="attempt", subject_id=attempt_id, payload={"invocation_id":invocation["invocation_id"], **membership})
                from .inquiry_limits import record_execution_window
                record_execution_window(self.store, attempt_id, float(self.store.config.provider_execution_seconds))

            def on_input_admitted(offset: int, raw: bytes) -> None:
                ObservationStore(self.store).admit_input(attempt_id, offset, raw)

            def on_sidecar(name: str, offset: int, raw: bytes, source: dict) -> None:
                ObservationStore(self.store).append(attempt_id, f'sidecar:{name}', raw, offset=offset, source=source, index=False)

            self._recovery_loop = asyncio.get_running_loop()
            def invoke_provider():
                guarded_request = self.store.material_dispatch_request(invocation["invocation_id"])
                launch_options = {}
                if guarded_request is not None:
                    submission = ExecutionSubmissionV1.model_validate(guarded_request)

                    def check_material_authority(root):
                        observation = authorize_material_dispatch(submission, self.store.config.octopus_base_url,
                                                                   cancel_event=cancel)
                        write_new_json(root / "material-dispatch-authority.json", observation)

                    launch_options["before_launch"] = check_material_authority
                return invoke_subscription(
                    adapter,
                    prompt=prompt,
                    system_prompt=system_prompt,
                    **({"assistant_history": assistant_history} if assistant_history else {}),
                    schema=output_contract.provider_schema(),
                    **({'output_mode': output_contract.mode} if invocation['route'].get('response_transport') == 'native-text' else {}),
                    **({'inquiry_tools': inquiry_tools} if inquiry_tools is not None else {}),
                    runs_dir=self.store.config.runs,
                    subject=invocation["invocation_id"],
                    effort=invocation["route"]["effort"],
                    timeout=float(self.store.config.provider_execution_seconds),
                    cancel_event=cancel,
                    on_chunk=on_chunk,
                    on_journal=on_journal,
                    on_input_admitted=on_input_admitted,
                    on_sidecar=on_sidecar,
                    **({"native_approval_callback": NativeApprovalCallback(self.store, attempt_id, owner_boot_id=self.boot_id, cancel_event=cancel)} if invocation["route"]["approval_policy"] == "on-request" else {}),
                    **execution_policy(invocation["route"]),
                    **launch_options,
                )

            payload, journal = await join_work(invoke_provider)
            if output_contract.mode == "conversation":
                response = payload.get("response")
                if not isinstance(response, str):
                    raise SubscriptionInvocationFailed("malformed_output", "provider response lacked response text", journal=journal)
                artifacts = payload.get("artifacts")
                if not isinstance(artifacts, list) or any(
                    not isinstance(item, dict)
                    or set(item) != {"name", "media_type", "content"}
                    or not all(isinstance(item[key], str) for key in ("name", "media_type", "content"))
                    for item in artifacts
                ):
                    raise SubscriptionInvocationFailed("malformed_output", "provider response contained invalid artifacts", journal=journal)
            elif output_contract.mode == "json":
                if set(payload) != {"payload"}:
                    raise SubscriptionInvocationFailed("malformed_output", "provider response lacked the contracted JSON payload", journal=journal)
                response = canonical_bytes(payload["payload"]).decode("utf-8")
                artifacts = [{"name": "result.json", "media_type": "application/json", "content": response}]
            else:
                response = payload.get("content")
                if not isinstance(response, str):
                    raise SubscriptionInvocationFailed("malformed_output", f"provider response lacked contracted {output_contract.mode} content", journal=journal)
                extension = "md" if output_contract.mode == "markdown" else "txt"
                artifacts = [{"name": f"result.{extension}", "media_type": output_contract.media_type or "text/plain", "content": response}]
            self.store.finish_successful_attempt(attempt_id, response=response, artifacts=artifacts, journal_path=str(journal), runtime_receipt=await join_work(bound_runtime_receipt, journal))
        except SubscriptionInvocationFailed as error:
            terminal = AttemptState.interrupted if error.kind == "operator_interruption" else AttemptState.failed
            receipt = await join_work(recover_runtime_receipt, error.journal)
            self.store.finish_attempt(attempt_id, state=terminal, failure_kind=error.kind, error_text=str(error), journal_path=str(error.journal) if error.journal else None, runtime_receipt=receipt)
        except BaseException as error:  # execution boundary must always terminalize
            self.store.finish_attempt(
                attempt_id,
                state=AttemptState.failed,
                failure_kind="harness_failure",
                error_text=f"{type(error).__name__}: {error}",
                journal_path=str(journal) if journal else None,
                runtime_receipt=await join_work(recover_runtime_receipt, journal),
            )
        finally:
            if inquiry_token is not None:
                self.operator_sessions.revoke_inquiry(inquiry_token)

        # Successful work keeps its result even if its waiter was cancelled
        # during derived processing. Re-raise only after actual terminalization.
        if interrupted is not None:
            raise interrupted
