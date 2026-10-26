"""Ledger-backed admission holds; no timers, process ownership or deployment actions.

The existing events_subject_seq index makes each gate one latest-event lookup.
SQLite's IMMEDIATE writer reservation serializes the hold with admission. Old
executables that do not call this gate remain outside the protocol.
"""
from __future__ import annotations

import asyncio
from contextvars import ContextVar
from contextlib import contextmanager

import json
import threading
import time
from typing import Any

from .canonical import canonical_bytes, sha256_bytes, stamp

SUBJECT = "runtime-admission"
EVENT = "maintenance.state"
_RECOVERY = ContextVar("maintenance_recovery", default=None)


class MaintenanceDeferred(RuntimeError):
    """No execution/mutation was accepted by the rejecting transaction."""

    def __init__(self, state: dict, operation: str):
        self.state = state
        self.operation = operation
        super().__init__(f"maintenance {state['phase']} defers {operation}; explicit release required")


def identity(store, conn) -> dict:
    root = store.config.data_root.resolve(strict=True)
    directory, database = root.stat(), store.config.database.stat()
    origin = conn.execute("SELECT applied_at FROM schema_migrations ORDER BY version LIMIT 1").fetchone()
    return {"root": str(root), "root_device": directory.st_dev, "root_inode": directory.st_ino,
            "database_device": database.st_dev, "database_inode": database.st_ino,
            "schema_origin": origin[0]}


def state(conn) -> dict:
    row = conn.execute("SELECT event_id,payload_json,payload_sha256 FROM events WHERE subject_type='maintenance' AND subject_id=? AND event_type=? ORDER BY seq DESC LIMIT 1", (SUBJECT, EVENT)).fetchone()
    if row is None:
        return {"phase": "serving", "event_id": None, "maintenance_id": None}
    raw = row['payload_json'].encode('utf-8')
    if sha256_bytes(raw) != row['payload_sha256']:
        raise OSError('maintenance state hash mismatch')
    result = json.loads(raw)
    if result.get('kind') != 'lattice-maintenance-state-v1' or result.get('phase') not in ('serving', 'draining', 'frozen', 'recovering'):
        raise OSError('unsupported maintenance state; admission remains closed')
    return {**result, 'event_id': row['event_id']}


def gate(conn, *, execution: bool = False, store=None) -> None:
    current = state(conn)
    if store is not None and current['phase'] != 'serving' and current.get('identity') != identity(store, conn):
        raise MaintenanceDeferred(current, 'historical hold adoption required')
    recovering = current['phase'] == 'recovering' and _RECOVERY.get() == current['event_id']
    if (current['phase'] in ('frozen', 'recovering') and not recovering) or (execution and current['phase'] != 'serving'):
        raise MaintenanceDeferred(current, 'execution' if execution else 'mutation')


def blockers(conn, *, limit: int = 100) -> dict:
    # Pending requests are intentionally absent. Active identities survive an
    # interrupted operator and require explicit reconciliation, never PID expiry.
    queries = (
        ('attempt', "SELECT attempt_id FROM attempts WHERE state IN ('leased','running') LIMIT ?"),
        ('lease', "SELECT lease_id FROM leases WHERE state='active' LIMIT ?"),
        ('run-attempt', "SELECT attempt_id FROM run_attempts WHERE state IN ('running','waiting','stopping') LIMIT ?"),
        ('import', "SELECT import_id FROM conversation_imports WHERE state='running' LIMIT ?"),
        ('workflow-command', "SELECT command_id FROM workflow_commands WHERE state='running' LIMIT ?"),
    )
    result = []
    truncated = False
    for kind, sql in queries:
        rows = conn.execute(sql, (limit + 1,)).fetchall()
        truncated |= len(rows) > limit
        result.extend({'kind': kind, 'id': row[0]} for row in rows[:limit])
    return {'items': result, 'truncated': truncated}


class Maintenance:
    def __init__(self, store):
        self.store = store

    def held(self) -> bool:
        with self.store._connect() as conn:
            return state(conn)['phase'] != 'serving'

    def status(self) -> dict[str, Any]:
        with self.store._connect() as conn:
            conn.execute('BEGIN')
            current = state(conn)
            target = identity(self.store, conn)
            active = blockers(conn)
            failed = conn.execute("SELECT payload_json,payload_sha256 FROM events WHERE subject_type='maintenance' AND subject_id=? AND event_type='maintenance.recovery-failed' ORDER BY seq DESC LIMIT 1", (SUBJECT,)).fetchone()
            last_failure = None
            if failed:
                raw = failed['payload_json'].encode()
                if sha256_bytes(raw) != failed['payload_sha256']:
                    raise OSError('maintenance recovery failure hash mismatch')
                detail = json.loads(raw)
                if detail['hold_event_id'] == current['event_id']:
                    last_failure = detail
        deadline = current.get('deadline_epoch')
        return {**current, 'hold_identity': current.get('identity'),
                'restore_receipt': (self.store.historical_restore['reference'] if getattr(self.store, 'historical_restore', None) else None),
                'identity': target, 'identity_matches': current.get('identity', target) == target,
                'blockers': active, 'recovery_failure': last_failure, 'overdue': current['phase'] != 'serving' and deadline is not None and time.time() >= deadline,
                'first_transition_limit': 'Executables without transactional gates require external caller quiescence and installer writer/active-work refusal.'}

    def transition(self, request, *, local_blockers=()) -> dict:
        from .store import LatticeConflict
        # Keep the original /1.0 request digest stable for ordinary retries.
        excluded = {'restore_receipt', 'source_identity'} if request.action != 'adopt-restore' else set()
        value = request.model_dump(mode='json', exclude=excluded)
        request_sha = sha256_bytes(canonical_bytes(value))
        # Only this narrow control operation can pass the frozen transaction
        # gate; ordinary Store/API callers receive no general bypass token.
        with self.store.transaction(_maintenance_control=True) as conn:
            current = state(conn)
            target = identity(self.store, conn)
            if value['identity'] != target:
                raise LatticeConflict('maintenance target identity changed')
            action = value['action']
            adoption = None
            if action == 'adopt-restore':
                from .historical_restore import maintenance_adoption_binding
                adoption = maintenance_adoption_binding(self.store, current, value)
            elif current['phase'] != 'serving' and current.get('identity', target) != target:
                raise LatticeConflict('historical maintenance hold requires explicit restore adoption')
            if current.get('request_sha256') == request_sha:
                return current
            if value['expected_event_id'] != current['event_id']:
                raise LatticeConflict('maintenance revision changed; inspect the current hold')
            if action == 'drain':
                if current['phase'] != 'serving':
                    raise LatticeConflict('another maintenance hold already exists')
                phase = 'draining'
            else:
                if (current['maintenance_id'] != value['maintenance_id'] or current.get('owner') != value['owner'] or current['phase'] == 'serving'):
                    raise LatticeConflict('maintenance identity/owner does not match the active hold')
                if action == 'adopt-restore':
                    if current.get('identity') == target:
                        raise LatticeConflict('restore adoption requires a historical source hold')
                    phase = 'frozen'
                elif action == 'freeze':
                    if current['phase'] != 'draining':
                        raise LatticeConflict('freeze requires a draining hold')
                    active = blockers(conn)
                    local = local_blockers() if callable(local_blockers) else local_blockers
                    if active['items'] or local:
                        raise LatticeConflict('maintenance drain blocked: ' + json.dumps({**active, 'local': local}))
                    phase = 'frozen'
                else:
                    phase = 'recovering'
            payload = {'kind': 'lattice-maintenance-state-v1', 'phase': phase,
                       'maintenance_id': value['maintenance_id'], 'owner': value['owner'],
                       'reason': value['reason'], 'identity': target,
                       'runtime_id': self.store.config.runtime_id, 'previous_event_id': current['event_id'],
                       'request_sha256': request_sha, 'changed_at': stamp(),
                       'deadline_epoch': value['deadline_epoch'] if action == 'drain' else current.get('deadline_epoch')}
            if adoption is not None or current.get('restore_adoption') is not None:
                payload['restore_adoption'] = adoption or current['restore_adoption']
            event_id = self.store._event(conn, project_id=None, event_type=EVENT, subject_type='maintenance', subject_id=SUBJECT, payload=payload)
        return {**payload, 'event_id': event_id}


    def finish_recovery(self, event_id: str) -> dict:
        from .store import LatticeConflict
        with self.store.transaction(_maintenance_control=True) as conn:
            current = state(conn)
            if current['phase'] != 'recovering' or current['event_id'] != event_id or current['identity'] != identity(self.store, conn):
                raise LatticeConflict('recovery hold identity/revision changed')
            payload = {key: value for key, value in current.items() if key != 'event_id'}
            payload.update(phase='serving', previous_event_id=event_id, changed_at=stamp())
            published = self.store._event(conn, project_id=None, event_type=EVENT,
                subject_type='maintenance', subject_id=SUBJECT, payload=payload)
        return {**payload, 'event_id': published}

    def recovery_failed(self, event_id: str, error: Exception) -> None:
        with self.store.transaction(_maintenance_control=True) as conn:
            self.store._event(conn, project_id=None, event_type='maintenance.recovery-failed',
                subject_type='maintenance', subject_id=SUBJECT,
                payload={'hold_event_id': event_id, 'error': f'{type(error).__name__}: {error}'})


@contextmanager
def recovery_scope(event_id):
    """Trusted startup mutations only; execution claims remain fenced."""
    token = _RECOVERY.set(event_id)
    try:
        yield
    finally:
        _RECOVERY.reset(token)


class PublicationOwners:
    """Snapshot ownership without entering the loop or acquiring a Store lock.

    Register before dispatch, release only at actual task/future settlement.
    The mutex protects the dictionary only: launch and callbacks run outside it,
    so a writer can inspect ownership without an opposite lock-order edge.
    """
    def __init__(self):
        self._lock = threading.Lock()
        self._active = {}

    def snapshot(self) -> tuple[str, ...]:
        with self._lock:
            return tuple(self._active.values())

    def _finish(self, token) -> None:
        with self._lock:
            self._active.pop(token, None)

    def start(self, label: str, launch):
        token = object()
        with self._lock:
            self._active[token] = label
        try:
            work = launch()
        except BaseException:
            self._finish(token)
            raise
        work.add_done_callback(lambda _work: self._finish(token))
        return work


class OwnedMutations:
    """Own the entire ASGI response/background lifetime through cancellation.

    Cancelling a caller cannot cancel a dispatched thread. Shield the handler
    instead, retaining ownership until it observes its thread's actual result.
    This covers application-owned work, not arbitrary unregistered external I/O.
    """
    def __init__(self, app, *, active):
        self.app, self.active = app, active

    async def __call__(self, scope, receive, send):
        if scope['type'] != 'http' or scope['method'] not in {'POST', 'PUT', 'PATCH', 'DELETE'}:
            return await self.app(scope, receive, send)
        def launch():
            return asyncio.create_task(self.app(scope, receive, send), name='mutation:' + scope['path'])
        task = (launch() if scope['path'] == '/api/v1/maintenance'
                else self.active.start('request:' + scope['path'], launch))
        interrupted = False
        while True:
            try:
                result = await asyncio.shield(task)
                break
            except asyncio.CancelledError:
                if task.cancelled():
                    raise
                interrupted = True
        if interrupted:
            raise asyncio.CancelledError
        return result
