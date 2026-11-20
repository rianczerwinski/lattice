"""One durable early warning per owned invocation, using its dispatch clock."""
from __future__ import annotations

import json
import time

from .conversations import receipt, replay


# Leave six minutes of the ordinary thirty-minute allowance for an operator
# turn. This is an initial notification setting, not a shorter hard deadline.
WARNING_FRACTION = 0.8


def record_execution_window(store, attempt_id, seconds):
    """Bind the budget immediately before native dispatch, after preparation."""
    attempt = store.get_attempt(attempt_id)
    return store.record_event(project_id=store.get_invocation(attempt['invocation_id'])['project_id'],
        event_type='attempt.execution-window', subject_type='attempt', subject_id=attempt_id,
        payload={'invocation_id': attempt['invocation_id'], 'owner_boot_id': attempt['owner_boot_id'],
            'dispatch_monotonic': time.monotonic(), 'timeout_seconds': seconds,
            'warning_fraction': WARNING_FRACTION,
            'clock_scope': 'current execution owner; dispatch precedes native process supervision'})


def observe_execution_limits(store, boot_id, *, now=None, scope_id=None):
    """Persist notifications with their active-attempt check and deduplication.

    A service restart reconciles earlier owners' attempts before dispatching
    replacements. Never interpret a previous owner's monotonic clock as this
    owner's active deadline. The provider kernel still enforces the hard bound.
    """
    from .inquiries import InquiryStore
    from .inquiry_groups import InquiryGroupStore

    now = time.monotonic() if now is None else now
    with store._connect() as conn:
        windows = conn.execute("""SELECT v.event_id,v.subject_id,v.payload_json,
            r.conversation_id,i.project_id,i.invocation_id FROM events v
            JOIN attempts a ON a.attempt_id=v.subject_id
            JOIN invocations i USING(invocation_id)
            JOIN conversation_executions x USING(invocation_id)
            JOIN conversation_rounds r USING(round_id)
            WHERE v.event_type='attempt.execution-window' AND v.subject_type='attempt'
                AND a.state='running' AND a.owner_boot_id=?
                AND NOT EXISTS (SELECT 1 FROM events n WHERE n.subject_type='attempt'
                    AND n.subject_id=a.attempt_id AND n.event_type='attempt.execution-limit-warning')
            ORDER BY v.seq""", (boot_id,)).fetchall()
    emitted = 0
    for window in windows:
        bound = json.loads(window['payload_json'])
        elapsed = now - bound['dispatch_monotonic']
        if bound['owner_boot_id'] != boot_id or elapsed < bound['timeout_seconds'] * bound['warning_fraction']:
            continue
        inquiry_targets = []
        for inquiry in InquiryStore(store).list(window['project_id']):
            for role, field in (('respondent', 'respondent_conversation_id'), ('asker', 'operator_conversation_id')):
                if inquiry[field] == window['conversation_id']:
                    inquiry_targets.append((inquiry['inquiry_id'], role))
        group_targets = [g['group_id'] for g in InquiryGroupStore(store).list(window['project_id'])
            if g['operator_conversation_id'] == window['conversation_id']]
        if not inquiry_targets and not group_targets:
            continue
        if scope_id is not None and scope_id not in {iid for iid, _ in inquiry_targets} | set(group_targets):
            continue
        scope = 'execution-limit-warning:' + window['subject_id']
        request = {'window_event_id': window['event_id']}
        with store.transaction() as conn:
            if replay(conn, scope, 'warning', request) is not None:
                continue
            active = conn.execute("SELECT state,owner_boot_id FROM attempts WHERE attempt_id=?",
                (window['subject_id'],)).fetchone()
            if active is None or active['state'] != 'running' or active['owner_boot_id'] != boot_id:
                continue
            payload = {'attempt_id': window['subject_id'], 'invocation_id': window['invocation_id'],
                'conversation_id': window['conversation_id'],
                'window_event_id': window['event_id'], 'timeout_seconds': bound['timeout_seconds'],
                'elapsed_dispatch_seconds': elapsed,
                'estimated_remaining_seconds': max(0, bound['timeout_seconds'] - elapsed),
                'content': 'The execution allowance is approaching its bound. Inspect retained progress; '
                    'choose whether to wait, interrupt at a useful boundary, or prepare a bounded continuation. '
                    'This warning neither extends nor cancels the request.'}
            event = store._event(conn, project_id=window['project_id'],
                event_type='attempt.execution-limit-warning', subject_type='attempt',
                subject_id=window['subject_id'], payload=payload)
            for iid, role in inquiry_targets:
                store._event(conn, project_id=window['project_id'], event_type='inquiry.execution-limit-warning',
                    subject_type='inquiry', subject_id=iid, payload={**payload, 'role': role})
            for gid in group_targets:
                store._event(conn, project_id=window['project_id'], event_type='inquiry-group.execution-limit-warning',
                    subject_type='inquiry-group', subject_id=gid, payload={**payload, 'role': 'lieutenant'})
            receipt(conn, scope, 'warning', request, {'event_id': event})
        emitted += 1
    return emitted
