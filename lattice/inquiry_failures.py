"""Fold retained control outcomes inside their existing write transaction."""
from __future__ import annotations

import json

from .canonical import canonical_bytes, sha256_bytes


# Inspection and working notes neither repeat a control nor repair it. In
# particular, an expected diagnostic refusal must not exhaust recovery.
OBSERVATIONAL = frozenset({'read', 'observations', 'context', 'diagnostics', 'wait',
    'checkpoint', 'member_read', 'member_asker', 'group_wait', 'group_checkpoint'})


def settle_failed_controls(store, conn, *, subject_type, subject_id, project_id):
    """Atomically escalate the third unchanged failed control, retaining history.

    Transport request IDs and rationales do not distinguish operations. The
    action and observed target revision do; a corrected action, successful
    control or explicit supervising control starts a new sequence.
    """
    actions = {}
    previous, failures, keys = None, 0, []
    latest_failed_control = False
    for row in conn.execute('SELECT event_type,payload_json FROM events '
            'WHERE subject_type=? AND subject_id=? ORDER BY seq', (subject_type, subject_id)):
        kind = row['event_type'].removeprefix(subject_type + '.')
        payload = json.loads(row['payload_json'])
        if kind == 'control':
            previous, failures, keys = None, 0, []
        elif kind == 'gateway-intent':
            request = payload['request']
            actions[payload['key']] = (request.get('action'), request.get('expected_respondent_revision'))
        elif kind == 'decision':
            actions[payload['key']] = (payload['action'], payload['respondent_revision'])
        elif kind == 'action-result':
            latest_failed_control = False
            if payload['key'] not in actions:
                continue
            action, revision = actions[payload['key']]
            if action is None or action['operation'] in OBSERVATIONAL:
                continue
            semantic = {key: value for key, value in action.items()
                if key not in {'rationale', 'after', 'limit', 'offset', 'characters'}}
            if subject_type == 'inquiry-group':
                # Its coordinating revision advances for failed intent admission
                # too. A new receipt is not a changed operation or a repair.
                revision = None
                if not action['operation'].startswith('member_'):
                    semantic.pop('member', None)
                if action['operation'] not in {'member_direct', 'member_pause', 'member_resume', 'member_stop'}:
                    semantic.pop('expected_member_cursor', None)
                if action['operation'] in {'member_create', 'member_pause', 'member_resume', 'member_stop'}:
                    semantic.pop('content', None)
            else:
                # Only arguments consumed by the actual control distinguish an
                # adapted operation from another receipt for unchanged work.
                if action['operation'] != 'continue':
                    semantic.pop('effort', None)
                if action['operation'] not in {'send', 'continue', 'summary'}:
                    semantic.pop('context_selection', None)
                if action['operation'] in {'continue', 'interrupt'}:
                    semantic.pop('content', None)
            identity = sha256_bytes(canonical_bytes([semantic, revision]))
            if payload['result'].get('ok', True):
                previous, failures, keys = None, 0, []
            else:
                latest_failed_control = True
                failures = failures + 1 if previous == identity else 1
                keys = keys + [payload['key']] if previous == identity else [payload['key']]
                previous = identity
    if failures < 3 or not latest_failed_control:
        return
    parent = None
    if subject_type == 'inquiry':
        parent = conn.execute("""SELECT subject_id FROM events
            WHERE subject_type='inquiry-group' AND
              ((event_type='inquiry-group.member-linked' AND json_extract(payload_json,'$.inquiry_id')=?)
               OR (event_type='inquiry-group.created' AND EXISTS
                 (SELECT 1 FROM json_each(payload_json,'$.request.members') m
                  WHERE json_extract(m.value,'$.inquiry_id')=?)))
            ORDER BY seq DESC LIMIT 1""", (subject_id, subject_id)).fetchone()
    responsible = 'lieutenant' if parent else 'owner'
    store._event(conn, project_id=project_id, event_type=subject_type + '.settled',
        subject_type=subject_type, subject_id=subject_id,
        payload={'state': 'needs_attention',
            'content': f'Three consecutive failures of the same control require {responsible} assistance.',
            'responsible_operator': responsible,
            'responsible_group_id': parent[0] if parent else None,
            'next_action': 'Inspect the retained failures, repair or redirect the operation, then explicitly resume.',
            'failure_ceiling': {'operation_sha256': previous, 'consecutive_failures': failures,
                'operation_keys': keys}})
