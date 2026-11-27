"""Fold retained control outcomes inside their existing write transaction."""
from __future__ import annotations

import json

from .canonical import canonical_bytes, sha256_bytes
from .conversations import receipt, replay


# Inspection and working notes neither repeat a control nor repair it. In
# particular, an expected diagnostic refusal must not exhaust recovery.
OBSERVATIONAL = frozenset({'read', 'observations', 'context', 'diagnostics', 'wait',
    'checkpoint', 'member_read', 'member_asker', 'group_wait', 'group_checkpoint'})


def supervising_group_id(conn, inquiry_id, project_id):
    declared = conn.execute("""SELECT json_extract(payload_json,'$.supervising_group_id') FROM events
        WHERE subject_type='inquiry' AND subject_id=? AND project_id=? AND event_type='inquiry.created'""",
        (inquiry_id, project_id)).fetchone()
    if declared and declared[0]:
        return declared[0]
    row = conn.execute("""SELECT subject_id FROM events
        WHERE subject_type='inquiry-group' AND project_id=? AND
          ((event_type='inquiry-group.member-linked' AND json_extract(payload_json,'$.inquiry_id')=?)
           OR (event_type='inquiry-group.created' AND EXISTS
             (SELECT 1 FROM json_each(payload_json,'$.request.members') m
              WHERE json_extract(m.value,'$.inquiry_id')=?)))
        ORDER BY seq DESC LIMIT 1""", (project_id, inquiry_id, inquiry_id)).fetchone()
    return row[0] if row else None


def attention_status(settlement, *, group_id=None):
    """Project the handoff from the retained settlement, including older events."""
    payload = settlement['payload']
    responsible = payload.get('responsible_operator') or ('lieutenant' if group_id else 'owner')
    attempts = payload.get('attempts', ())
    attempt = next((a for a in reversed(attempts) if a.get('failure_kind')), {})
    kind = attempt.get('failure_kind')
    next_action = payload.get('next_action') or {
        'authentication': ('Check which subscription requires sign-in and ask its owner to reconnect.' if responsible == 'lieutenant'
            else 'Reconnect the affected provider subscription, then resume the retained request.'),
        'subscription_exhausted': 'Check when the selected subscription resets before resuming the retained request.',
        'harness_failure': 'Inspect the affected conversation’s last execution, repair its harness, then resume.',
        'policy_refusal': 'Review the refusal and the granted scope before deciding how to proceed.',
    }.get(kind, 'Inspect the retained conversation, then resume or redirect the work.')
    return {'responsible_operator': responsible,
            'responsible_group_id': (payload.get('responsible_group_id') or group_id) if responsible == 'lieutenant' else None,
            'next_action': next_action, 'source_event_cursor': settlement['seq'],
            'failure_kind': kind, 'attempt_id': attempt.get('attempt_id')}


def _latest_controller_authority(conn, subject_type, subject_id):
    row = conn.execute("""SELECT seq,event_id,event_type,subject_id FROM events
        WHERE subject_type=? AND subject_id=? AND event_type IN
        ('inquiry.control','inquiry.direction','inquiry.settled','inquiry-group.control','inquiry-group.settled')
        ORDER BY seq DESC LIMIT 1""", (subject_type, subject_id)).fetchone()
    return dict(row) if row else None


def record_controller_failure(store, observed, content, *, parent=None, recovery=None):
    """Retain a failed step without displacing a newer control or direction."""
    subject_type = 'inquiry' if 'inquiry_id' in observed else 'inquiry-group'
    subject_id = observed['inquiry_id'] if subject_type == 'inquiry' else observed['group_id']
    with store.transaction() as conn:
        authority = _latest_controller_authority(conn, subject_type, subject_id)
        newer = authority if authority and authority['seq'] > observed['event_cursor'] else None
        if parent:
            supervising = _latest_controller_authority(conn, 'inquiry-group', parent['group_id'])
            if supervising and supervising['seq'] > max(parent['event_cursor'], newer['seq'] if newer else 0):
                newer = supervising
        payload = {'content': content}
        if recovery is not None:
            payload['recovery'] = recovery
        if newer or observed['state'] == 'stopped':
            # The separate stop operation owns its acknowledgments and retries.
            kind = 'controller-failure'
            boundary = newer or authority
            payload.update(newer_authority=newer, preserved_stop=observed['state'] == 'stopped')
            key = sha256_bytes(canonical_bytes([kind, boundary, payload]))
        else:
            kind = 'settled'
            payload.update(state='needs_attention', responsible_operator='lieutenant' if parent else 'owner',
                           responsible_group_id=parent['group_id'] if parent else None,
                           next_action='Inspect the retained controller failure, repair or redirect work, then resume.')
            key = 'controller-error:' + str(observed['event_cursor'])
        scope = 'inquiry-controller:' + subject_id
        request = {'kind': kind, 'payload': payload}
        if replay(conn, scope, key, request) is not None:
            return False
        event = store._event(conn, project_id=observed['request']['project_id'],
            event_type=subject_type + '.' + kind, subject_type=subject_type, subject_id=subject_id, payload=payload)
        receipt(conn, scope, key, request, {'event_id': event})
        return True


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
    parent = supervising_group_id(conn, subject_id, project_id) if subject_type == 'inquiry' else None
    responsible = 'lieutenant' if parent else 'owner'
    store._event(conn, project_id=project_id, event_type=subject_type + '.settled',
        subject_type=subject_type, subject_id=subject_id,
        payload={'state': 'needs_attention',
            'content': f'Three consecutive failures of the same control require {responsible} assistance.',
            'responsible_operator': responsible,
            'responsible_group_id': parent,
            'next_action': 'Inspect the retained failures, repair or redirect the operation, then explicitly resume.',
            'failure_ceiling': {'operation_sha256': previous, 'consecutive_failures': failures,
                'operation_keys': keys}})
