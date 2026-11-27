"""Inquiry capacity over existing execution leases, under the admission writer.

No in-memory semaphore owns capacity. The caller of enforce must hold the same
BEGIN IMMEDIATE transaction that creates the attempt and its lease.
"""
from __future__ import annotations

from collections import Counter
import json

from .inquiry_group_contracts import InquiryScheduling


class InquiryAdmissionDeferred(RuntimeError):
    def __init__(self, status):
        self.status = status
        super().__init__(status['reason'])


def _groups(conn, project_id):
    # Both predicates are selective in small fixtures. In a large project the
    # project index includes all provider output; seek the metadata namespace.
    for row in conn.execute("SELECT subject_id,payload_json FROM events INDEXED BY events_subject_seq WHERE subject_type='inquiry-group' "
            "AND event_type='inquiry-group.created' AND project_id=? ORDER BY seq", (project_id,)):
        request = json.loads(row['payload_json'])['request']
        yield row['subject_id'], request


def _respondents(conn, group_id, request):
    respondents = [member['respondent_conversation_id'] for member in request['members']]
    respondents.extend(json.loads(row[0])['respondent_conversation_id'] for row in conn.execute(
        "SELECT payload_json FROM events WHERE subject_type='inquiry-group' AND subject_id=? "
        "AND event_type='inquiry-group.member-created' ORDER BY seq", (group_id,)))
    return respondents


def _scope(conn, group_id, request):
    respondents = _respondents(conn, group_id, request)
    operators = []
    settings = request.get('scheduling')
    for row in conn.execute("SELECT event_type,payload_json FROM events WHERE subject_type='inquiry-group' "
            "AND subject_id=? AND event_type IN ('inquiry-group.operator-bound','inquiry-group.scheduling') ORDER BY seq", (group_id,)):
        payload = json.loads(row['payload_json'])
        if row['event_type'] == 'inquiry-group.operator-bound':
            operators.append(payload['operator_conversation_id'])
        else:
            settings = payload
    for row in conn.execute("SELECT payload_json FROM events INDEXED BY events_subject_seq WHERE subject_type='inquiry' "
            "AND event_type='inquiry.created' AND project_id=?", (request['project_id'],)):
        payload = json.loads(row['payload_json'])
        if payload['respondent_conversation_id'] in respondents:
            operators.append(payload['operator_conversation_id'])
    return respondents, operators, InquiryScheduling.model_validate(settings or {}).model_dump()


def _status(conn, group_id, request):
    respondents, operators, limits = _scope(conn, group_id, request)
    slots = ','.join('?' for _ in respondents)
    active = list(conn.execute("SELECT a.attempt_id,r.conversation_id,i.route_json FROM attempts a "
        "JOIN invocations i USING(invocation_id) JOIN conversation_executions e USING(invocation_id) "
        "JOIN conversation_rounds r USING(round_id) WHERE a.state IN ('leased','running') "
        f"AND r.conversation_id IN ({slots})", respondents))
    by_provider = Counter(json.loads(row['route_json'])['provider'] for row in active)
    pending_operators = []
    if operators:
        slots = ','.join('?' for _ in operators)
        pending_operators = [row[0] for row in conn.execute(
            f"SELECT DISTINCT r.conversation_id FROM conversation_rounds r WHERE r.conversation_id IN ({slots}) "
            "AND (r.state='queued' OR (r.state='active' AND EXISTS (SELECT 1 FROM conversation_executions e "
            "JOIN invocations i USING(invocation_id) WHERE e.round_id=r.round_id AND i.state='sealed' "
            "AND e.ordinal=(SELECT MAX(x.ordinal) FROM conversation_executions x WHERE x.round_id=r.round_id) "
            "AND NOT EXISTS (SELECT 1 FROM attempts a WHERE a.invocation_id=i.invocation_id))))", operators)]
    return {'group_id': group_id, 'limits': limits, 'active_respondents': len(active),
        'active_by_provider': dict(by_provider), 'pending_operators': pending_operators}


def _reason(status, provider):
    return ('operator_priority' if status['pending_operators'] else
        'inquiry_limit' if status['active_respondents'] >= status['limits']['max_respondents'] else
        'provider_limit' if status['active_by_provider'].get(provider, 0) >= status['limits']['max_per_provider'] else None)


def admission(conn, invocation_id):
    row = conn.execute("SELECT r.conversation_id,i.project_id,i.route_json FROM invocations i "
        "JOIN conversation_executions e USING(invocation_id) JOIN conversation_rounds r USING(round_id) "
        "WHERE i.invocation_id=?", (invocation_id,)).fetchone()
    if row is None:
        return None
    for group_id, request in _groups(conn, row['project_id']):
        if row['conversation_id'] not in _respondents(conn, group_id, request):
            continue
        status = _status(conn, group_id, request)
        provider = json.loads(row['route_json'])['provider']
        reason = _reason(status, provider)
        return {**status, 'state': 'waiting' if reason else 'eligible', 'reason': reason, 'provider': provider}
    return None


def enforce(conn, invocation_id):
    status = admission(conn, invocation_id)
    if status is not None and status['reason']:
        raise InquiryAdmissionDeferred(status)


def group_status(conn, group_id, request):
    status = _status(conn, group_id, request)
    respondents = _respondents(conn, group_id, request)
    slots = ','.join('?' for _ in respondents)
    waiting = []
    for row in conn.execute("SELECT i.invocation_id,i.route_json,r.conversation_id FROM conversation_rounds r "
            "JOIN conversation_executions e USING(round_id) JOIN invocations i USING(invocation_id) "
            f"WHERE r.conversation_id IN ({slots}) AND r.state='active' AND i.state='sealed' "
            "AND e.ordinal=(SELECT MAX(x.ordinal) FROM conversation_executions x WHERE x.round_id=r.round_id) "
            "AND NOT EXISTS (SELECT 1 FROM attempts a WHERE a.invocation_id=i.invocation_id)", respondents):
        provider = json.loads(row['route_json'])['provider']
        reason = _reason(status, provider)
        if reason:
            waiting.append({'conversation_id': row['conversation_id'], 'invocation_id': row['invocation_id'],
                'reason': reason, 'provider': provider})
    return {**status, 'waiting': waiting}
