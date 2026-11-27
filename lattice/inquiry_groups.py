"""Whole-inquiry supervision in the existing event and conversation ledger.

The inbox is a cursor over authoritative member transitions, not a copied
queue. A delivery is acknowledged only after its operator turn and effects
are retained. Replacement operators reuse the same requests and action keys.
"""
from __future__ import annotations

import json

from .canonical import canonical_bytes, sha256_bytes
from .contracts import OutputContractV2, ProviderRoute
from .conversation_contracts import ConversationCreate, ConversationSend, ConversationMutation, ConversationContinue
from .conversation_service import ConversationService
from .conversations import ConversationStore, replay, receipt
from .inquiries import InquiryStore, InquiryOperator
from .inquiry_contracts import InquiryCreate, InquiryControl
from .inquiry_group_contracts import InquiryGroupCreate, InquiryGroupAction, InquiryScheduling
from .store import LatticeConflict


LIEUTENANT_METHOD = """You are the owner's lieutenant for a persistent inquiry, not another respondent.
Own its purpose, understand the askers' findings and supervise useful progress through completion. Preserve the
owner's exact choices, source boundaries and disagreements. Each approved participant has one attentive asker.
Delegate source investigation to those relationships; choose what needs clarification, criticism, further work
or synthesis from what actually emerges. You may inspect their actual rounds and saved work, direct askers,
pause/resume/stop a participant, and retain your working checkpoint. Ordinary recovery stays internal. Bring the
owner only a real intent decision, missing authentication or authority beyond the retained grant.
Failed asker turns wake you before their inquiry exhausts recovery. Use member_asker to inspect that member's
retained asker rounds and typed attempt failures; member_read inspects its respondent. Both reads are paginated.
An existing respondent can be read before delegation without creating an asker.
Read assignment first. Only approved roster keys are targets. member_create materializes an available child
with its owner's exact route, title and assignment, without sending a request. It cannot add destinations.
Use member_delegate afterwards to conduct it through its asker. Create synthesis children when their source
work is ready; preserve independent synthesis conversations and provide deliberate source references.
Available child assignments are excerpts. member_read pages a declared child's full assignment before creation.
Use act with member_read, member_delegate,
member_direct, member_pause, member_resume or member_stop. Member controls require the observed member event
cursor; the act expected_revision is the group revision. After mutations use the returned group_revision.
group_checkpoint records understanding, evidence, open questions and next action. group_wait yields execution;
group_configure replaces respondent limits using content JSON with max_respondents and max_per_provider;
defaults are four total and two per provider. Operator requests have priority over new respondent starts.
Read scheduling for actual leased/running counts and waiting causes. Lower limits never interrupt active work.
new member findings or failures wake this same role. group_finish requires all approved assignments complete
and a substantive final report. group_escalate identifies the precise unresolved owner boundary. Do not issue
respondent questions over an asker's head. An unsuccessful lane must not strand healthy siblings. No shell,
ambient workspace, unrelated conversation, new provider, paid API or external publication is authorized here.
Use native tools for controls and ordinary prose for replies. Retain source references; agreement is not proof.
"""


class InquiryGroupStore:
    def __init__(self, store):
        self.store = store
        self.inquiries = InquiryStore(store)
        self.conversations = ConversationStore(store)

    def events(self, group_id, *, connection=None):
        if connection is None:
            with self.store._connect() as conn:
                return self.events(group_id, connection=conn)
        return [{**dict(r), 'payload': json.loads(r['payload_json'])} for r in connection.execute(
            "SELECT seq,event_type,payload_json FROM events WHERE subject_type='inquiry-group' AND subject_id=? ORDER BY seq", (group_id,))]

    def append(self, group_id, kind, payload, key, *, expected_revision=None):
        request = {'kind': kind, 'payload': payload}
        if expected_revision is not None:
            request['expected_revision'] = expected_revision
        with self.store.transaction() as conn:
            old = replay(conn, 'inquiry-group:' + group_id, key, request)
            if old is not None:
                return old
            group = self.get(group_id)
            if expected_revision is not None and group['revision'] != expected_revision:
                raise LatticeConflict('inquiry group changed before admission')
            event = self.store._event(conn, project_id=group['request']['project_id'],
                event_type='inquiry-group.' + kind, subject_type='inquiry-group', subject_id=group_id, payload=payload)
            if kind == 'action-result':
                from .inquiry_failures import settle_failed_controls
                settle_failed_controls(self.store, conn, subject_type='inquiry-group',
                    subject_id=group_id, project_id=group['request']['project_id'])
            return receipt(conn, 'inquiry-group:' + group_id, key, request, {'event_id': event})

    def _released(self, conn, group_id):
        """A stopped group may still cancel its members until stop acknowledgment."""
        latest = conn.execute("""SELECT event_type,payload_json FROM events
            WHERE subject_type='inquiry-group' AND subject_id=?
            AND event_type IN ('inquiry-group.control','inquiry-group.settled')
            ORDER BY seq DESC LIMIT 1""", (group_id,)).fetchone()
        if latest is None:
            return False
        payload = json.loads(latest['payload_json'])
        state = (payload['state'] if latest['event_type'] == 'inquiry-group.settled' else
            {'pause': 'paused', 'resume': 'active', 'stop': 'stopped'}[payload['action']])
        return state == 'completed' or (state == 'stopped' and conn.execute("""SELECT 1 FROM events
            WHERE subject_type='inquiry-group' AND subject_id=?
            AND event_type='inquiry-group.stop-ack' LIMIT 1""",
            (group_id,)).fetchone() is not None)

    def _assert_available(self, conn, conversation_id, *, group_id=None, parent_conversation_id=None):
        for row in conn.execute("""SELECT subject_id,event_type,payload_json FROM events
                WHERE subject_type='inquiry-group' AND event_type IN ('inquiry-group.created','inquiry-group.member-created',
                    'inquiry-group.operator-bound')"""):
            payload = json.loads(row['payload_json'])
            if row['event_type'] == 'inquiry-group.operator-bound':
                if payload['operator_conversation_id'] == conversation_id:
                    raise LatticeConflict('another lieutenant cannot be controlled as a participant')
                reserved = payload['operator_conversation_id'] == parent_conversation_id
            elif row['event_type'] == 'inquiry-group.created':
                reserved = any(m['respondent_conversation_id'] == conversation_id
                    for m in payload['request']['members'])
            else:
                reserved = payload['respondent_conversation_id'] == conversation_id
            if reserved and row['subject_id'] != group_id and not self._released(conn, row['subject_id']):
                if row['event_type'] == 'inquiry-group.operator-bound':
                    raise LatticeConflict('another inquiry group owns this child conversation')
                raise LatticeConflict('participant is already supervised by another group')

    def create(self, value: InquiryGroupCreate):
        gid = 'inquiry_group_' + sha256_bytes(canonical_bytes([value.project_id, value.idempotency_key]))[:32]
        existing = self.events(gid)
        if existing:
            original = existing[0]['payload']['request']
            # An omitted nested asker route inherits the original admission,
            # including a group interrupted before lieutenant provisioning.
            updates = {}
            for field in ('members', 'children'):
                routes = {item['key']: item['operator_route'] for item in original.get(field, [])}
                updates[field] = [item.model_copy(update={'operator_route': ProviderRoute.model_validate(routes[item.key])})
                    if item.key in routes and 'operator_route' not in item.model_fields_set else item
                    for item in getattr(value, field)]
            value = value.model_copy(update=updates)
        request = value.model_dump(mode='json')
        # Neutral new controls preserve earlier creation-receipt identities.
        if request['scheduling'] is None:
            request.pop('scheduling')
        if not request['children']:
            request.pop('children')
        if existing:
            if existing[0]['payload']['request'] != request:
                raise LatticeConflict('group idempotency key was reused with different bytes')
            if self.get(gid)['operator_conversation_id']:
                return self.get(gid)
        for member in value.members:
            target = self.conversations.get(member.respondent_conversation_id, limit=1)
            if target['project_id'] != value.project_id or target['owning_task_ref'] != value.owning_task_ref:
                raise LatticeConflict('participant is outside the declared project/owning task')
            with self.store._connect() as conn:
                self.inquiries._assert_assignment_available(conn, member.respondent_conversation_id,
                    allowed_inquiry_id=member.inquiry_id, supervising_group_id=gid,
                    parent_conversation_id=target['parent_conversation_id'])
            if member.inquiry_id:
                inquiry = self.inquiries.get(member.inquiry_id)
                if inquiry['respondent_conversation_id'] != member.respondent_conversation_id:
                    raise LatticeConflict('participant inquiry does not own the declared respondent')
                if inquiry['request']['operator_route'] != member.operator_route.model_dump(mode='json'):
                    raise LatticeConflict('attached asker route differs from the approved route')
        with self.store.transaction() as conn:
            # Reserve membership before provisioning. A crash leaves an explicit
            # resumable configuration, never an unowned billed operator.
            previous = conn.execute("SELECT payload_json FROM events WHERE subject_type='inquiry-group' AND event_type='inquiry-group.created' AND subject_id=?", (gid,)).fetchone()
            if previous is None:
                for member in value.members:
                    target = self.conversations.get(member.respondent_conversation_id, limit=1)
                    self.inquiries._assert_assignment_available(conn, member.respondent_conversation_id,
                        allowed_inquiry_id=member.inquiry_id, supervising_group_id=gid,
                        parent_conversation_id=target['parent_conversation_id'])
                self.store._event(conn, project_id=value.project_id, event_type='inquiry-group.created',
                    subject_type='inquiry-group', subject_id=gid, payload={'request': request})
            elif json.loads(previous[0])['request'] != request:
                raise LatticeConflict('group idempotency key was reused with different bytes')
        role = self.inquiries._operator_role(gid, value, instructions=LIEUTENANT_METHOD, title='Inquiry lieutenant')
        operator = self.conversations.create(ConversationCreate(project_id=value.project_id,
            owning_task_ref=value.owning_task_ref, title='Inquiry lieutenant / ' + gid,
            role_session_id=role['role_session_id'], route=value.operator_route,
            recovery_policy='portable', idempotency_key=gid + ':operator'))['conversation_id']
        self.append(gid, 'operator-bound', {'operator_conversation_id': operator, **role}, gid + ':operator-bound')
        return self.get(gid)

    def list(self, project_id=None):
        with self.store._connect() as conn:
            rows = conn.execute("SELECT subject_id FROM events INDEXED BY events_subject_seq WHERE subject_type='inquiry-group' AND event_type='inquiry-group.created'" +
                (' AND project_id=?' if project_id else ''), (project_id,) if project_id else ()).fetchall()
        return [self.get(r[0]) for r in rows]

    def get(self, group_id, *, connection=None):
        events = self.events(group_id, connection=connection)
        if not events:
            raise LatticeConflict('unknown inquiry group')
        created = {**events[0]['payload'], 'operator_conversation_id': None}
        state, report, checkpoint = 'provisioning', None, None
        cursor, revision = events[0]['seq'] - 1, events[0]['seq']
        links = {m['key']: m['inquiry_id'] for m in created['request']['members'] if m['inquiry_id']}
        specs = list(created['request']['members'])
        for event in events[1:]:
            kind, payload = event['event_type'].removeprefix('inquiry-group.'), event['payload']
            if kind == 'operator-bound':
                created.update(payload)
                if state == 'provisioning':
                    state = 'active'
            elif kind == 'control':
                state = {'pause': 'paused', 'resume': 'active', 'stop': 'stopped'}[payload['action']]
            elif kind == 'settled':
                state, report = payload['state'], payload['content']
            elif kind == 'member-linked':
                links[payload['member']] = payload['inquiry_id']
            elif kind == 'member-created':
                specs.append(payload)
            elif kind == 'checkpoint':
                checkpoint = {'seq': event['seq'], **payload}
            elif kind == 'delivery-ack':
                cursor = max(cursor, payload['cursor'])
            if kind in {'operator-bound', 'control', 'settled', 'member-linked', 'member-created', 'checkpoint', 'scheduling'}:
                revision = event['seq']
            elif kind == 'gateway-intent' and payload['request']['action'] is not None:
                if payload['request']['action']['operation'] not in ('member_read', 'member_asker', 'group_wait'):
                    revision = event['seq']
        members = []
        for spec in specs:
            iid = links.get(spec['key'])
            inquiry = self.inquiries.get(iid) if iid else None
            members.append({**spec, 'inquiry_id': iid, 'state': inquiry['state'] if inquiry else 'unassigned',
                'phase': inquiry['phase'] if inquiry else 'unassigned',
                'event_cursor': inquiry['event_cursor'] if inquiry else None,
                'operator_conversation_id': inquiry['operator_conversation_id'] if inquiry else None,
                'report': inquiry.get('report') if inquiry else None,
                'working_checkpoint': inquiry.get('working_checkpoint') if inquiry else None})
        last_control = max((e['seq'] for e in events if e['event_type'] == 'inquiry-group.control'), default=0)
        stop_failures = [e['payload'] for e in events if e['event_type'] == 'inquiry-group.stop-error' and e['seq'] > last_control]
        from .inquiry_scheduling import group_status
        with self.store._connect() as conn:
            conn.execute('BEGIN')
            scheduling = group_status(conn, group_id, created['request'])
        return {'group_id': group_id, **created, 'state': state, 'report': report,
            'scheduling': scheduling,
            'stop_failures': stop_failures, 'stop_error': stop_failures[-1] if stop_failures else None,
            'revision': revision, 'event_cursor': events[-1]['seq'], 'delivery_cursor': cursor,
            'working_checkpoint': checkpoint, 'members': members,
            'available_children': [c for c in created['request'].get('children', [])
                if c['key'] not in {m['key'] for m in members}],
            'stop_acknowledged': any(e['event_type'] == 'inquiry-group.stop-ack' for e in events)}

    @staticmethod
    def excerpt(text, *, source, offset=0, characters=4000):
        if text is None:
            return None
        end = min(len(text), offset + characters)
        return {'content': text[offset:end], 'offset': offset,
            'next_offset': end if end < len(text) else None,
            'total_characters': len(text), 'source': source}

    def member_view(self, member, *, offset=0, characters=4000):
        result = {k: member[k] for k in ('key', 'inquiry_id', 'respondent_conversation_id',
            'operator_conversation_id', 'state', 'phase', 'event_cursor')}
        source = {'inquiry_id': member['inquiry_id'], 'event_cursor': member['event_cursor']}
        result['report'] = self.excerpt(member['report'], source=source, offset=offset, characters=characters)
        checkpoint = member['working_checkpoint']
        result['working_checkpoint'] = (self.excerpt(checkpoint['content'], source={**source,
            'checkpoint_seq': checkpoint['seq']}, offset=offset, characters=characters) if checkpoint else None)
        return result

    def child_view(self, group_id, child, *, offset=0, characters=1000):
        return {**child, 'assignment': self.excerpt(child['assignment'], offset=offset,
            characters=characters, source={'group_id': group_id, 'child': child['key']})}

    def view(self, group_id):
        group = self.get(group_id)
        checkpoint = group['working_checkpoint']
        return {'group_id': group_id, 'revision': group['revision'], 'state': group['state'],
            'assignment': group['request']['assignment'], 'authorization': group['request']['authorization'],
            'working_checkpoint': self.excerpt(checkpoint['content'], source={'group_id': group_id,
                'checkpoint_seq': checkpoint['seq']}) if checkpoint else None,
            'delivery_cursor': group['delivery_cursor'],
            'scheduling': group['scheduling'],
            'available_children': [self.child_view(group_id, child) for child in group['available_children']],
            'members': [self.member_view(m) for m in group['members']]}

    def mailbox(self, group_id, *, limit=32):
        with self.store._connect() as conn:
            # Membership, acknowledged cursor and source reads share one cut.
            # A later event must not advance past a source queried before it.
            conn.execute('BEGIN')
            group = self.get(group_id, connection=conn)
            ids = [m['inquiry_id'] for m in group['members'] if m['inquiry_id']]
            askers = [m['operator_conversation_id'] for m in group['members'] if m['operator_conversation_id']]
            # Source transitions already commit with the state they describe.
            sources = [('inquiry-group', group_id), *(('inquiry', iid) for iid in ids),
                *(('conversation', cid) for cid in askers)]
            candidates = []
            for subject, identity in sources:
                kinds = {
                    'inquiry-group': ('inquiry-group.created', 'inquiry-group.control', 'inquiry-group.execution-limit-warning'),
                    'inquiry': ('inquiry.checkpoint', 'inquiry.settled', 'inquiry.control', 'inquiry.direction', 'inquiry.execution-limit-warning'),
                    'conversation': ('conversation.needs-attention',),
                }[subject]
                for kind in kinds:
                    candidates.extend(dict(r) for r in conn.execute('''SELECT seq,event_id,event_type,subject_id,payload_json
                        FROM events WHERE subject_type=? AND subject_id=? AND event_type=? AND seq>?
                        ORDER BY seq LIMIT ?''', (subject, identity, kind, group['delivery_cursor'], limit + 1)))
        ordered = sorted(candidates, key=lambda r: r['seq'])
        items = []
        for row in ordered[:limit]:
            raw = row.pop('payload_json')
            items.append({**row, 'payload': self.excerpt(raw, source={
                'subject_id': row['subject_id'], 'event_id': row['event_id']})})
        return {'after': group['delivery_cursor'], 'cursor': items[-1]['seq'] if items else group['delivery_cursor'],
            'items': items, 'has_more': len(ordered) > limit}

    def control(self, group_id, value: InquiryControl):
        current = self.get(group_id)
        if current['state'] in ('completed', 'stopped'):
            # Completed controls remain replayable after a lost acknowledgment.
            prior = next((e for e in self.events(group_id) if e['event_type'] == 'inquiry-group.control'
                and e['payload'].get('key') == value.idempotency_key), None)
            if prior is None and not (current['state'] == 'stopped' and value.action == 'stop'):
                raise LatticeConflict('terminal group requires a new explicit assignment')
        self.append(group_id, 'control', {'action': value.action, 'key': value.idempotency_key},
            value.idempotency_key, expected_revision=value.expected_event_cursor)
        return self.get(group_id)


class InquiryGroupOperator:
    def __init__(self, store, supervisor):
        self.store, self.supervisor = store, supervisor
        self.groups = InquiryGroupStore(store)
        self.inquiries = InquiryStore(store)
        self.conversations = ConversationStore(store)

    async def act(self, group_id, action: InquiryGroupAction, *, key):
        group = self.groups.get(group_id)
        if group['state'] != 'active':
            raise LatticeConflict('inquiry group is not active')
        member = next((m for m in group['members'] if m['key'] == action.member), None)
        if action.operation == 'member_read' and member is None:
            child = next((c for c in group['available_children'] if c['key'] == action.member), None)
            if child is not None:
                return {'child': self.groups.child_view(group_id, child,
                    offset=action.offset, characters=action.characters)}
        if action.operation == 'member_create':
            if member is not None:
                if not any(c['key'] == action.member for c in group['request'].get('children', [])):
                    raise LatticeConflict('target is not an approved child creation')
                return {'respondent_conversation_id': member['respondent_conversation_id'], 'already_created': True}
            child = next((c for c in group['available_children'] if c['key'] == action.member), None)
            if child is None:
                raise LatticeConflict('target is not an approved child creation')
            request = group['request']
            cid = self.conversations.create(ConversationCreate(project_id=request['project_id'],
                owning_task_ref=request['owning_task_ref'], title=child['title'], route=child['route'],
                parent_conversation_id=group['operator_conversation_id'],
                recovery_policy='portable', idempotency_key=group_id + ':child:' + child['key']))['conversation_id']
            self.groups.append(group_id, 'member-created', {'key': child['key'],
                'respondent_conversation_id': cid, 'assignment': child['assignment'],
                'inquiry_id': None, 'operator_route': child['operator_route']}, group_id + ':created:' + child['key'])
            return {'respondent_conversation_id': cid}
        if action.operation.startswith('member_') and member is None:
            raise LatticeConflict('target is not in the approved participant roster')
        if action.operation == 'member_delegate':
            if member['inquiry_id']:
                return {'inquiry_id': member['inquiry_id'], 'already_assigned': True}
            request = group['request']
            inquiry = self.inquiries.create(InquiryCreate(project_id=request['project_id'],
                owning_task_ref=request['owning_task_ref'], authorization=request['authorization'],
                assignment=member['assignment'] + ('\n\nLieutenant direction:\n' + action.content if action.content else ''),
                respondent_conversation_id=member['respondent_conversation_id'],
                operator_route=member['operator_route'], idempotency_key=group_id + ':member:' + member['key']),
                supervising_group_id=group_id)
            self.groups.append(group_id, 'member-linked', {'member': member['key'], 'inquiry_id': inquiry['inquiry_id']},
                group_id + ':link:' + member['key'])
            self.supervisor.inquiries.kick()
            return {'inquiry_id': inquiry['inquiry_id']}
        if action.operation.startswith('member_'):
            if action.operation == 'member_read':
                return {'inquiry': self.groups.member_view(member, offset=action.offset, characters=action.characters),
                    'respondent': self.inquiries._conversation_view(member['respondent_conversation_id'],
                    after=action.after, limit=action.limit, offset=action.offset, characters=action.characters)}
            if not member['inquiry_id']:
                raise LatticeConflict('delegate the participant before controlling its asker')
            iid = member['inquiry_id']
            if action.operation == 'member_asker':
                return {'inquiry': self.groups.member_view(member, offset=action.offset, characters=action.characters),
                    'asker': self.inquiries.asker_view(iid,
                    after=action.after, limit=action.limit, offset=action.offset, characters=action.characters)}
            if action.expected_member_cursor is None:
                raise LatticeConflict('participant control requires its observed event cursor')
            if action.operation == 'member_direct':
                return self.inquiries.direct(iid, content=action.content,
                    expected_event_cursor=action.expected_member_cursor, key=key)
            control = action.operation.removeprefix('member_')
            result = self.inquiries.control(iid, InquiryControl(action=control, idempotency_key=key,
                expected_event_cursor=action.expected_member_cursor))
            if control == 'stop':
                await self._interrupt(result, key)
            return {'inquiry_id': iid, 'state': result['state'], 'event_cursor': result['event_cursor']}
        if action.operation == 'group_checkpoint':
            return self.groups.append(group_id, 'checkpoint', {'content': action.content,
                'rationale': action.rationale}, key)
        if action.operation == 'group_configure':
            settings = InquiryScheduling.model_validate_json(action.content)
            result = self.groups.append(group_id, 'scheduling', settings.model_dump(), key,
                expected_revision=group['revision'])
            self.supervisor.kick_conversations()
            return result
        if action.operation in ('group_finish', 'group_escalate'):
            if not action.content:
                raise LatticeConflict('a substantive report or precise blocker is required')
            if action.operation == 'group_finish' and (group['available_children'] or
                    any(m['state'] != 'completed' for m in group['members'])):
                raise LatticeConflict('approved participant assignments are not all completed')
            return self.groups.append(group_id, 'settled', {'state': 'completed' if action.operation == 'group_finish'
                else 'needs_attention', 'content': action.content}, key)
        return {'waiting': True, 'delivery_cursor': group['delivery_cursor']}

    async def _interrupt(self, inquiry, key):
        for cid in dict.fromkeys((inquiry['operator_conversation_id'], inquiry['respondent_conversation_id'])):
            current = self.conversations.get(cid, limit=1)
            if current['pending'] and current['pending']['state'] in ('queued', 'active'):
                result = self.conversations.interrupt(cid, ConversationMutation(
                    expected_revision=current['revision'], idempotency_key=key + ':' + cid))
                if result.get('attempt_id'):
                    await self.supervisor.cancel(result['attempt_id'])
            elif current['pending']:
                # Interrupt admission can survive a lost cancel acknowledgment.
                for attempt_id in current['pending']['attempt_ids']:
                    if self.store.get_attempt(attempt_id)['state'] in ('leased', 'running'):
                        await self.supervisor.cancel(attempt_id)

    async def step(self, group_id):
        group = self.groups.get(group_id)
        if group['state'] == 'provisioning':
            self.groups.create(InquiryGroupCreate.model_validate(group['request']))
            return True
        if group['state'] == 'stopped' and not group['stop_acknowledged']:
            if len(group['stop_failures']) >= 3:
                return False
            try:
                return await self._stop(group)
            except Exception as error:
                # Stop intent remains authoritative even when cancellation fails.
                # A fresh explicit stop control permits another bounded recovery.
                self.groups.append(group_id, 'stop-error', {'error': type(error).__name__ + ': ' + str(error)},
                    group_id + ':stop-error:' + str(group['revision']) + ':' + str(len(group['stop_failures'])))
                return True
        if group['state'] != 'active':
            return False
        events = self.groups.events(group_id)
        requests = [e for e in events if e['event_type'] == 'inquiry-group.operator-request']
        latest = requests[-1] if requests else None
        continue_work = False
        empty_reply = False
        if latest:
            payload = latest['payload']
            admitted = self.conversations.send(group['operator_conversation_id'], ConversationSend(**payload['request']))
            self.supervisor.kick_conversations()
            row, state = InquiryOperator(self.store, self.supervisor)._find(group['operator_conversation_id'], admitted['round_id'])
            if state['pending'] and state['pending']['round_id'] != row['round_id']:
                raise LatticeConflict('external lieutenant request requires explicit handover')
            # Reconcile every admitted control before acknowledging this delivery.
            intents = [e['payload'] for e in events if e['event_type'] == 'inquiry-group.gateway-intent'
                and e['payload']['actor']['round_id'] == row['round_id']]
            results = {e['payload']['key']: e['payload']['result'] for e in events
                if e['event_type'] == 'inquiry-group.action-result'}
            if row['state'] == 'completed' or row['state'] == 'needs_attention':
                for intent in intents:
                    if intent['key'] not in results and intent['request']['action'] is not None:
                        await self.apply_intent(group_id, intent)
                        return True
            if row['state'] == 'needs_attention':
                attempts = [a for x in row['executions'] for a in x['attempts']]
                if len(attempts) >= 3 or (attempts and attempts[-1]['failure_kind'] in
                        ('authentication', 'subscription_exhausted', 'policy_refusal', 'harness_failure')):
                    self.groups.append(group_id, 'settled', {'state': 'needs_attention',
                        'content': 'Lieutenant execution requires owner assistance.', 'attempts': attempts},
                        payload['key'] + ':failed')
                    return True
                result = await self._continue(group_id, group['operator_conversation_id'],
                    payload['key'] + ':recover:' + str(len(row['executions'])))
                if result.get('ok') is False:
                    self.groups.append(group_id, 'settled', {'state': 'needs_attention',
                        'content': 'Lieutenant recovery has unresolved effects.', 'recovery': result},
                        payload['key'] + ':blocked')
                return True
            if row['state'] != 'completed':
                return False
            if not any(e['event_type'] == 'inquiry-group.delivery-ack' and e['payload']['key'] == payload['key'] for e in events):
                self.groups.append(group_id, 'delivery-ack', {'key': payload['key'],
                    'cursor': payload['delivery']['cursor'], 'operator_round_id': row['round_id']}, payload['key'] + ':ack')
                return True
            actions = [p for p in intents if p['request']['action'] is not None]
            if not actions:
                empty = [e for e in events if e['event_type'] == 'inquiry-group.operator-empty']
                if not any(e['payload']['round_id'] == row['round_id'] for e in empty):
                    self.groups.append(group_id, 'operator-empty', {'round_id': row['round_id'],
                        'retained_reply': row.get('response', '')[:2000]}, payload['key'] + ':empty')
                    return True
                last_action = max((e['seq'] for e in events if e['event_type'] == 'inquiry-group.gateway-intent'
                    and e['payload']['request']['action'] is not None), default=0)
                if sum(e['seq'] > last_action for e in empty) >= 3:
                    self.groups.append(group_id, 'settled', {'state': 'needs_attention',
                        'content': 'Lieutenant returned three times without a coordinating action; replies are retained.'},
                        payload['key'] + ':empty-ceiling')
                    return True
                continue_work, empty_reply = True, True
            else:
                continue_work = all(p['request']['action']['operation'] in ('member_read', 'member_asker', 'group_checkpoint') for p in actions)
        delivery = self.groups.mailbox(group_id)
        if not delivery['items'] and not continue_work:
            return False
        operator = self.conversations.get(group['operator_conversation_id'], limit=1)
        if operator['pending']:
            raise LatticeConflict('external lieutenant request requires explicit handover')
        key = group_id + ':operator:' + str(len(requests))
        request = ConversationSend(expected_revision=operator['revision'], idempotency_key=key,
            prompt='Continue the inquiry through your assigned lieutenant role and native tools.\n\n' +
                canonical_bytes({'assignment': self.groups.view(group_id), 'delivery': delivery,
                    'previous_reply_had_no_action': empty_reply}).decode(),
            output_contract=OutputContractV2(mode='markdown')).model_dump(mode='json')
        self.groups.append(group_id, 'operator-request', {'key': key, 'request': request, 'delivery': delivery}, key + ':request')
        return True

    async def _stop(self, group):
        group_id = group['group_id']
        for member in group['members']:
            if member['inquiry_id']:
                child = self.inquiries.get(member['inquiry_id'])
                if child['state'] not in ('completed', 'stopped'):
                    child = self.inquiries.control(member['inquiry_id'], InquiryControl(action='stop',
                        idempotency_key=group_id + ':stop:' + member['key']))
                await self._interrupt(child, group_id + ':stop:' + member['key'])
            else:
                await self._interrupt({'operator_conversation_id': member['respondent_conversation_id'],
                    'respondent_conversation_id': member['respondent_conversation_id']}, group_id + ':stop:' + member['key'])
        await self._interrupt({'operator_conversation_id': group['operator_conversation_id'],
            'respondent_conversation_id': group['operator_conversation_id']}, group_id + ':stop:lieutenant')
        cids = {group['operator_conversation_id'], *(m['respondent_conversation_id'] for m in group['members']),
            *(m['operator_conversation_id'] for m in group['members'] if m['operator_conversation_id'])}
        with self.store._connect() as conn:
            active = conn.execute('''SELECT 1 FROM attempts a JOIN conversation_executions x USING(invocation_id)
                JOIN conversation_rounds r USING(round_id) WHERE a.state IN ('leased','running')
                AND r.conversation_id IN (''' + ','.join('?' for _ in cids) + ') LIMIT 1', tuple(cids)).fetchone()
        if active is not None:
            return False
        self.groups.append(group_id, 'stop-ack', {}, group_id + ':stop-ack')
        return True

    async def _continue(self, group_id, conversation_id, key):
        previous = next((e['payload']['request'] for e in self.groups.events(group_id)
            if e['event_type'] == 'inquiry-group.continue-intent' and e['payload']['key'] == key), None)
        service = ConversationService(self.store, self.supervisor)
        if previous is None:
            preview = await service.preview_async(conversation_id, policy='portable')
            if preview['blockers']:
                return {'ok': False, 'blockers': preview['blockers']}
            previous = ConversationContinue(expected_revision=preview['revision'],
                expected_preview_sha256=preview['preview_sha256'], idempotency_key=key, policy='portable',
                confirmed_reason_sha256s=[r['reason_sha256'] for r in preview.get('required_confirmations', [])]
                ).model_dump(mode='json')
            self.groups.append(group_id, 'continue-intent', {'key': key, 'request': previous}, key + ':intent')
        if self.groups.get(group_id)['state'] != 'active':
            return {'ok': False, 'error': 'Inquiry group control changed before continuation'}
        return await service.dispatch(conversation_id, continuation=ConversationContinue(**previous))

    async def apply_intent(self, group_id, intent):
        from .inquiry_group_contracts import InquiryGroupAction
        try:
            action = InquiryGroupAction.model_validate(intent['request']['action'])
            result = await self.act(group_id, action, key=intent['key'] + ':action')
            result = {**result, 'group_revision': self.groups.get(group_id)['revision']}
        except (LatticeConflict, ValueError, OSError) as error:
            result = {'ok': False, 'error': type(error).__name__ + ': ' + str(error)}
        self.groups.append(group_id, 'action-result', {'key': intent['key'], 'result': result}, intent['key'] + ':result')
        return result


def group_for_inquiry(store, inquiry_id):
    inquiry = InquiryStore(store).get(inquiry_id)
    if inquiry.get('supervising_group_id'):
        return InquiryGroupStore(store).get(inquiry['supervising_group_id'])
    for group in InquiryGroupStore(store).list():
        if any(m['inquiry_id'] == inquiry_id for m in group['members']):
            return group
    return None
