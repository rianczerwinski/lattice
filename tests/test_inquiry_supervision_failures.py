"""A failed asker reaches its lieutenant before its inquiry is exhausted."""
import hashlib
from contextlib import contextmanager

import pytest

from lattice.conversation_contracts import ConversationCreate, ConversationSend
from lattice.conversations import ConversationStore
from lattice.inquiries import InquiryOperator
from lattice.inquiry_gateway import InquiryGatewayRequest
from lattice.inquiry_group_contracts import InquiryGroupAction
from lattice.inquiry_groups import InquiryGroupStore, InquiryGroupOperator
from test_inquiries import provider
from test_inquiry_groups import setup, Supervisor, actor, complete, delegate


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_first_asker_failure_wakes_only_its_lieutenant_and_survives_replacement(lattice_env):
    env = lattice_env
    group, _ = setup(env, count=1)
    op = InquiryGroupOperator(env['store'], Supervisor())
    child = await delegate(op, group)
    gateway, scope = await actor(env, group, op)
    await gateway.invoke(scope, InquiryGatewayRequest(request_id='initial-wait',
        action=InquiryGroupAction(operation='group_wait', rationale='Wait for the assigned asker.')))
    complete(env, scope)
    assert await op.step(group['group_id'])
    assert not await op.step(group['group_id'])

    cs = ConversationStore(env['store'])
    foreign = cs.create(ConversationCreate(project_id=env['project']['project_id'],
        owning_task_ref='task:group', title='Same project, outside this roster',
        route=env['route'], idempotency_key='unrelated-failed-conversation'))['conversation_id']
    cs.send(foreign, ConversationSend(expected_revision=cs.get(foreign)['revision'],
        prompt='An unrelated request.', idempotency_key='unrelated-failed-request'))
    provider(env, foreign, '', [], failure='timeout')
    assert not await op.step(group['group_id'])

    asker = InquiryOperator(env['store'], Supervisor())
    assert await asker.step(child['inquiry_id'])
    await asker.step(child['inquiry_id'])
    iid = op.inquiries.get(child['inquiry_id'])
    cid = iid['operator_conversation_id']
    provider(env, cid, '', [], failure='timeout')
    # The inquiry has not settled or exhausted its three-attempt recovery.
    assert op.inquiries.get(child['inquiry_id'])['state'] == 'active'
    assert not any(e['event_type'] == 'inquiry.settled' for e in op.inquiries.events(child['inquiry_id']))
    delivery = op.groups.mailbox(group['group_id'])
    failed = [e for e in delivery['items'] if e['event_type'] == 'conversation.needs-attention']
    assert len(failed) == 1 and failed[0]['subject_id'] == cid
    assert not any(e['subject_id'] == foreign for e in delivery['items'])
    inspected = await op.act(group['group_id'], InquiryGroupAction(operation='member_asker',
        member='m0', rationale='Diagnose the failed asker.'), key='failed-asker-inspection')
    attempt = inspected['asker']['rounds'][-1]['attempts'][-1]
    assert attempt['failure_kind'] == 'timeout' and attempt['error_text'] == 'planted provider failure'
    assert await op.step(group['group_id'])
    requests = [e for e in op.groups.events(group['group_id']) if e['event_type'] == 'inquiry-group.operator-request']
    assert failed[0]['event_id'] in {e['event_id'] for e in requests[-1]['payload']['delivery']['items']}
    replacement = InquiryGroupOperator(env['store'], Supervisor())
    assert replacement.groups.mailbox(group['group_id']) == delivery
    await replacement.step(group['group_id'])
    await replacement.step(group['group_id'])
    assert len(cs.get(group['operator_conversation_id'])['rounds']) == 2


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_lieutenant_reads_asker_pages_without_mutation_or_foreign_access(lattice_env):
    env = lattice_env
    group, _ = setup(env, count=1)
    op = InquiryGroupOperator(env['store'], Supervisor())
    cs = ConversationStore(env['store'])
    respondent = group['members'][0]['respondent_conversation_id']
    cs.send(respondent, ConversationSend(expected_revision=cs.get(respondent)['revision'],
        prompt='The original unprimed opening.', idempotency_key='existing-opening'))
    provider(env, respondent, 'The retained initial conception.', [])
    gateway, scope = await actor(env, group, op)
    before = op.groups.get(group['group_id'])['revision']
    opening = await gateway.invoke(scope, InquiryGatewayRequest(request_id='inspect-before-delegation',
        action=InquiryGroupAction(operation='member_read', member='m0',
            rationale='Inspect the retained opening before assigning an asker.')))
    assert opening.get('ok', True), opening
    assert opening['respondent']['conversation_id'] == respondent
    assert opening['respondent']['rounds'][0]['question'] == 'The original unprimed opening.'
    assert opening['respondent']['rounds'][0]['response'] == 'The retained initial conception.'
    assert not op.inquiries.list() and op.groups.get(group['group_id'])['revision'] == before
    child = await delegate(op, group)
    inquiry = op.inquiries.get(child['inquiry_id'])
    cid = inquiry['operator_conversation_id']
    text = 'An attributed asker finding. ' * 400
    for n in (1, 2):
        cs.send(cid, ConversationSend(expected_revision=cs.get(cid)['revision'],
            prompt=f'Asker working round {n}.', idempotency_key=f'asker-inspection-{n}'))
        provider(env, cid, text, [])
    before = op.groups.get(group['group_id'])['revision']
    request = InquiryGatewayRequest(request_id='inspect-asker-page', action=InquiryGroupAction(
        operation='member_asker', member='m0', after=1, limit=1, offset=100, characters=500,
        rationale='Inspect the retained asker contribution.'))
    result = await gateway.invoke(scope, request)
    assert result['asker']['conversation_id'] == cid
    row = result['asker']['rounds'][0]
    assert row['ordinal'] == 2 and row['response'] == text[100:600]
    assert row['response_truncated'] and row['response_characters'] == len(text)
    assert row['response_sha256'] == hashlib.sha256(text.encode()).hexdigest()
    assert row['attempts'][0]['state'] == 'succeeded'
    assert op.groups.get(group['group_id'])['revision'] == before
    assert await gateway.invoke(scope, request) == result
    refused = await gateway.invoke(scope, InquiryGatewayRequest(request_id='inspect-foreign-asker',
        action=InquiryGroupAction(operation='member_asker', member='foreign',
            rationale='Planted unapproved roster key.')))
    assert refused['ok'] is False and 'approved participant roster' in refused['error']
    complete(env, scope)
    assert await op.step(group['group_id'])
    # Inspection alone must let the lieutenant take a subsequent useful action.
    assert await op.step(group['group_id'])
    requests = [e for e in op.groups.events(group['group_id']) if e['event_type'] == 'inquiry-group.operator-request']
    assert len(requests) == 2


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_mailbox_cursor_does_not_skip_a_finding_committed_between_source_reads(lattice_env, monkeypatch):
    env = lattice_env
    group, _ = setup(env, count=1)
    op = InquiryGroupOperator(env['store'], Supervisor())
    child = await delegate(op, group)
    initial = op.groups.mailbox(group['group_id'])
    op.groups.append(group['group_id'], 'delivery-ack',
        {'cursor': initial['cursor'], 'key': 'initial'}, 'race-initial-ack')
    connect = env['store']._connect
    inserted = []

    class AfterRead:
        def __init__(self, cursor):
            self.cursor = cursor

        def __iter__(self):
            return iter(self.fetchall())

        def fetchall(self):
            rows = self.cursor.fetchall()
            if not inserted:
                inserted.append(op.inquiries.append(child['inquiry_id'], 'checkpoint',
                    {'content': 'Finding committed after its source read.'}, 'interleaved-finding')['event_id'])
                inserted.append(op.inquiries.append(child['inquiry_id'], 'settled',
                    {'state': 'needs_attention', 'content': 'Later source advances the cursor.'},
                    'interleaved-later-source')['event_id'])
            return rows

    class Connection:
        def __init__(self, connection):
            self.connection = connection

        def execute(self, sql, parameters=()):
            cursor = self.connection.execute(sql, parameters)
            if ('AND event_type=? AND seq>?' in sql
                    and tuple(parameters[:3]) == ('inquiry', child['inquiry_id'], 'inquiry.checkpoint')):
                return AfterRead(cursor)
            return cursor

        def __getattr__(self, name):
            return getattr(self.connection, name)

    @contextmanager
    def interleaved(*args, **kwargs):
        with connect(*args, **kwargs) as connection:
            yield Connection(connection)

    monkeypatch.setattr(env['store'], '_connect', interleaved)
    first = op.groups.mailbox(group['group_id'])
    assert len(inserted) == 2
    op.groups.append(group['group_id'], 'delivery-ack',
        {'cursor': first['cursor'], 'key': 'first'}, 'race-first-ack')
    remaining = op.groups.mailbox(group['group_id'])
    delivered = {event['event_id'] for page in (first, remaining) for event in page['items']}
    assert set(inserted) <= delivered
