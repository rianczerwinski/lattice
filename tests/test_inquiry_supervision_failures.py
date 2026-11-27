"""A failed asker reaches its lieutenant before its inquiry is exhausted."""
import asyncio
import hashlib
from contextlib import contextmanager
from types import SimpleNamespace

import pytest

from lattice.conversation_contracts import ConversationCreate, ConversationSend
from lattice.conversation_preparation import PreparationBusy
from lattice.conversation_service import ConversationService
from lattice.conversations import ConversationStore
from lattice.inquiries import InquiryOperator, InquiryStore
from lattice.inquiry_contracts import InquiryControl
from lattice.inquiry_gateway import InquiryGatewayRequest
from lattice.inquiry_group_contracts import InquiryGroupAction
from lattice.inquiry_groups import InquiryGroupOperator
from lattice.inquiry_supervisor import InquirySupervisor
from lattice.maintenance import MaintenanceDeferred
from lattice.store import LatticeConflict
from test_inquiries import provider, setup_inquiry
from test_inquiry_groups import setup, Supervisor, actor, complete, delegate


@pytest.mark.regression
@pytest.mark.asyncio
async def test_provider_authentication_handoff_is_linked_and_clears_after_resume(lattice_env):
    env = lattice_env
    group, _ = setup(env, count=1)
    operator = InquiryGroupOperator(env['store'], Supervisor())
    iid = (await delegate(operator, group))['inquiry_id']
    asker = InquiryOperator(env['store'], Supervisor())
    assert await asker.step(iid)
    assert not await asker.step(iid)
    cid = operator.inquiries.get(iid)['operator_conversation_id']
    provider(env, cid, '', [], failure='authentication')
    assert await asker.step(iid)
    inquiry = operator.inquiries.get(iid)
    assert inquiry['state'] == 'needs_attention'
    attention = inquiry['attention']
    assert attention['responsible_operator'] == 'lieutenant'
    assert attention['responsible_group_id'] == group['group_id']
    assert attention['failure_kind'] == 'authentication' and 'sign-in' in attention['next_action']
    delivery = operator.groups.mailbox(group['group_id'])['items']
    settlement = next(e for e in delivery if e['subject_id'] == iid and e['event_type'] == 'inquiry.settled')
    assert attention['source_event_cursor'] == settlement['seq']
    original = ConversationStore(env['store']).get(cid)['pending']
    assert attention['attempt_id'] in original['attempt_ids']
    assert operator.groups.view(group['group_id'])['members'][0]['attention'] == attention
    operator.inquiries.control(iid, InquiryControl(action='resume', idempotency_key='owner-reconnected-subscription'))
    assert operator.groups.get(group['group_id'])['members'][0]['attention'] is None
    assert ConversationStore(env['store']).get(cid)['pending'] == original


@pytest.mark.regression
@pytest.mark.asyncio
async def test_slow_asker_recovery_leaves_sibling_and_lieutenant_runnable(lattice_env, monkeypatch):
    env = lattice_env
    store = env['store']
    group, _ = setup(env)
    execution = Supervisor()
    execution.boot_id = 'parallel-inquiry-oracle'
    operator = InquiryGroupOperator(store, execution)
    slow = operator.inquiries.get((await delegate(operator, group, 'm0'))['inquiry_id'])
    sibling = operator.inquiries.get((await delegate(operator, group, 'm1'))['inquiry_id'])
    slow_id = slow['operator_conversation_id']
    asker = InquiryOperator(store, execution)
    assert await asker.step(slow['inquiry_id'])
    assert not await asker.step(slow['inquiry_id'])
    original_attempts = []
    provider(env, slow_id, '', original_attempts, failure='timeout')
    service = InquirySupervisor(store, execution)
    entered, release = asyncio.Event(), asyncio.Event()
    sibling_sent, lieutenant_sent = asyncio.Event(), asyncio.Event()
    preview = ConversationService.preview_async
    send = ConversationStore.send
    previews = []

    async def hold_preview(self, cid, **options):
        if cid != slow_id:
            return await preview(self, cid, **options)
        previews.append(cid)
        entered.set()
        await release.wait()
        raise PreparationBusy()

    def observe_admission(self, cid, request):
        result = send(self, cid, request)
        if cid == sibling['operator_conversation_id']:
            sibling_sent.set()
        elif cid == group['operator_conversation_id']:
            lieutenant_sent.set()
        return result

    monkeypatch.setattr(ConversationService, 'preview_async', hold_preview)
    monkeypatch.setattr(ConversationStore, 'send', observe_admission)
    service.start()
    shutdown = None
    try:
        await asyncio.wait_for(entered.wait(), timeout=5)
        await asyncio.wait_for(sibling_sent.wait(), timeout=5)
        await asyncio.wait_for(lieutenant_sent.wait(), timeout=5)
        assert previews == [slow_id]
        conversations = ConversationStore(store)
        for cid in (sibling['operator_conversation_id'], group['operator_conversation_id']):
            assert len(conversations.get(cid)['rounds']) == 1
        delivery = operator.groups.events(group['group_id'])
        last_request = next(e for e in reversed(delivery) if e['event_type'] == 'inquiry-group.operator-request')
        assert any(e['subject_id'] == slow_id and e['event_type'] == 'conversation.needs-attention'
                   for e in last_request['payload']['delivery']['items'])
        assert f"inquiry.operator:{slow['inquiry_id']}" in store.publication_owners.snapshot()
        shutdown = asyncio.create_task(service.stop())
        await asyncio.sleep(0)
        assert not shutdown.done()
    finally:
        release.set()
        await asyncio.wait_for(shutdown or service.stop(), timeout=5)
    assert not store.publication_owners.snapshot()
    assert operator.inquiries.get(slow['inquiry_id'])['phase'] == 'recovering_asker'
    retained = ConversationStore(store).get(slow_id)['pending']
    assert retained['round_id'] == original_attempts[0][1]
    assert not any(e['event_type'] == 'inquiry.settled' for e in operator.inquiries.events(slow['inquiry_id']))


@pytest.mark.asyncio
@pytest.mark.parametrize('boundary', ['asker-pause', 'asker-direction', 'group-stop', 'parent-stop',
                                     'current-asker', 'already-stopped', 'maintenance'])
async def test_late_controller_error_retains_newer_authority(lattice_env, monkeypatch, boundary):
    env = lattice_env
    group, _ = setup(env, count=1)
    operator = InquiryGroupOperator(env['store'], Supervisor())
    child = None if boundary in {'group-stop', 'already-stopped'} else await delegate(operator, group)
    service = InquirySupervisor(env['store'], SimpleNamespace(boot_id='controller-failure-oracle'))
    if boundary == 'already-stopped':
        operator.groups.control(group['group_id'], InquiryControl(action='stop', idempotency_key='existing-stop'))

    async def fail(_controller, identity):
        if boundary == 'asker-pause':
            operator.inquiries.control(identity, InquiryControl(action='pause', idempotency_key='new-owner-pause'))
        elif boundary == 'asker-direction':
            child_state = operator.inquiries.get(identity)
            operator.inquiries.direct(identity, content='Read the retained contradiction first.',
                expected_event_cursor=child_state['event_cursor'], key='new-owner-direction', origin='operator-api')
        elif boundary in {'parent-stop', 'group-stop'}:
            operator.groups.control(group['group_id'], InquiryControl(action='stop', idempotency_key='new-owner-stop'))
        service._stopping = True
        if boundary == 'maintenance':
            raise MaintenanceDeferred({'phase': 'draining'}, 'operator mutation')
        raise LatticeConflict('planted late controller failure')

    monkeypatch.setattr(InquiryGroupOperator if child is None else InquiryOperator, 'step', fail)
    await service._run()
    records = operator.inquiries if child else operator.groups
    identity = child['inquiry_id'] if child else group['group_id']
    expected = {'asker-pause': 'paused', 'asker-direction': 'active', 'group-stop': 'stopped',
                'parent-stop': 'active', 'current-asker': 'needs_attention',
                'already-stopped': 'stopped', 'maintenance': 'active'}
    assert records.get(identity)['state'] == expected[boundary]
    failures = [e for e in records.events(identity) if e['event_type'].split('.')[-1] in {'controller-failure', 'settled'}]
    if boundary == 'maintenance':
        assert not failures
        return
    assert len(failures) == 1
    diagnostic = failures[0]['payload']
    assert 'planted late controller failure' in diagnostic['content']
    if boundary == 'current-asker':
        assert diagnostic['responsible_group_id'] == group['group_id']
        assert diagnostic['next_action']
        assert any(e['event_id'] for e in operator.groups.mailbox(group['group_id'])['items']
            if e['event_type'] == 'inquiry.settled' and e['subject_id'] == identity)
    elif boundary == 'already-stopped':
        assert diagnostic['preserved_stop'] is True
        assert records.get(identity)['stop_acknowledged'] is False
    else:
        authority = diagnostic['newer_authority']
        scope = group['group_id'] if boundary in {'parent-stop', 'group-stop'} else identity
        event_kind = 'direction' if boundary == 'asker-direction' else 'control'
        with env['store']._connect() as connection:
            saved = connection.execute('SELECT seq,event_type,subject_id FROM events WHERE event_id=?',
                                       (authority['event_id'],)).fetchone()
        assert saved is not None and tuple(saved) == (authority['seq'], authority['event_type'], scope)
        assert authority['event_type'].endswith('.' + event_kind)


@pytest.mark.asyncio
@pytest.mark.parametrize('role', ['asker', 'structured-asker', 'lieutenant'])
async def test_late_recovery_refusal_preserves_pause_and_retains_exact_failure(lattice_env, monkeypatch, role):
    env = lattice_env
    if role == 'structured-asker':
        member, _ = setup_inquiry(env)
        records = InquiryStore(env['store'])
        recovering = InquiryOperator(env['store'], Supervisor())
        iid = member['inquiry_id']
    else:
        group, _ = setup(env, count=1)
        roles = InquiryGroupOperator(env['store'], Supervisor())
        if role == 'asker':
            member = await delegate(roles, group)
            records = roles.inquiries
            iid = member['inquiry_id']
            recovering = InquiryOperator(env['store'], Supervisor())
        else:
            records = roles.groups
            iid = group['group_id']
            recovering = roles
    assert await recovering.step(iid)
    assert not await recovering.step(iid)
    calls = []
    provider(env, records.get(iid)['operator_conversation_id'], '', calls, failure='timeout')
    refusal = {'ok': False, 'error': 'planted portable continuation refusal'}

    async def late_refusal(*_args, **_kwargs):
        records.control(iid, InquiryControl(action='pause', idempotency_key='new-owner-pause'))
        return refusal

    monkeypatch.setattr(recovering, '_continue', late_refusal)
    assert await recovering.step(iid)
    assert records.get(iid)['state'] == 'paused'
    failures = [e for e in records.events(iid) if e['event_type'].endswith('.controller-failure')]
    assert len(failures) == 1
    assert failures[0]['payload']['recovery'] == refusal
    assert failures[0]['payload']['newer_authority']['event_type'].endswith('.control')
    assert len(calls) == 1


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
