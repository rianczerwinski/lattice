"""Lieutenant ownership, source delivery and recovery over native persistence.

The provider helper supplies planted replies independently of operator claims;
no model/network execution is required to exercise the actual ledger controls.
"""
import json
from contextlib import contextmanager
from types import SimpleNamespace

import pytest

from lattice.contracts import AttemptState
from lattice.conversation_contracts import ConversationCreate, ConversationSend
from lattice.conversation_service import ConversationService
from lattice.conversations import ConversationStore
from lattice.inquiries import InquiryOperator, InquiryStore
from lattice.inquiry_contracts import InquiryAction, InquiryControl, InquiryCreate
from lattice.inquiry_group_contracts import InquiryGroupCreate, InquiryGroupAction, InquiryMember
from lattice.inquiry_groups import InquiryGroupStore, InquiryGroupOperator, LIEUTENANT_METHOD
from lattice.inquiry_gateway import InquiryGateway, InquiryGatewayRequest
from lattice.store import LatticeConflict
from test_inquiries import NoProviderSupervisor, provider


class Supervisor(NoProviderSupervisor):
    def __init__(self):
        self.inquiries = SimpleNamespace(kick=lambda: None)
        self.cancelled = []

    async def cancel(self, attempt_id):
        self.cancelled.append(attempt_id)


def setup(env, *, count=2):
    cs = ConversationStore(env['store'])
    members = []
    for n in range(count):
        cid = cs.create(ConversationCreate(project_id=env['project']['project_id'],
            title=f'Independent participant {n}', owning_task_ref='task:group', route=env['route'],
            idempotency_key=f'group-respondent-{n}'))['conversation_id']
        members.append(InquiryMember(key=f'm{n}', respondent_conversation_id=cid,
            assignment=f'Investigate participant {n} without peer answers.'))
    request = InquiryGroupCreate(project_id=env['project']['project_id'], owning_task_ref='task:group',
        assignment='Develop independent proposals, critique and synthesize.',
        authorization='Scoped synthetic model consultation. No unrelated work or external actions.',
        operator_route=InquiryCreate.model_fields['operator_route'].default_factory(), members=members,
        idempotency_key='test-inquiry-group')
    return InquiryGroupStore(env['store']).create(request), request


@pytest.mark.oracle
def test_group_admission_seeks_owned_namespaces_through_unrelated_history(lattice_env, monkeypatch):
    store = lattice_env['store']
    project = lattice_env['project']['project_id']
    with store.transaction() as conn:
        for i in range(12000):
            store._event(conn, project_id=project, event_type='diagnostic.noise',
                subject_type='diagnostic', subject_id=f'unrelated-{i}', payload={})
    original = store._connect

    @contextmanager
    def bounded_connection():
        with original() as conn:
            callbacks = 0

            def progress():
                nonlocal callbacks
                callbacks += 1
                return int(callbacks > 300)

            conn.set_progress_handler(progress, 100)
            yield conn

    monkeypatch.setattr(store, '_connect', bounded_connection)
    group, request = setup(lattice_env, count=1)
    records = InquiryGroupStore(store)
    assert group['state'] == 'active' and group['operator_conversation_id']
    assert group['members'][0]['key'] == 'm0'
    assert records.create(request) == group
    assert records.list(project) == [group]
    assert InquiryStore(store).list(project) == []


async def actor(env, group, op):
    assert await op.step(group['group_id'])  # persist the exact delivery request
    assert not await op.step(group['group_id'])  # admit it once
    sealed = ConversationService(env['store']).seal(group['operator_conversation_id'])
    attempt = env['store'].create_attempt(sealed['invocation_id'],
        'group-actor:' + sealed['invocation_id'], 'oracle', 2_000_000_000)
    env['store'].mark_attempt_running(attempt['attempt_id'])
    gateway = InquiryGateway(env['store'], Supervisor())
    return gateway, gateway.scope_for_attempt(attempt['attempt_id'])


def complete(env, scope):
    env['store'].finish_successful_attempt(scope[2], response='Ordinary unrestricted prose.', artifacts=[],
        journal_path='oracle', runtime_receipt={'oracle': 'native actions recorded separately'})


async def delegate(op, group, key='m0'):
    return await op.act(group['group_id'], InquiryGroupAction(operation='member_delegate', member=key,
        rationale='Conduct the approved independent consultation.'), key=group['group_id'] + ':delegate:' + key)


@pytest.mark.oracle
def test_group_reserves_members_before_provisioning_and_resumes_same_role(lattice_env, monkeypatch):
    env = lattice_env
    # Capture the actual request before planting the failed provisioning boundary.
    group, request = setup(env)
    records = InquiryGroupStore(env['store'])
    other = request.model_copy(update={'idempotency_key': 'group-exclusive-owner'})
    with pytest.raises(LatticeConflict, match='already supervised'):
        records.create(other)
    # A separate participant set permits a second group, whose reservation survives death.
    cid = ConversationStore(env['store']).create(ConversationCreate(project_id=request.project_id,
        owning_task_ref=request.owning_task_ref, title='Replacement provisioning', route=env['route'],
        idempotency_key='other-group-participant'))['conversation_id']
    other = other.model_copy(update={'members': [InquiryMember(key='only', respondent_conversation_id=cid,
        assignment='Another scoped consultation.')]})
    original = records.inquiries._operator_role
    monkeypatch.setattr(records.inquiries, '_operator_role', lambda *a, **kw: (_ for _ in ()).throw(
        RuntimeError('operator disappeared after membership reservation')))
    with pytest.raises(RuntimeError, match='membership reservation'):
        records.create(other)
    retained = next(g for g in records.list() if g['request']['idempotency_key'] == other.idempotency_key)
    assert retained['state'] == 'provisioning' and retained['operator_conversation_id'] is None
    monkeypatch.setattr(records.inquiries, '_operator_role', original)
    recovered = records.create(other)
    assert recovered == records.create(other)
    assert recovered['group_id'] == retained['group_id'] and recovered['state'] == 'active'
    cs = ConversationStore(env['store'])
    assert cs.get(recovered['operator_conversation_id'])['role_session_id'] == recovered['role_session_id']
    role = env['store'].get_role(recovered['role_id'])
    contract = json.loads(env['store'].get_block(role['instructions_block_id'])['content'])
    assert contract['instructions'] == LIEUTENANT_METHOD
    assert contract['authority_limits'] == [request.authorization]
    assert group['operator_conversation_id'] != recovered['operator_conversation_id']


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_lieutenant_gateway_cannot_reach_foreign_roster_or_bypass_asker(lattice_env):
    env = lattice_env
    group, _ = setup(env)
    op = InquiryGroupOperator(env['store'], Supervisor())
    gateway, scope = await actor(env, group, op)
    assignment = await gateway.invoke(scope, InquiryGatewayRequest(request_id='read-assignment'))
    assert assignment['operator_kind'] == 'lieutenant'
    # Reading is observational: it must not stale the revision it returns.
    assert assignment['revision'] == op.groups.get(group['group_id'])['revision']
    result = await gateway.invoke(scope, InquiryGatewayRequest(request_id='foreign-member',
        expected_respondent_revision=assignment['revision'], action=InquiryGroupAction(
            operation='member_delegate', member='foreign', rationale='Planted foreign target.')))
    assert result['ok'] is False and 'approved participant roster' in result['error']
    with pytest.raises(LatticeConflict, match='coordinate approved askers'):
        await gateway.invoke(scope, InquiryGatewayRequest(request_id='bypass-asker',
            expected_respondent_revision=assignment['revision'],
            action=InquiryAction(operation='send', content='Bypass its asker.', rationale='Invalid authority.')))
    with pytest.raises(LatticeConflict, match='active asker attempt'):
        gateway.validate_actor((scope[0], 'foreign-round', scope[2]))
    assert not InquiryStore(env['store']).list()


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_delegate_lost_link_ack_reuses_one_child_and_gateway_receipt(lattice_env, monkeypatch):
    env = lattice_env
    group, _ = setup(env)
    op = InquiryGroupOperator(env['store'], Supervisor())
    gateway, scope = await actor(env, group, op)
    request = InquiryGatewayRequest(request_id='delegate-once', expected_respondent_revision=group['revision'],
        action=InquiryGroupAction(operation='member_delegate', member='m0', rationale='One approved child.'))
    original = gateway.group_operator.groups.append

    def die(gid, kind, payload, key, **kwargs):
        if kind == 'member-linked':
            raise RuntimeError('died after child admission before link acknowledgement')
        return original(gid, kind, payload, key, **kwargs)

    monkeypatch.setattr(gateway.group_operator.groups, 'append', die)
    with pytest.raises(RuntimeError, match='after child admission'):
        await gateway.invoke(scope, request)
    assert len(InquiryStore(env['store']).list()) == 1
    replacement = InquiryGateway(env['store'], Supervisor())
    result = await replacement.invoke(scope, request)
    assert await replacement.invoke(scope, request) == result
    members = op.groups.get(group['group_id'])['members']
    assert members[0]['inquiry_id'] == result['inquiry_id'] and members[1]['inquiry_id'] is None
    assert len(InquiryStore(env['store']).list()) == 1


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_delivery_ack_waits_for_terminal_turn_and_preserves_new_source_events(lattice_env):
    env = lattice_env
    group, _ = setup(env)
    op = InquiryGroupOperator(env['store'], Supervisor())
    child = await delegate(op, group)
    gateway, scope = await actor(env, op.groups.get(group['group_id']), op)
    delivery = next(e['payload']['delivery'] for e in op.groups.events(group['group_id'])
        if e['event_type'] == 'inquiry-group.operator-request')
    await gateway.invoke(scope, InquiryGatewayRequest(request_id='yield',
        action=InquiryGroupAction(operation='group_wait', rationale='Wait for the independent asker.')))
    assert not await op.step(group['group_id'])
    assert op.groups.get(group['group_id'])['delivery_cursor'] < delivery['cursor']
    InquiryStore(env['store']).append(child['inquiry_id'], 'checkpoint',
        {'content': 'A new acoustic finding.', 'rationale': 'Evidence received while lieutenant runs.'}, 'late-finding')
    complete(env, scope)
    replacement = InquiryGroupOperator(env['store'], Supervisor())
    assert await replacement.step(group['group_id'])
    assert replacement.groups.get(group['group_id'])['delivery_cursor'] == delivery['cursor']
    pending = replacement.groups.mailbox(group['group_id'])
    assert len(pending['items']) == 1 and 'new acoustic finding' in pending['items'][0]['payload']['content']
    assert await replacement.step(group['group_id'])
    # Exactly one new retained operator request, not a repeated completed turn.
    requests = [e for e in replacement.groups.events(group['group_id'])
        if e['event_type'] == 'inquiry-group.operator-request']
    assert len(requests) == 2
    assert requests[1]['payload']['delivery']['cursor'] == pending['cursor']


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_wait_without_new_evidence_does_not_purchase_polling_turns(lattice_env):
    env = lattice_env
    group, _ = setup(env)
    op = InquiryGroupOperator(env['store'], Supervisor())
    gateway, scope = await actor(env, group, op)
    await gateway.invoke(scope, InquiryGatewayRequest(request_id='yield',
        action=InquiryGroupAction(operation='group_wait', rationale='No useful work until a source event.')))
    complete(env, scope)
    assert await op.step(group['group_id'])
    for _ in range(3):
        assert not await op.step(group['group_id'])
    assert len(ConversationStore(env['store']).get(group['operator_conversation_id'])['rounds']) == 1


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_group_pause_blocks_child_gateway_and_resume_delivers_direction(lattice_env, monkeypatch):
    import httpx
    from lattice.security import ensure_cli_token
    from lattice.server import create_app

    env = lattice_env
    group, _ = setup(env)
    op = InquiryGroupOperator(env['store'], Supervisor())
    child = await delegate(op, group)
    inquiry = op.inquiries.get(child['inquiry_id'])
    asker = InquiryOperator(env['store'], Supervisor())
    # Same actual native gateway boundary as the lieutenant, now bound to its asker.
    await asker.step(inquiry['inquiry_id'])
    await asker.step(inquiry['inquiry_id'])
    sealed = ConversationService(env['store']).seal(inquiry['operator_conversation_id'])
    attempt = env['store'].create_attempt(sealed['invocation_id'], 'paused-child-attempt', 'oracle', 2_000_000_000)
    env['store'].mark_attempt_running(attempt['attempt_id'])
    gateway = InquiryGateway(env['store'], Supervisor())
    scope = gateway.scope_for_attempt(attempt['attempt_id'])
    with pytest.raises(LatticeConflict, match='lieutenant authority'):
        await gateway.invoke(scope, InquiryGatewayRequest(request_id='child-coordination', action=InquiryGroupAction(
            operation='member_stop', member='m1', rationale='Planted privilege escalation.')))
    op.groups.control(group['group_id'], InquiryControl(action='pause', idempotency_key='pause-whole-group'))
    with pytest.raises(LatticeConflict, match='group is not active'):
        await gateway.invoke(scope, InquiryGatewayRequest(request_id='paused-send', expected_respondent_revision=1,
            action=InquiryAction(operation='send', content='Old plan.', rationale='Must be blocked.')))
    assert not await asker.step(inquiry['inquiry_id'])
    current = op.inquiries.get(inquiry['inquiry_id'])
    command = {'content': 'Examine the timing assumption before proceeding.',
        'expected_event_cursor': current['event_cursor'], 'idempotency_key': 'new-authoritative-direction'}
    app = create_app(env['config'])
    wake = []
    monkeypatch.setattr(app.state.supervisor.inquiries, 'start', lambda: wake.append('woke'))
    path = '/api/v1/inquiries/' + inquiry['inquiry_id'] + '/direction'
    headers = {'Authorization': 'Bearer ' + ensure_cli_token(env['config'].operator_token)}
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://127.0.0.1:9010') as client:
        assert (await client.post(path, json=command)).status_code == 403
        assert (await client.post(path, headers=headers, json={**command, 'origin': 'forged'})).status_code == 422
        saved = await client.post(path, headers=headers, json=command)
        assert saved.status_code == 200
        assert (await client.post(path, headers=headers, json=command)).json() == saved.json()
        stale_direction = await client.post(path, headers=headers, json={**command, 'idempotency_key': 'other-direction'})
        assert stale_direction.status_code == 409
    assert wake == ['woke', 'woke']
    directions = [e['payload'] for e in op.inquiries.events(inquiry['inquiry_id']) if e['event_type'] == 'inquiry.direction']
    assert directions == [{'origin': 'operator-api', 'content': command['content']}]
    assert not await asker.step(inquiry['inquiry_id'])
    op.groups.control(group['group_id'], InquiryControl(action='resume', idempotency_key='resume-whole-group'))
    stale = await gateway.invoke(scope, InquiryGatewayRequest(request_id='stale-send', expected_respondent_revision=1,
        action=InquiryAction(operation='send', content='Old plan.', rationale='Stale role turn.')))
    assert stale.get('ok') is False and 'supervising direction' in stale['error']
    assert not ConversationStore(env['store']).get(inquiry['respondent_conversation_id'])['rounds']
    complete(env, scope)
    assert await asker.step(inquiry['inquiry_id'])
    requests = [e for e in op.inquiries.events(inquiry['inquiry_id']) if e['event_type'] == 'inquiry.operator-request']
    assert len(requests) == 2
    assert command['content'] in requests[-1]['payload']['request']['prompt']
    assert '"origin":"operator-api"' in requests[-1]['payload']['request']['prompt']


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_report_excerpts_are_explicitly_paged_and_full_bytes_remain(lattice_env):
    env = lattice_env
    group, _ = setup(env)
    op = InquiryGroupOperator(env['store'], Supervisor())
    child = await delegate(op, group)
    report = 'unabridged substantive evidence ' * 1000
    op.inquiries.append(child['inquiry_id'], 'settled', {'state': 'completed', 'content': report}, 'large-report')
    view = op.groups.view(group['group_id'])['members'][0]['report']
    assert len(view['content']) == 4000 and view['next_offset'] == 4000
    assert view['total_characters'] == len(report)
    read = await op.act(group['group_id'], InquiryGroupAction(operation='member_read', member='m0',
        rationale='Read the next retained page.', offset=4000, characters=5000), key='read-report-page')
    assert read['inquiry']['report']['content'] == report[4000:9000]
    assert op.inquiries.get(child['inquiry_id'])['report'] == report
    # A source event is a bounded excerpt with explicit original identity.
    event = next(x for x in op.groups.mailbox(group['group_id'])['items'] if x['event_type'] == 'inquiry.settled')
    assert event['payload']['next_offset'] == 4000 and event['payload']['source']['event_id'] == event['event_id']


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_failed_lane_does_not_prevent_healthy_sibling_or_false_finish(lattice_env):
    env = lattice_env
    group, _ = setup(env)
    op = InquiryGroupOperator(env['store'], Supervisor())
    first = await delegate(op, group, 'm0')
    second = await delegate(op, group, 'm1')
    op.inquiries.append(first['inquiry_id'], 'settled', {'state': 'needs_attention',
        'content': 'Subscription authentication needs its owner.'}, 'first-blocked')
    assert await InquiryOperator(env['store'], Supervisor()).step(second['inquiry_id'])
    op.inquiries.append(second['inquiry_id'], 'settled', {'state': 'completed',
        'content': 'Independent healthy finding.'}, 'second-complete')
    events = op.groups.mailbox(group['group_id'])['items']
    assert {x['subject_id'] for x in events} >= {first['inquiry_id'], second['inquiry_id']}
    with pytest.raises(LatticeConflict, match='not all completed'):
        await op.act(group['group_id'], InquiryGroupAction(operation='group_finish',
            content='A claim that is not true.', rationale='Planted premature completion.'), key='false-group-finish')


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_whole_stop_preserves_completed_work_and_acks_only_after_owned_attempts_end(lattice_env):
    env = lattice_env
    group, _ = setup(env)
    supervisor = Supervisor()
    op = InquiryGroupOperator(env['store'], supervisor)
    child = await delegate(op, group)
    _, scope = await actor(env, op.groups.get(group['group_id']), op)
    cs = ConversationStore(env['store'])
    cid = group['members'][0]['respondent_conversation_id']
    cs.send(cid, ConversationSend(expected_revision=1, idempotency_key='stopping-respondent', prompt='Accepted work.'))
    sealed = ConversationService(env['store']).seal(cid)
    running = env['store'].create_attempt(sealed['invocation_id'], 'stopping-respondent-attempt', 'oracle', 2_000_000_000)
    env['store'].mark_attempt_running(running['attempt_id'])
    # An undelegated but owned respondent is also within whole-inquiry stop.
    other = group['members'][1]['respondent_conversation_id']
    cs.send(other, ConversationSend(expected_revision=1, idempotency_key='undelegated-pending', prompt='Also owned.'))
    op.inquiries.append(child['inquiry_id'], 'checkpoint', {'content': 'Completed useful progress.',
        'rationale': 'Must survive cancellation.'}, 'keep-before-stop')
    request = InquiryControl(action='stop', idempotency_key='stop-whole-inquiry')
    op.groups.control(group['group_id'], request)
    assert not await op.step(group['group_id'])  # cancellation requested, processes still active
    assert not op.groups.get(group['group_id'])['stop_acknowledged']
    assert set(supervisor.cancelled) == {scope[2], running['attempt_id']}
    assert cs.get(other)['pending']['state'] == 'needs_attention'
    for attempt in (scope[2], running['attempt_id']):
        env['store'].finish_attempt(attempt, state=AttemptState.interrupted, failure_kind='operator_interruption')
    assert await InquiryGroupOperator(env['store'], supervisor).step(group['group_id'])
    stopped = op.groups.control(group['group_id'], request)  # same control remains replayable
    assert stopped['state'] == 'stopped' and stopped['stop_acknowledged']
    assert op.inquiries.get(child['inquiry_id'])['working_checkpoint']['content'] == 'Completed useful progress.'
    assert not await op.step(group['group_id'])


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_lieutenant_continue_intent_survives_operator_loss_without_rebuilding_preview(lattice_env, monkeypatch):
    env = lattice_env
    group, _ = setup(env)
    op = InquiryGroupOperator(env['store'], Supervisor())
    _, scope = await actor(env, group, op)
    env['store'].finish_attempt(scope[2], state=AttemptState.failed, failure_kind='timeout',
        error_text='Planted interrupted lieutenant attempt.')
    original = ConversationService.dispatch

    async def disappeared(*a, **kw):
        raise RuntimeError('controller died after continuation intent')

    monkeypatch.setattr(ConversationService, 'dispatch', disappeared)
    with pytest.raises(RuntimeError, match='after continuation intent'):
        await op._continue(group['group_id'], group['operator_conversation_id'], 'same-lieutenant-recovery')
    retained = next(e for e in op.groups.events(group['group_id']) if e['event_type'] == 'inquiry-group.continue-intent')
    monkeypatch.setattr(ConversationService, 'dispatch', original)

    async def forbidden(*a, **kw):
        raise AssertionError('a retained continuation must not rebuild its preview')

    monkeypatch.setattr(ConversationService, 'preview_async', forbidden)
    replacement = InquiryGroupOperator(env['store'], Supervisor())
    result = await replacement._continue(group['group_id'], group['operator_conversation_id'], 'same-lieutenant-recovery')
    replayed = await replacement._continue(group['group_id'], group['operator_conversation_id'], 'same-lieutenant-recovery')
    assert result == replayed and result['round_id'] == scope[1]
    row = ConversationStore(env['store']).get(group['operator_conversation_id'])['rounds'][0]
    assert len(row['executions']) == 2 and row['executions'][0]['attempts'][0]['failure_kind'] == 'timeout'
    assert next(e for e in replacement.groups.events(group['group_id'])
        if e['event_type'] == 'inquiry-group.continue-intent') == retained


@pytest.mark.regression
@pytest.mark.asyncio
async def test_admitted_child_send_is_reconciled_after_new_direction_without_repeating_it(lattice_env, monkeypatch):
    from test_inquiry_native import actor as asker_actor
    env = lattice_env
    group, _ = setup(env)
    op = InquiryGroupOperator(env['store'], Supervisor())
    child = await delegate(op, group)
    inquiry = op.inquiries.get(child['inquiry_id'])
    gateway, scope = await asker_actor(env, inquiry, InquiryOperator(env['store'], Supervisor()))
    request = InquiryGatewayRequest(request_id='send-before-direction', expected_respondent_revision=1,
        action=InquiryAction(operation='send', content='One already-admitted question.', rationale='Accepted before direction.'))
    original = gateway.operator.inquiries.append

    def die(iid, kind, payload, key):
        if kind == 'action-result':
            raise RuntimeError('lost send receipt before new direction')
        return original(iid, kind, payload, key)

    monkeypatch.setattr(gateway.operator.inquiries, 'append', die)
    with pytest.raises(RuntimeError, match='lost send receipt'):
        await gateway.invoke(scope, request)
    current = op.inquiries.get(inquiry['inquiry_id'])
    op.inquiries.direct(inquiry['inquiry_id'], content='New direction applies after accepted work.',
        expected_event_cursor=current['event_cursor'], key='later-direction')
    result = await InquiryGateway(env['store'], Supervisor()).invoke(scope, request)
    assert result.get('ok') is not False and result['round_id']
    rounds = ConversationStore(env['store']).get(inquiry['respondent_conversation_id'])['rounds']
    assert len(rounds) == 1 and rounds[0]['round_id'] == result['round_id']


@pytest.mark.contract
def test_existing_child_requires_explicit_attachment_and_exact_approved_route(lattice_env):
    env = lattice_env
    group, request = setup(env)
    cid = ConversationStore(env['store']).create(ConversationCreate(project_id=request.project_id,
        owning_task_ref=request.owning_task_ref, title='Existing standalone participant', route=env['route'],
        idempotency_key='standalone-participant'))['conversation_id']
    child = InquiryStore(env['store']).create(InquiryCreate(project_id=request.project_id,
        owning_task_ref=request.owning_task_ref, respondent_conversation_id=cid,
        assignment='A separately established inquiry.', authorization=request.authorization,
        idempotency_key='standalone-child-inquiry'))
    other = request.model_copy(update={'idempotency_key': 'attached-inquiry-group',
        'members': [InquiryMember(key='existing', respondent_conversation_id=cid, assignment='Retain its work.')]})
    with pytest.raises(LatticeConflict, match='attach its existing inquiry explicitly'):
        InquiryGroupStore(env['store']).create(other)
    other.members[0].inquiry_id = child['inquiry_id']
    attached = InquiryGroupStore(env['store']).create(other)
    assert attached['members'][0]['inquiry_id'] == child['inquiry_id']
    assert attached['operator_conversation_id'] != group['operator_conversation_id']


@pytest.mark.contract
def test_roster_cannot_take_over_another_lieutenant(lattice_env):
    group, request = setup(lattice_env)
    forged = request.model_copy(update={'idempotency_key': 'lieutenant-as-participant',
        'members': [InquiryMember(key='foreign', respondent_conversation_id=group['operator_conversation_id'],
            assignment='Take over the other supervisor.')]})
    with pytest.raises(LatticeConflict, match='another lieutenant'):
        InquiryGroupStore(lattice_env['store']).create(forged)


@pytest.mark.property
@pytest.mark.asyncio
async def test_bounded_mailbox_reports_remaining_source_events(lattice_env):
    env = lattice_env
    group, _ = setup(env)
    op = InquiryGroupOperator(env['store'], Supervisor())
    child = await delegate(op, group)
    initial = op.groups.mailbox(group['group_id'])
    op.groups.append(group['group_id'], 'delivery-ack', {'cursor': initial['cursor'], 'key': 'initial'}, 'initial-ack')
    for n in range(5):
        op.inquiries.append(child['inquiry_id'], 'checkpoint', {'content': f'Finding {n}', 'rationale': 'Planted source.'},
            f'mailbox-finding-{n}')
    page = op.groups.mailbox(group['group_id'], limit=2)
    assert len(page['items']) == 2 and page['has_more']
    assert [r['seq'] for r in page['items']] == sorted(r['seq'] for r in page['items'])
    op.groups.append(group['group_id'], 'delivery-ack', {'cursor': page['cursor'], 'key': 'page'}, 'page-ack')
    remaining = op.groups.mailbox(group['group_id'])
    assert len(remaining['items']) == 3 and not remaining['has_more']
    assert not {r['event_id'] for r in page['items']} & {r['event_id'] for r in remaining['items']}


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_group_controls_use_authenticated_service_and_keep_terminal_state(lattice_env, monkeypatch):
    import httpx
    from lattice.security import ensure_cli_token
    from lattice.server import create_app
    env = lattice_env
    group, request = setup(env)
    app = create_app(env['config'])
    monkeypatch.setattr(app.state.supervisor.inquiries, 'start', lambda: None)
    headers = {'Authorization': 'Bearer ' + ensure_cli_token(env['config'].operator_token)}
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://127.0.0.1:9010') as client:
        assert (await client.get('/api/v1/inquiry-groups')).status_code == 403
        created = await client.post('/api/v1/inquiry-groups', headers=headers, json=request.model_dump(mode='json'))
        assert created.status_code == 200 and created.json()['group_id'] == group['group_id']
        listed = await client.get('/api/v1/inquiry-groups', headers=headers)
        assert listed.json()['items'][0]['group_id'] == group['group_id']
        path = '/api/v1/inquiry-groups/' + group['group_id']
        paused = await client.post(path + '/control', headers=headers,
            json={'action': 'pause', 'idempotency_key': 'api-pause-group', 'expected_event_cursor': group['revision']})
        assert paused.status_code == 200 and paused.json()['state'] == 'paused'
        stale = await client.post(path + '/control', headers=headers,
            json={'action': 'resume', 'idempotency_key': 'api-stale-resume', 'expected_event_cursor': group['revision']})
        assert stale.status_code == 409
        stopped = await client.post(path + '/control', headers=headers,
            json={'action': 'stop', 'idempotency_key': 'api-stop-group'})
        assert stopped.status_code == 200 and stopped.json()['stop_acknowledged']
        reopened = await client.post(path + '/control', headers=headers,
            json={'action': 'resume', 'idempotency_key': 'api-reopen-terminal'})
        assert reopened.status_code == 409


@pytest.mark.regression
@pytest.mark.parametrize('target', ['group', 'asker'])
@pytest.mark.asyncio
async def test_control_confirmation_identifies_original_admission_after_a_later_control(lattice_env, monkeypatch, target):
    import httpx
    from lattice.security import ensure_cli_token
    from lattice.server import create_app
    env = lattice_env
    store = env['store']
    group, _ = setup(env, count=1)
    if target == 'group':
        subject, resource, cursor = group['group_id'], 'inquiry-groups', group['revision']
        subject_type = 'inquiry-group'
    else:
        child = await delegate(InquiryGroupOperator(store, Supervisor()), group)
        subject, resource = child['inquiry_id'], 'inquiries'
        cursor = InquiryStore(store).get(subject)['event_cursor']
        subject_type = 'inquiry'
    path = f'/api/v1/{resource}/{subject}/control'
    app = create_app(env['config'])
    monkeypatch.setattr(app.state.supervisor.inquiries, 'start', lambda: None)
    headers = {'Authorization': 'Bearer ' + ensure_cli_token(env['config'].operator_token)}
    original = {'action': 'pause', 'expected_event_cursor': cursor, 'idempotency_key': 'original-browser-pause'}
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://127.0.0.1:9010') as client:
        pause = await client.post(path, headers=headers, json=original)
        assert pause.status_code == 200 and pause.json()['state'] == 'paused'
        confirm = pause.json()['control_receipt']
        with store._connect() as conn:
            event = conn.execute('SELECT event_id,seq FROM events WHERE subject_type=? AND subject_id=? AND event_type=?',
                (subject_type, subject, f'{subject_type}.control')).fetchone()
        assert confirm == {**original, 'event_id': event['event_id'], 'event_cursor': event['seq']}
        cursor_field = 'revision' if target == 'group' else 'event_cursor'
        resume = await client.post(path, headers=headers, json={'action': 'resume',
            'expected_event_cursor': pause.json()[cursor_field], 'idempotency_key': 'different-owner-resume'})
        assert resume.status_code == 200 and resume.json()['state'] == 'active'
        repeat = await client.post(path, headers=headers, json=original)
        assert repeat.status_code == 200 and repeat.json()['state'] == 'active'
        assert repeat.json()['control_receipt'] == confirm
        changed = await client.post(path, headers=headers, json={**original, 'expected_event_cursor': resume.json()[cursor_field]})
        assert changed.status_code == 409
    with store._connect() as conn:
        assert conn.execute('SELECT COUNT(*) FROM events WHERE subject_id=? AND event_type=?',
            (subject, f'{subject_type}.control')).fetchone()[0] == 2


@pytest.mark.regression
@pytest.mark.asyncio
async def test_cancellation_failure_cannot_erase_stop_intent_or_claim_acknowledgement(lattice_env, monkeypatch):
    env = lattice_env
    store = env['store']
    group, _ = setup(env)
    supervisor = Supervisor()
    op = InquiryGroupOperator(store, supervisor)
    cid = group['members'][0]['respondent_conversation_id']
    ConversationStore(store).send(cid, ConversationSend(expected_revision=1,
        idempotency_key='pending-stop-fault-request', prompt='Keep this exact unfinished request.'))
    invocation = ConversationService(store).seal(cid)['invocation_id']
    attempt = store.create_attempt(invocation, 'pending-stop-fault-owner', 'oracle', 2_000_000_000)
    store.mark_attempt_running(attempt['attempt_id'])
    op.groups.control(group['group_id'], InquiryControl(action='stop', idempotency_key='stop-with-fault'))
    calls = []

    async def unavailable(attempt_id):
        calls.append(attempt_id)
        raise OSError('planted cancellation transport failure')

    original = supervisor.cancel
    monkeypatch.setattr(supervisor, 'cancel', unavailable)
    for _ in range(3):
        assert await op.step(group['group_id'])
    assert not await op.step(group['group_id'])
    held = op.groups.get(group['group_id'])
    assert held['state'] == 'stopped' and not held['stop_acknowledged']
    assert len(held['stop_failures']) == len(calls) == 3
    assert calls == [attempt['attempt_id']] * 3
    assert 'cancellation transport failure' in held['stop_error']['error']
    # An explicit retry recovers only stop; it never reactivates the inquiry.
    monkeypatch.setattr(supervisor, 'cancel', original)
    op.groups.control(group['group_id'], InquiryControl(action='stop', idempotency_key='retry-stop-after-repair'))
    assert not await op.step(group['group_id'])
    assert supervisor.cancelled == [attempt['attempt_id']]
    store.finish_attempt(attempt['attempt_id'], state=AttemptState.interrupted,
        failure_kind='operator_interruption', error_text='Planted cancellation completed.')
    assert await op.step(group['group_id'])
    assert op.groups.get(group['group_id'])['stop_acknowledged']


@pytest.mark.regression
@pytest.mark.asyncio
async def test_mutating_intent_reserves_revision_before_its_effect_and_reads_do_not(lattice_env, monkeypatch):
    env = lattice_env
    group, _ = setup(env)
    op = InquiryGroupOperator(env['store'], Supervisor())
    gateway, scope = await actor(env, group, op)
    request = InquiryGatewayRequest(request_id='reserved-delegation', expected_respondent_revision=group['revision'],
        action=InquiryGroupAction(operation='member_delegate', member='m0', rationale='Admit one operation.'))

    async def lost_after_intent(*args, **kwargs):
        raise RuntimeError('lost operator after intent before effect')

    monkeypatch.setattr(gateway.group_operator, 'apply_intent', lost_after_intent)
    with pytest.raises(RuntimeError, match='intent before effect'):
        await gateway.invoke(scope, request)
    replacement = InquiryGateway(env['store'], Supervisor())
    fresh = await replacement.invoke(scope, InquiryGatewayRequest(request_id='read-reservation'))
    assert fresh['revision'] > group['revision']
    assert op.groups.get(group['group_id'])['revision'] == fresh['revision']
    with pytest.raises(LatticeConflict, match='revision changed'):
        await replacement.invoke(scope, InquiryGatewayRequest(request_id='stale-checkpoint',
            expected_respondent_revision=group['revision'], action=InquiryGroupAction(operation='group_checkpoint',
                content='This operation uses an obsolete view.', rationale='Planted stale request.')))
    result = await replacement.invoke(scope, request)
    assert result.get('ok') is not False and result['inquiry_id']


@pytest.mark.regression
@pytest.mark.asyncio
async def test_revision_drift_between_gateway_read_and_admission_is_rejected_atomically(lattice_env, monkeypatch):
    env = lattice_env
    group, _ = setup(env)
    op = InquiryGroupOperator(env['store'], Supervisor())
    gateway, scope = await actor(env, group, op)
    original = gateway.groups.append

    def intervening_update(gid, kind, payload, key, **kwargs):
        if kind == 'gateway-intent':
            original(gid, 'checkpoint', {'content': 'Concurrent authoritative update.'}, 'concurrent-update')
        return original(gid, kind, payload, key, **kwargs)

    monkeypatch.setattr(gateway.groups, 'append', intervening_update)
    with pytest.raises(LatticeConflict, match='changed before admission'):
        await gateway.invoke(scope, InquiryGatewayRequest(request_id='racing-delegation',
            expected_respondent_revision=group['revision'], action=InquiryGroupAction(operation='member_delegate',
                member='m0', rationale='Planted read/admission race.')))
    assert not op.inquiries.list()
    assert not any(e['event_type'] == 'inquiry-group.gateway-intent' for e in op.groups.events(group['group_id']))
