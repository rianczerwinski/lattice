"""Approved child materialization, retained admission and capacity boundaries."""
import pytest
from pydantic import ValidationError

from lattice.conversation_contracts import ConversationCreate
from lattice.conversations import ConversationStore
from lattice.inquiries import InquiryStore
from lattice.inquiry_group_contracts import InquiryChild, InquiryGroupAction, InquiryGroupCreate, InquiryMember
from lattice.inquiry_groups import InquiryGroupStore, InquiryGroupOperator
from lattice.inquiry_gateway import InquiryGateway, InquiryGatewayRequest
from lattice.inquiry_scheduling import InquiryAdmissionDeferred
from lattice.store import LatticeConflict
from test_inquiry_groups import Supervisor, actor, setup
from test_inquiry_scheduling import seal, lease


def prepared(env, *, only_children=False, count=1, child_assignment=None):
    _, request = setup(env)
    children = [InquiryChild(key=f'synthesis{n}', title=f'Independent synthesis {n}',
        assignment=child_assignment or f'Synthesize retained respondent dossiers independently, synthesis {n}.',
        route=env['route']) for n in range(count)]
    # A separate owner key and no reused existing members avoid changing the
    # previously admitted group or taking control of its original participants.
    request = request.model_copy(update={'members': [], 'children': children,
        'idempotency_key': 'approved-synthesis-group'})
    if not only_children:
        cid = ConversationStore(env['store']).create(ConversationCreate(project_id=request.project_id,
            owning_task_ref=request.owning_task_ref, title='Original independent respondent',
            route=env['route'], idempotency_key='child-group-existing-respondent'))['conversation_id']
        request = request.model_copy(update={'members': [InquiryMember(key='original',
            respondent_conversation_id=cid, assignment='Finish the original independent research.')]})
    return InquiryGroupStore(env['store']).create(request), request


async def create(op, group, key='synthesis0'):
    return await op.act(group['group_id'], InquiryGroupAction(operation='member_create', member=key,
        rationale='Start the exact owner-approved synthesis.'), key='create-approved:' + key)


@pytest.mark.asyncio
async def test_native_gateway_creates_only_declared_child_without_dispatch(lattice_env):
    env = lattice_env
    group, request = prepared(env, only_children=True)
    op = InquiryGroupOperator(env['store'], Supervisor())
    gateway, scope = await actor(env, group, op)
    current = op.groups.get(group['group_id'])
    result = await gateway.invoke(scope, InquiryGatewayRequest(request_id='create-approved-synthesis',
        expected_respondent_revision=current['revision'], action=InquiryGroupAction(
            operation='member_create', member='synthesis0', rationale='Use the approved exact synthesis route.')))
    assert result.get('ok', True), result
    child = ConversationStore(env['store']).get(result['respondent_conversation_id'])
    assert child['route'] == request.children[0].route.model_dump(mode='json')
    assert child['title'] == request.children[0].title
    assert child['parent_conversation_id'] == group['operator_conversation_id']
    assert child['project_id'] == request.project_id and child['owning_task_ref'] == request.owning_task_ref
    assert child['rounds'] == [] and child['pending'] is None
    assert op.groups.get(group['group_id'])['available_children'] == []
    assert InquiryStore(env['store']).list() == []
    rejected = await gateway.invoke(scope, InquiryGatewayRequest(request_id='create-foreign-child',
        expected_respondent_revision=result['group_revision'], action=InquiryGroupAction(
            operation='member_create', member='unapproved', rationale='Planted authority expansion.')))
    assert rejected['ok'] is False and 'approved child creation' in rejected['error']


@pytest.mark.asyncio
async def test_creation_ack_loss_reuses_child_and_prevents_intervening_foreign_group(lattice_env, monkeypatch):
    env = lattice_env
    group, request = prepared(env)
    op = InquiryGroupOperator(env['store'], Supervisor())
    original = op.groups.append
    admitted = []
    def interrupted(gid, kind, payload, key, **kwargs):
        if kind == 'member-created':
            admitted.append(payload['respondent_conversation_id'])
            foreign = request.model_copy(update={'children': [], 'idempotency_key': 'foreign-child-claim',
                'members': [InquiryMember(key='stolen', respondent_conversation_id=admitted[0], assignment='Invalid claim.')]})
            with pytest.raises(LatticeConflict, match='owns this child'):
                InquiryGroupStore(env['store']).create(foreign)
            raise RuntimeError('lost child-link acknowledgment')
        return original(gid, kind, payload, key, **kwargs)
    monkeypatch.setattr(op.groups, 'append', interrupted)
    with pytest.raises(RuntimeError, match='lost child-link'):
        await create(op, group)
    replacement = InquiryGroupOperator(env['store'], Supervisor())
    recovered = await create(replacement, group)
    assert recovered['respondent_conversation_id'] == admitted[0]
    assert (await create(replacement, group))['respondent_conversation_id'] == admitted[0]
    events = replacement.groups.events(group['group_id'])
    assert sum(e['event_type'] == 'inquiry-group.member-created' for e in events) == 1
    with env['store']._connect() as conn:
        assert conn.execute('SELECT COUNT(*) FROM conversations WHERE parent_conversation_id=?',
            (group['operator_conversation_id'],)).fetchone()[0] == 1
    await replacement.act(group['group_id'], InquiryGroupAction(operation='member_delegate', member='synthesis0',
        content='Use the original dossiers by their retained evidence references.', rationale='Conduct the approved synthesis.'), key='delegate-synthesis')
    current = replacement.groups.get(group['group_id'])
    member = next(m for m in current['members'] if m['key'] == 'synthesis0')
    inquiry = InquiryStore(env['store']).get(member['inquiry_id'])
    assert request.children[0].assignment in inquiry['request']['assignment']
    assert inquiry['request']['authorization'] == request.authorization
    assert member['operator_route'] == request.children[0].operator_route.model_dump(mode='json')


@pytest.mark.asyncio
async def test_uncreated_child_prevents_false_group_completion(lattice_env):
    group, _ = prepared(lattice_env, only_children=True)
    op = InquiryGroupOperator(lattice_env['store'], Supervisor())
    assert op.groups.get(group['group_id'])['members'] == []
    with pytest.raises(LatticeConflict, match='not all completed'):
        await op.act(group['group_id'], InquiryGroupAction(operation='group_finish',
            content='Planted empty-success claim.', rationale='No materialized members.'), key='false-finish')


@pytest.mark.asyncio
async def test_created_children_share_existing_provider_capacity(lattice_env):
    env = lattice_env
    group, _ = prepared(env, only_children=True, count=3)
    op = InquiryGroupOperator(env['store'], Supervisor())
    cids = [(await create(op, group, key=f'synthesis{n}'))['respondent_conversation_id'] for n in range(3)]
    invocations = [seal(env, cid, f'child-capacity-question:{n}') for n, cid in enumerate(cids)]
    lease(env['store'], invocations[0], 'child-capacity:0')
    lease(env['store'], invocations[1], 'child-capacity:1')
    with pytest.raises(InquiryAdmissionDeferred, match='provider_limit'):
        lease(env['store'], invocations[2], 'child-capacity:2')
    status = op.groups.get(group['group_id'])['scheduling']
    assert status['active_respondents'] == 2
    assert status['waiting'][0]['conversation_id'] == cids[2]


@pytest.mark.asyncio
async def test_pending_child_assignment_is_bounded_and_fully_pageable_without_creating_it(lattice_env):
    env = lattice_env
    text = ''.join(f'Independent source requirement {n}. ' for n in range(700))
    group, _ = prepared(env, only_children=True, child_assignment=text)
    op = InquiryGroupOperator(env['store'], Supervisor())
    gateway, scope = await actor(env, group, op)
    assignment = await gateway.invoke(scope, InquiryGatewayRequest(request_id='bounded-child-assignment'))
    excerpt = assignment['available_children'][0]['assignment']
    assert len(excerpt['content']) <= 1000
    assert excerpt['content'] == text[:excerpt['next_offset']]
    assert excerpt['total_characters'] == len(text)
    assert excerpt['source'] == {'group_id': group['group_id'], 'child': 'synthesis0'}
    pieces, offset = [], 0
    while True:
        result = await gateway.invoke(scope, InquiryGatewayRequest(request_id=f'child-page:{offset}',
            action=InquiryGroupAction(operation='member_read', member='synthesis0', offset=offset,
                characters=4000, rationale='Inspect the exact approved source without materializing a conversation.')))
        page = result['child']['assignment']
        assert page['offset'] == offset and page['source'] == excerpt['source']
        pieces.append(page['content'])
        if page['next_offset'] is None:
            break
        offset = page['next_offset']
    assert ''.join(pieces) == text
    assert op.groups.get(group['group_id'])['members'] == []
    assert InquiryStore(env['store']).list() == []


def test_roster_validation_and_legacy_request_identity(lattice_env):
    env = lattice_env
    group, request = setup(env)
    records = InquiryGroupStore(env['store'])
    stored = records.events(group['group_id'])[0]['payload']['request']
    assert 'children' not in stored
    assert records.create(InquiryGroupCreate.model_validate(stored)) == group
    child = InquiryChild(key=request.members[0].key, title='Duplicate', assignment='Duplicate key.', route=env['route'])
    with pytest.raises(ValidationError, match='keys must be unique'):
        InquiryGroupCreate.model_validate({**request.model_dump(mode='json'), 'children': [child.model_dump(mode='json')]})
    with pytest.raises(ValidationError, match='one to 64'):
        InquiryGroupCreate.model_validate({**request.model_dump(mode='json'), 'members': []})
    # Model arguments cannot substitute routes or add destinations to an action.
    with pytest.raises(ValidationError, match='Extra inputs'):
        InquiryGroupAction.model_validate({'operation': 'member_create', 'member': 'synthesis0',
            'rationale': 'Planted route substitution.', 'route': env['route'].model_dump(mode='json')})
    with pytest.raises(ValidationError, match='declared assignment'):
        InquiryGroupAction(operation='member_create', member='synthesis0',
            content='Silently substitute the approved assignment.', rationale='Planted substitution.')
    too_many = [InquiryChild(key=f'child{n}', title='Approved child', assignment='Bounded approved contribution.',
        route=env['route']).model_dump(mode='json') for n in range(64)]
    with pytest.raises(ValidationError, match='one to 64'):
        InquiryGroupCreate.model_validate({**request.model_dump(mode='json'), 'children': too_many})
