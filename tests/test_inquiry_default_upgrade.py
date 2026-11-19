"""Default upgrades must not change already admitted or provisioned work."""
import pytest

from lattice.contracts import ProviderRoute
from lattice.conversation_contracts import ConversationCreate
from lattice.conversations import ConversationStore
from lattice.inquiries import InquiryStore
from lattice.inquiry_contracts import InquiryCreate
from lattice.inquiry_group_contracts import InquiryGroupCreate
from lattice.inquiry_groups import InquiryGroupStore
from lattice.store import LatticeConflict


def legacy_route():
    return ProviderRoute(provider='openai', harness='codex', model='gpt-6.1-sol', effort='high',
        response_transport='native-text', execution_profile='conversation-operator', tools=['lattice_inquiry'])


def request(env):
    respondent = ConversationStore(env['store']).create(ConversationCreate(
        project_id=env['project']['project_id'], title='Retained respondent', owning_task_ref='task:default-upgrade',
        route=env['route'], idempotency_key='default-upgrade-respondent'))['conversation_id']
    return dict(project_id=env['project']['project_id'], owning_task_ref='task:default-upgrade',
        assignment='Develop and challenge the retained proposal.', authorization='Synthetic local consultation only.',
        respondent_conversation_id=respondent, idempotency_key='default-upgrade-inquiry')


def test_new_inquiries_use_current_sol_without_changing_explicit_routes(lattice_env):
    raw = request(lattice_env)
    parsed = InquiryCreate.model_validate(raw)
    assert parsed.operator_route.model == 'gpt-6.2-sol'
    inquiry = InquiryStore(lattice_env['store']).create(parsed)
    assert inquiry['request']['operator_route']['model'] == 'gpt-6.2-sol'
    operator = ConversationStore(lattice_env['store']).get(inquiry['operator_conversation_id'])
    assert operator['route']['model'] == 'gpt-6.2-sol'
    assert InquiryCreate.model_validate({**raw, 'operator_route': legacy_route()}).operator_route.model == 'gpt-6.1-sol'


@pytest.mark.parametrize('interrupt_provisioning', [False, True])
def test_inquiry_replay_preserves_legacy_route_after_default_upgrade(lattice_env, monkeypatch, interrupt_provisioning):
    store = lattice_env['store']
    records = InquiryStore(store)
    raw = request(lattice_env)
    original = InquiryCreate.model_validate({**raw, 'operator_route': legacy_route()})
    if interrupt_provisioning:
        event = store._event

        def fail_at_admission(conn, **kwargs):
            if kwargs['event_type'] == 'inquiry.created':
                raise RuntimeError('planted failure after operator provisioning')
            return event(conn, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(store, '_event', fail_at_admission)
            with pytest.raises(RuntimeError, match='after operator provisioning'):
                records.create(original)
    else:
        records.create(original)
    with store._connect() as conn:
        operators_before = conn.execute('SELECT COUNT(*) FROM conversations').fetchone()[0]
    retry = InquiryCreate.model_validate(raw)
    assert retry.operator_route.model == 'gpt-6.2-sol' and 'operator_route' not in retry.model_fields_set
    retained = records.create(retry)
    assert retained['request']['operator_route']['model'] == 'gpt-6.1-sol'
    assert records.create(retry)['operator_conversation_id'] == retained['operator_conversation_id']
    with store._connect() as conn:
        assert conn.execute('SELECT COUNT(*) FROM conversations').fetchone()[0] == operators_before
    with pytest.raises(LatticeConflict, match='different bytes'):
        records.create(InquiryCreate.model_validate({**raw, 'assignment': 'A changed assignment.'}))
    with pytest.raises(LatticeConflict, match='different bytes'):
        records.create(InquiryCreate.model_validate({**raw, 'operator_route': retry.operator_route}))


def test_existing_operator_handover_inherits_its_route_when_omitted(lattice_env):
    raw = request(lattice_env)
    operator = ConversationStore(lattice_env['store']).create(ConversationCreate(
        project_id=raw['project_id'], title='Existing asker', owning_task_ref=raw['owning_task_ref'],
        route=legacy_route(), idempotency_key='existing-legacy-asker'))['conversation_id']
    result = InquiryStore(lattice_env['store']).create(InquiryCreate.model_validate({**raw, 'operator_conversation_id': operator}))
    assert result['operator_conversation_id'] == operator
    assert result['request']['operator_route']['model'] == 'gpt-6.1-sol'


@pytest.mark.parametrize('interrupt_provisioning', [False, True])
def test_group_replay_preserves_member_and_child_routes(lattice_env, monkeypatch, interrupt_provisioning):
    raw = request(lattice_env)
    route = legacy_route().model_dump(mode='json')
    raw_group = {key: raw[key] for key in ('project_id', 'owning_task_ref', 'assignment', 'authorization', 'idempotency_key')}
    raw_group.update(operator_route=route,
        members=[dict(key='existing', respondent_conversation_id=raw['respondent_conversation_id'], assignment='Existing task.')],
        children=[dict(key='future', title='Future participant', assignment='Future task.', route=lattice_env['route'].model_dump(mode='json'))])
    original = {**raw_group, **{field: [{**item, 'operator_route': route} for item in raw_group[field]]
        for field in ('members', 'children')}}
    records = InquiryGroupStore(lattice_env['store'])
    if interrupt_provisioning:
        with monkeypatch.context() as patch:
            patch.setattr(records.inquiries, '_operator_role', lambda *a, **kw: (_ for _ in ()).throw(RuntimeError('planted group provisioning failure')))
            with pytest.raises(RuntimeError, match='group provisioning failure'):
                records.create(InquiryGroupCreate.model_validate(original))
    else:
        records.create(InquiryGroupCreate.model_validate(original))
    retry = InquiryGroupCreate.model_validate(raw_group)
    assert retry.members[0].operator_route.model == retry.children[0].operator_route.model == 'gpt-6.2-sol'
    retained = records.create(retry)
    assert records.create(retry)['operator_conversation_id'] == retained['operator_conversation_id']
    for field in ('members', 'children'):
        assert retained['request'][field][0]['operator_route']['model'] == 'gpt-6.1-sol'
        changed = {**raw_group, field: [{**raw_group[field][0], 'operator_route': retry.members[0].operator_route}]}
        with pytest.raises(LatticeConflict, match='different bytes'):
            records.create(InquiryGroupCreate.model_validate(changed))
