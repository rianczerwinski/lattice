"""Role identity must reach actual conversation execution, including continuation."""
import json

import pytest

from lattice.canonical import canonical_bytes, sha256_bytes
from lattice.contracts import ProjectCreate
from lattice.conversation_contracts import ConversationCreate, ConversationSend
from lattice.conversation_service import ConversationService
from lattice.conversations import ConversationStore
from lattice.inquiries import InquiryOperator, InquiryStore, NATIVE_OPERATOR_METHOD
from lattice.inquiry_contracts import InquiryCreate
from lattice.store import LatticeConflict
from test_inquiries import NoProviderSupervisor, provider


def request(env):
    cid = ConversationStore(env['store']).create(ConversationCreate(
        project_id=env['project']['project_id'], title='Role-bound consultation',
        owning_task_ref='task:role-inquiry', route=env['route'],
        idempotency_key='role-respondent'))['conversation_id']
    return InquiryCreate(project_id=env['project']['project_id'],
        owning_task_ref='task:role-inquiry', assignment='Develop the retained proposal.',
        authorization='Only this synthetic respondent consultation is authorized.',
        respondent_conversation_id=cid, idempotency_key='role-inquiry')


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_inquiry_role_is_the_executed_actor_across_completed_rounds(lattice_env):
    env = lattice_env
    value = request(env)
    inquiry = InquiryStore(env['store']).create(value)
    session_id = inquiry['role_session_id']
    role = env['store'].get_role(inquiry['role_id'])
    assert env['store'].get_role_session(session_id)['role_id'] == role['role_id']
    contract = json.loads(env['store'].get_block(role['instructions_block_id'])['content'])
    assert contract['instructions'] == NATIVE_OPERATOR_METHOD
    assert contract['authority_limits'] == [value.authorization]
    cid = inquiry['operator_conversation_id']
    cs = ConversationStore(env['store'])
    assert cs.get(cid)['role_session_id'] == session_id
    op = InquiryOperator(env['store'], NoProviderSupervisor())
    assert await op.step(inquiry['inquiry_id'])
    assert not await op.step(inquiry['inquiry_id'])
    sealed = ConversationService(env['store']).seal(cid)
    first = env['store'].get_invocation(sealed['invocation_id'])
    assert first['actor_binding'] == {'kind': 'role-session', 'role_session_id': session_id}
    assert first['manifest']['role_session_id'] == session_id
    assert any(s['block_id'] == role['instructions_block_id'] for s in first['manifest']['segments'])
    provider(env, cid, 'First retained working answer.', [])
    cs.send(cid, ConversationSend(expected_revision=cs.get(cid)['revision'],
        idempotency_key='role-second-round', prompt='Continue this role-bound consultation.'))
    sealed = ConversationService(env['store']).seal(cid)
    second = env['store'].get_invocation(sealed['invocation_id'])
    assert second['actor_binding'] == first['actor_binding']
    instruction_segments = [s for s in second['manifest']['segments'] if s['block_id'] == role['instructions_block_id']]
    assert len(instruction_segments) == 1


@pytest.mark.oracle
def test_role_provisioning_survives_parent_admission_loss_without_duplicate_sessions(lattice_env, monkeypatch):
    env = lattice_env
    value = request(env)
    inquiries = InquiryStore(env['store'])
    original = inquiries.conversations.create

    def stopped_before_conversation(_value):
        raise RuntimeError('planted loss after role provision')

    monkeypatch.setattr(inquiries.conversations, 'create', stopped_before_conversation)
    with pytest.raises(RuntimeError, match='planted loss'):
        inquiries.create(value)
    with env['store']._connect() as conn:
        retained = conn.execute("SELECT s.role_session_id,r.role_id FROM role_sessions s JOIN roles r USING(role_id) WHERE r.name LIKE 'Inquiry asker / %'").fetchall()
    assert len(retained) == 1
    monkeypatch.setattr(inquiries.conversations, 'create', original)
    result = inquiries.create(value)
    replayed = inquiries.create(value)
    assert result['role_session_id'] == replayed['role_session_id'] == retained[0][0]
    assert result['role_id'] == retained[0][1]
    with env['store']._connect() as conn:
        assert conn.execute('SELECT COUNT(*) FROM role_sessions WHERE role_id=?', (result['role_id'],)).fetchone()[0] == 1


@pytest.mark.contract
def test_conversation_rejects_role_session_from_another_project(lattice_env):
    env = lattice_env
    other = env['store'].create_project(ProjectCreate(title='Foreign project'))
    with pytest.raises(LatticeConflict, match='role session belongs to another project'):
        ConversationStore(env['store']).create(ConversationCreate(
            project_id=other['project_id'], title='Foreign binding', owning_task_ref='task:foreign',
            role_session_id=env['session']['role_session_id'], route=env['route'],
            idempotency_key='foreign-role-binding'))


@pytest.mark.regression
def test_unbound_conversation_preserves_legacy_create_replay_bytes(lattice_env):
    env = lattice_env
    value = ConversationCreate(project_id=env['project']['project_id'], title='Direct conversation',
        owning_task_ref='task:direct', route=env['route'], idempotency_key='legacy-direct-create')
    cs = ConversationStore(env['store'])
    result = cs.create(value)
    old_request = value.model_dump(mode='json', exclude={'role_session_id'})
    with env['store']._connect() as conn:
        digest = conn.execute('SELECT request_sha256 FROM conversation_mutations WHERE scope=? AND idempotency_key=?',
            ('conversation-create', value.idempotency_key)).fetchone()[0]
    assert digest == sha256_bytes(canonical_bytes(old_request))
    assert cs.create(value) == result
    assert 'role_session_id' not in cs.get(result['conversation_id'])
