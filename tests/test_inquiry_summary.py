"""Native ledger and compiled context independently verify summary publication."""
import hashlib
import json

import pytest

from lattice import LatticeStore
from lattice.conversation_contracts import ConversationCreate, ConversationSend
from lattice.conversation_service import ConversationService
from lattice.conversations import ConversationStore
from lattice.inquiries import InquiryOperator, InquiryStore
from lattice.inquiry_contracts import InquiryAction, InquiryCreate
from lattice.inquiry_gateway import InquiryGateway, InquiryGatewayRequest
from test_inquiries import NoProviderSupervisor, operator_action, provider, setup_inquiry
from test_inquiry_native import actor, setup


def summary_request(revision, key='publish-summary'):
    return InquiryGatewayRequest(request_id=key, expected_respondent_revision=revision,
        action=InquiryAction(operation='summary', content='Violet depends on amber; the dependence remains disputed.',
                             rationale='Carry the understanding into a shorter next context.'))


def publication_count(store):
    with store._connect() as conn:
        return conn.execute("SELECT COUNT(*) FROM context_blocks WHERE semantic_type='inquiry-working-summary'").fetchone()[0]


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_native_summary_keeps_authorship_and_can_be_selected_without_rewriting_sources(lattice_env):
    env = lattice_env
    store = env['store']
    inquiry = setup(env)
    cs = ConversationStore(store)
    cid = inquiry['respondent_conversation_id']
    cs.send(cid, ConversationSend(expected_revision=1, prompt='Develop violet and its assumptions.',
                                 idempotency_key='summary-source-question'))
    original_text = 'Unshortened discussion of violet and amber. ' * 1000
    provider(env, cid, original_text, [])
    original = cs.get(cid)['rounds'][0]
    op = InquiryOperator(store, NoProviderSupervisor())
    gateway, scope = await actor(env, inquiry, op)
    await gateway.invoke(scope, InquiryGatewayRequest(request_id='inspect-summary-basis',
        action=InquiryAction(operation='read', rationale='Inspect the retained assumptions.')))
    revision = cs.get(cid)['revision']
    result = await gateway.invoke(scope, summary_request(revision))
    assert result.get('ok', True), result
    block = store.get_block(result['context_block_id'])
    assert block['content'] == summary_request(revision).action.content
    assert block['content_sha256'] == hashlib.sha256(block['content'].encode()).hexdigest()
    assert block['authority'] == 'model-proposal'
    assert block['issuer_kind'] == 'invocation'
    assert block['evidence_level'] == 'attributed-working-summary'
    with store._connect() as conn:
        author = conn.execute('SELECT invocation_id FROM attempts WHERE attempt_id=?', (scope[2],)).fetchone()[0]
        manifest = conn.execute('SELECT manifest_sha256 FROM invocations WHERE invocation_id=?', (author,)).fetchone()[0]
        intent = conn.execute("""SELECT event_id,seq,payload_json FROM events WHERE event_type='inquiry.gateway-intent'
            AND json_extract(payload_json,'$.key')=?""", (f'{scope[0]}:gateway:{scope[2]}:publish-summary',)).fetchone()
        read_result = conn.execute("""SELECT seq FROM events WHERE event_type='inquiry.action-result'
            AND json_extract(payload_json,'$.key')=?""", (f'{scope[0]}:gateway:{scope[2]}:inspect-summary-basis',)).fetchone()[0]
    assert block['producing_invocation_id'] == block['issuer_ref'] == author
    assert block['source_ref'] == 'lattice:invocation/' + author
    assert block['source_sha256'] == manifest
    source = result['source_binding']
    assert source['relation'] == 'available-to-author'
    assert source['author_action_event_id'] == intent['event_id']
    assert source['author_action_sha256'] == hashlib.sha256(intent['payload_json'].encode()).hexdigest()
    assert source['through_event_cursor'] == intent['seq'] > read_result
    assert source['operator_round_id'] == scope[1]
    assert source['respondent_revision'] == revision
    assert json.loads(block['transformation_json'])['source_binding'] == source
    checkpoint = InquiryStore(store).get(scope[0])['working_checkpoint']
    assert checkpoint['context_block_id'] == block['block_id']
    selected = await gateway.invoke(scope, InquiryGatewayRequest(request_id='use-published-summary',
        expected_respondent_revision=revision, action=InquiryAction(operation='send',
            content='Challenge the retained dependence.', rationale='Use the summary and preserve the disagreement.',
            context_selection={'context_block_ids': [block['block_id']],
                'omitted_round_ids': [original['round_id']], 'reason': 'Carry the attributed summary of the original discussion.'})))
    assert selected.get('ok', True), selected
    sealed = ConversationService(store).seal(cid)
    with store._connect() as conn:
        row = conn.execute('SELECT manifest_json,compiled_prompt_sha256 FROM invocations WHERE invocation_id=?',
                           (sealed['invocation_id'],)).fetchone()
    compiled = store.blobs.get(row['compiled_prompt_sha256']).decode()
    assert block['content'] in compiled and original_text not in compiled
    segment = next(s for s in json.loads(row['manifest_json'])['segments'] if s['block_id'] == block['block_id'])
    assert segment['plane'] == 'knowledge' and segment['authority'] == 'model-proposal'
    assert cs.get(cid)['rounds'][0] == original


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_summary_cannot_be_selected_by_a_different_inquiry_in_the_same_project(lattice_env):
    env = lattice_env
    inquiry = setup(env)
    op = InquiryOperator(env['store'], NoProviderSupervisor())
    gateway, scope = await actor(env, inquiry, op)
    result = await gateway.invoke(scope, summary_request(1))
    assert result.get('ok', True), result
    cs = ConversationStore(env['store'])
    cid = cs.create(ConversationCreate(project_id=env['project']['project_id'], title='Another respondent',
        owning_task_ref='task:native-inquiry', route=env['route'], idempotency_key='other-summary-respondent'))['conversation_id']
    other = InquiryStore(env['store']).create(InquiryCreate(project_id=env['project']['project_id'],
        owning_task_ref='task:native-inquiry', assignment='A distinct consultation.', authorization='Scoped synthetic work.',
        respondent_conversation_id=cid, idempotency_key='other-summary-inquiry'))
    gateway, scope = await actor(env, other, op)
    await gateway.invoke(scope, InquiryGatewayRequest(request_id='untrusted-checkpoint-label',
        expected_respondent_revision=1, action=InquiryAction(operation='checkpoint',
            content=json.dumps({'context_block_id': result['context_block_id']}),
            rationale='An assertion in checkpoint text cannot grant another inquiry context.')))
    refused = await gateway.invoke(scope, InquiryGatewayRequest(request_id='foreign-summary-selection',
        expected_respondent_revision=1, action=InquiryAction(operation='send', content='Use unrelated findings.',
            rationale='Planted cross-inquiry context request.', context_selection={
                'context_block_ids': [result['context_block_id']], 'reason': 'Try another inquiry summary.'})))
    assert refused.get('ok', True) is False and 'outside this respondent history' in refused['error']
    assert cs.get(cid)['rounds'] == []


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_lost_summary_ack_replays_accepted_publication_after_respondent_changes(lattice_env, monkeypatch):
    env = lattice_env
    inquiry = setup(env)
    op = InquiryOperator(env['store'], NoProviderSupervisor())
    gateway, scope = await actor(env, inquiry, op)
    original = gateway.operator.inquiries.append

    def lose_ack(iid, kind, payload, key):
        if kind == 'action-result':
            raise RuntimeError('lost acknowledgment after accepted summary')
        return original(iid, kind, payload, key)

    monkeypatch.setattr(gateway.operator.inquiries, 'append', lose_ack)
    request = summary_request(1)
    with pytest.raises(RuntimeError, match='lost acknowledgment'):
        await gateway.invoke(scope, request)
    assert publication_count(env['store']) == 1
    before = InquiryStore(env['store']).get(scope[0])['working_checkpoint']
    cs = ConversationStore(env['store'])
    cs.send(inquiry['respondent_conversation_id'], ConversationSend(expected_revision=1,
        prompt='A later owner question.', idempotency_key='owner-after-summary-publication'))
    replacement_store = LatticeStore(env['config'])
    replacement = InquiryGateway(replacement_store, NoProviderSupervisor())
    replay = await replacement.invoke(scope, request)
    assert replay.get('ok', True), replay
    assert replay['context_block_id'] == before['context_block_id']
    assert InquiryStore(replacement_store).get(scope[0])['working_checkpoint'] == before
    assert publication_count(replacement_store) == 1
    assert await replacement.invoke(scope, request) == replay


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_summary_block_checkpoint_and_receipt_rollback_together(lattice_env, monkeypatch):
    env = lattice_env
    inquiry = setup(env)
    op = InquiryOperator(env['store'], NoProviderSupervisor())
    gateway, scope = await actor(env, inquiry, op)
    original = env['store']._event

    def interrupt(conn, **values):
        if values['event_type'] == 'inquiry.checkpoint':
            raise RuntimeError('interrupted summary transaction')
        return original(conn, **values)

    with monkeypatch.context() as patch:
        patch.setattr(env['store'], '_event', interrupt)
        with pytest.raises(RuntimeError, match='interrupted summary'):
            await gateway.invoke(scope, summary_request(1))
    assert publication_count(env['store']) == 0
    assert InquiryStore(env['store']).get(scope[0])['working_checkpoint'] is None
    with env['store']._connect() as conn:
        assert conn.execute("SELECT COUNT(*) FROM conversation_mutations WHERE scope=?", ('inquiry-summary:' + scope[0],)).fetchone()[0] == 0
    replacement = InquiryGateway(LatticeStore(env['config']), NoProviderSupervisor())
    result = await replacement.invoke(scope, summary_request(1))
    assert result.get('ok', True), result
    assert publication_count(env['store']) == 1


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_publication_rechecks_the_owner_revision_inside_the_transaction(lattice_env, monkeypatch):
    env = lattice_env
    inquiry = setup(env)
    op = InquiryOperator(env['store'], NoProviderSupervisor())
    gateway, scope = await actor(env, inquiry, op)
    original = gateway.operator.inquiries.publish_summary

    def changed(iid, **values):
        ConversationStore(env['store']).send(inquiry['respondent_conversation_id'], ConversationSend(
            expected_revision=1, prompt='Owner direction arrived before publication.', idempotency_key='owner-preempts-summary'))
        return original(iid, **values)

    monkeypatch.setattr(gateway.operator.inquiries, 'publish_summary', changed)
    result = await gateway.invoke(scope, summary_request(1))
    assert result.get('ok', True) is False and 'revision changed' in result['error']
    assert publication_count(env['store']) == 0


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_structured_asker_summary_retains_its_accepted_author_invocation(lattice_env):
    env = lattice_env
    inquiry, _ = setup_inquiry(env)
    op = InquiryOperator(env['store'], NoProviderSupervisor())
    await operator_action(env, op, inquiry, 'summary', 'A structured asker working summary.', [])
    checkpoint = InquiryStore(env['store']).get(inquiry['inquiry_id'])['working_checkpoint']
    assert checkpoint.get('context_block_id'), checkpoint
    block = env['store'].get_block(checkpoint['context_block_id'])
    operator_round = ConversationStore(env['store']).get(inquiry['operator_conversation_id'])['rounds'][0]
    accepted = env['store'].get_block(operator_round['accepted_response_id'])
    assert block['producing_invocation_id'] == accepted['producing_invocation_id']
    assert checkpoint['source_binding']['operator_round_id'] == operator_round['round_id']
