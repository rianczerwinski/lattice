"""Scoped context inspection against actual retained execution and blob rows."""
import asyncio
import hashlib

import pytest

from lattice.conversation_contracts import ConversationCreate, ConversationSend
from lattice.conversation_service import ConversationService
from lattice.conversations import ConversationStore
from lattice.inquiries import InquiryStore
from lattice.inquiry_contracts import InquiryAction
from lattice.inquiry_gateway import InquiryGateway, InquiryGatewayRequest
from lattice.store import LatticeConflict
from test_inquiries import NoProviderSupervisor, provider, setup_inquiry
from test_inquiry_gateway import active_actor


def answer(env, cid, key, prompt):
    conversations = ConversationStore(env['store'])
    state = conversations.get(cid)
    conversations.send(cid, ConversationSend(expected_revision=state['revision'], idempotency_key=key, prompt=prompt))
    sealed = ConversationService(env['store']).seal(cid)
    provider(env, cid, 'A retained synthetic answer.', [])
    return sealed['invocation_id']


def foreign(env):
    cid = ConversationStore(env['store']).create(ConversationCreate(project_id=env['project']['project_id'],
        owning_task_ref='task:other-context', title='Unrelated context', route=env['route'],
        idempotency_key='unrelated-context-conversation'))['conversation_id']
    return cid, answer(env, cid, 'unrelated-context-request', 'UNRELATED_PRIVATE_CONTEXT')


@pytest.mark.oracle
@pytest.mark.parametrize('kind', ['manifest', 'prompt'])
def test_context_pages_exact_owned_bytes_with_one_total_output_budget(lattice_env, kind):
    env = lattice_env
    inquiry, _ = setup_inquiry(env)
    cid = inquiry['respondent_conversation_id']
    own = [answer(env, cid, f'context-request-{n}', f'Owned context {n}: ' + 'π🙂' * 2500) for n in range(2)]
    _, other = foreign(env)
    records = InquiryStore(env['store'])
    expected = {}
    with env['store']._connect() as conn:
        for invocation in own:
            row = conn.execute('SELECT compiled_prompt_sha256,manifest_json FROM invocations WHERE invocation_id=?', (invocation,)).fetchone()
            expected[invocation] = env['store'].blobs.get(row[0]).decode() if kind == 'prompt' else row[1]
    received = {invocation: '' for invocation in own}
    after = offset = 0
    for _ in range(100):
        page = records.context(inquiry['inquiry_id'], kind=kind, after=after, offset=offset, limit=2, characters=4096)
        assert page['conversation_id'] == cid
        assert sum(len(item['content']) for item in page['items']) <= 4096
        assert page['counts'] == {'events_read': len(page['items']), 'text_characters': sum(len(i['content']) for i in page['items'])}
        for item in page['items']:
            assert item['invocation_id'] != other
            assert item['invocation_id'] in own
            assert item['text_offset'] == len(received[item['invocation_id']])
            received[item['invocation_id']] += item['content']
            assert item['content_sha256'] == hashlib.sha256(expected[item['invocation_id']].encode()).hexdigest()
            assert item['source_ref'] == 'lattice:invocation/' + item['invocation_id']
            assert item['content_ref'] == ('lattice:blob/' + item['content_sha256'] if kind == 'prompt' else None)
        if not page['has_more']:
            break
        assert (page['cursor'], page['next_offset']) > (after, offset)
        after, offset = page['cursor'], page['next_offset']
    else:
        pytest.fail('context pagination did not terminate')
    assert received == expected
    assert all('UNRELATED_PRIVATE_CONTEXT' not in text for text in received.values())


@pytest.mark.oracle
def test_unwired_context_binding_is_failure_instead_of_empty_success(lattice_env):
    env = lattice_env
    inquiry, _ = setup_inquiry(env)
    other_cid, other = foreign(env)
    other_round = ConversationStore(env['store']).get(other_cid)['rounds'][0]['round_id']
    env['store'].record_event(project_id=env['project']['project_id'], event_type='conversation.execution-bound',
        subject_type='conversation', subject_id=inquiry['respondent_conversation_id'],
        payload={'round_id': other_round, 'invocation_id': other})
    with pytest.raises(LatticeConflict, match='outside this respondent'):
        InquiryStore(env['store']).context(inquiry['inquiry_id'])


@pytest.mark.contract
def test_unexecuted_context_is_empty_and_invalid_selection_is_explicit(lattice_env):
    inquiry, _ = setup_inquiry(lattice_env)
    records = InquiryStore(lattice_env['store'])
    page = records.context(inquiry['inquiry_id'])
    assert page['items'] == [] and not page['has_more']
    assert page['counts'] == {'events_read': 0, 'text_characters': 0}
    with pytest.raises(LatticeConflict, match='manifest or prompt'):
        records.context(inquiry['inquiry_id'], kind='arbitrary-file')


@pytest.mark.oracle
def test_gateway_context_read_is_observational_and_replays_exact_receipt(lattice_env):
    env = lattice_env
    inquiry, scope = active_actor(env)
    cid = inquiry['respondent_conversation_id']
    own = answer(env, cid, 'gateway-context-request', 'Retain exactly this context.')
    foreign(env)
    gateway = InquiryGateway(env['store'], NoProviderSupervisor())
    request = InquiryGatewayRequest(request_id='inspect-actual-context', action=InquiryAction(
        operation='context', content='prompt', characters=24000, rationale='Inspect the selected context before deciding.'))
    revision = ConversationStore(env['store']).get(cid)['revision']
    result = asyncio.run(gateway.invoke(scope, request))
    assert result.get('ok') is not False and result['items'][0]['invocation_id'] == own
    assert len(result['items']) == 1 and not result['has_more']
    assert ConversationStore(env['store']).get(cid)['revision'] == revision
    # A new execution cannot alter a previously admitted read's receipt.
    answer(env, cid, 'later-gateway-context-request', 'Later context remains a separate execution.')
    replacement = InquiryGateway(env['store'], NoProviderSupervisor())
    assert asyncio.run(replacement.invoke(scope, request)) == result


@pytest.mark.oracle
def test_missing_context_bytes_are_a_visible_gateway_failure(lattice_env, monkeypatch):
    env = lattice_env
    inquiry, scope = active_actor(env)
    own = answer(env, inquiry['respondent_conversation_id'], 'missing-context-request', 'Inspect the actual context.')
    with env['store']._connect() as conn:
        digest = conn.execute('SELECT compiled_prompt_sha256 FROM invocations WHERE invocation_id=?', (own,)).fetchone()[0]
    actual = env['store'].blobs.get
    def missing(selected):
        if selected == digest:
            raise OSError('planted missing retained prompt')
        return actual(selected)
    monkeypatch.setattr(env['store'].blobs, 'get', missing)
    gateway = InquiryGateway(env['store'], NoProviderSupervisor())
    result = asyncio.run(gateway.invoke(scope, InquiryGatewayRequest(request_id='read-missing-context', action=InquiryAction(
        operation='context', content='prompt', rationale='Inspect the selected context.'))))
    assert result['ok'] is False and 'planted missing retained prompt' in result['error']
    assert 'items' not in result
