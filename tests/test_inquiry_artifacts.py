"""Output-file inspection through the existing scoped inquiry context action."""
import asyncio
import hashlib
import json

import pytest

from lattice.conversation_contracts import ConversationCreate, ConversationSend
from lattice.conversation_service import ConversationService
from lattice.conversations import ConversationStore
from lattice.inquiries import InquiryStore
from lattice.inquiry_contracts import InquiryAction
from lattice.inquiry_gateway import InquiryGateway, InquiryGatewayRequest
from lattice.store import LatticeConflict
from test_inquiries import NoProviderSupervisor, setup_inquiry
from test_inquiry_gateway import active_actor


def answer_with_files(env, cid, key, contents):
    store = env['store']
    conversations = ConversationStore(store)
    state = conversations.get(cid)
    conversations.send(cid, ConversationSend(expected_revision=state['revision'],
        idempotency_key=key, prompt='Return the report and its source annexes.'))
    invocation = ConversationService(store).seal(cid)['invocation_id']
    return invocation, complete_files(store, invocation, key, contents)


def complete_files(store, invocation, key, contents):
    attempt = store.create_attempt(invocation, 'artifacts:' + key, 'oracle', 2_000_000_000)
    store.mark_attempt_running(attempt['attempt_id'])
    result = store.finish_successful_attempt(attempt['attempt_id'], response='The annexes are separate files.',
        artifacts=[{'name': name, 'media_type': 'text/markdown', 'content': body}
                   for name, body in contents.items()], journal_path='oracle', runtime_receipt={'oracle': key})
    return result['artifacts']


def unrelated(env):
    cid = ConversationStore(env['store']).create(ConversationCreate(project_id=env['project']['project_id'],
        title='Unrelated respondent', owning_task_ref='task:unrelated-artifacts', route=env['route'],
        idempotency_key='unrelated-artifacts'))['conversation_id']
    return answer_with_files(env, cid, 'foreign-files', {'secret.md': 'PRIVATE_FOREIGN_ANNEX'})


@pytest.mark.oracle
def test_artifact_context_discovers_and_pages_exact_files_without_foreign_output(lattice_env):
    env = lattice_env
    inquiry, _ = setup_inquiry(env)
    cid = inquiry['respondent_conversation_id']
    expected = {'contracts.md': 'π🙂 contracts\n' * 200, 'sources.md': 'Exact source ledger\n' * 150}
    invocation, outputs = answer_with_files(env, cid, 'own-files', expected)
    second, _ = answer_with_files(env, cid, 'later-files', {'revision.md': 'The later amendment.'})
    unrelated(env)
    records = InquiryStore(env['store'])
    received, after, offset = {}, 0, 0
    for _ in range(100):
        page = records.context(inquiry['inquiry_id'], kind='artifacts', after=after,
            offset=offset, limit=2, characters=1000)
        assert sum(len(i['content']) for i in page['items']) <= 1000
        for item in page['items']:
            assert item['invocation_id'] in (invocation, second)
            previous = received.get(item['invocation_id'], '')
            assert item['text_offset'] == len(previous)
            received[item['invocation_id']] = previous + item['content']
        if not page['has_more']:
            break
        assert (page['cursor'], page['next_offset']) > (after, offset)
        after, offset = page['cursor'], page['next_offset']
    else:
        pytest.fail('output artifact pagination did not terminate')
    first = json.loads(received[invocation])
    assert first['artifact_count'] == 2 and first['invocation_id'] == invocation
    assert {a['name']: a['content'] for a in first['artifacts']} == expected
    assert {a['artifact_id'] for a in first['artifacts']} == {a['artifact_id'] for a in outputs}
    for artifact in first['artifacts']:
        assert artifact['content_sha256'] == hashlib.sha256(artifact['content'].encode()).hexdigest()
        assert artifact['byte_count'] == len(artifact['content'].encode())
        assert artifact['source_ref'] == 'lattice:artifact/' + artifact['artifact_id']
    assert 'PRIVATE_FOREIGN_ANNEX' not in ''.join(received.values())
    assert json.loads(received[second])['artifacts'][0]['content'] == 'The later amendment.'


@pytest.mark.oracle
def test_gateway_artifact_inspection_survives_replacement_without_mutation(lattice_env):
    env = lattice_env
    inquiry, scope = active_actor(env)
    cid = inquiry['respondent_conversation_id']
    own, _ = answer_with_files(env, cid, 'gateway-files', {'annex.md': 'Read this exact annex.'})
    unrelated(env)
    revision = ConversationStore(env['store']).get(cid)['revision']
    request = InquiryGatewayRequest(request_id='read-output-artifacts', action=InquiryAction(
        operation='context', content='artifacts', rationale='Inspect the separate output annex.'))
    gateway = InquiryGateway(env['store'], NoProviderSupervisor())
    result = asyncio.run(gateway.invoke(scope, request))
    assert result.get('ok') is not False
    assert result['items'][0]['invocation_id'] == own
    assert json.loads(result['items'][0]['content'])['artifacts'][0]['content'] == 'Read this exact annex.'
    assert ConversationStore(env['store']).get(cid)['revision'] == revision
    answer_with_files(env, cid, 'gateway-later-files', {'later.md': 'A separate later output.'})
    replacement = InquiryGateway(env['store'], NoProviderSupervisor())
    assert asyncio.run(replacement.invoke(scope, request)) == result


@pytest.mark.oracle
@pytest.mark.parametrize('fault', ['missing-blob', 'wrong-producer', 'missing-edge'])
def test_missing_or_misbound_artifact_is_explicit_gateway_failure(lattice_env, monkeypatch, fault):
    env = lattice_env
    inquiry, scope = active_actor(env)
    _, outputs = answer_with_files(env, inquiry['respondent_conversation_id'], 'broken-files',
        {'annex.md': 'An annex that must remain inspectable.'})
    output = outputs[0]
    if fault == 'missing-blob':
        original = env['store'].blobs.get
        def missing(digest):
            if digest == output['content_sha256']:
                raise OSError('planted missing annex blob')
            return original(digest)
        monkeypatch.setattr(env['store'].blobs, 'get', missing)
    else:
        with env['store'].transaction() as conn:
            if fault == 'wrong-producer':
                native = json.loads(output['generated_json'])
                native['producing_invocation_id'] = 'another-invocation'
                conn.execute('UPDATE artifacts SET generated_json=? WHERE artifact_id=?',
                    (json.dumps(native), output['artifact_id']))
            else:
                conn.execute("DELETE FROM edges WHERE relation='produced' AND target_type='artifact' AND target_id=?",
                    (output['artifact_id'],))
    result = asyncio.run(InquiryGateway(env['store'], NoProviderSupervisor()).invoke(scope,
        InquiryGatewayRequest(request_id='inspect-broken-annex', action=InquiryAction(
            operation='context', content='artifacts', rationale='Read the actual annex.'))))
    assert result.get('ok') is False
    assert 'artifact' in result['error'] or 'annex blob' in result['error']
    assert 'items' not in result


@pytest.mark.contract
def test_no_output_files_is_distinct_from_no_execution(lattice_env):
    inquiry, _ = setup_inquiry(lattice_env)
    records = InquiryStore(lattice_env['store'])
    empty = records.context(inquiry['inquiry_id'], kind='artifacts')
    assert empty['items'] == [] and empty['has_more'] is False
    answer_with_files(lattice_env, inquiry['respondent_conversation_id'], 'no-files', {})
    page = records.context(inquiry['inquiry_id'], kind='artifacts')
    assert len(page['items']) == 1 and page['has_more'] is False
    document = json.loads(page['items'][0]['content'])
    assert document['artifact_count'] == 0 and document['artifacts'] == []
    with pytest.raises(LatticeConflict, match='invalid inquiry context pagination'):
        records.context(inquiry['inquiry_id'], kind='artifacts', characters=24001)


@pytest.mark.oracle
def test_read_before_completion_does_not_skip_files_produced_later(lattice_env):
    env = lattice_env
    inquiry, scope = active_actor(env)
    cid = inquiry['respondent_conversation_id']
    conversations = ConversationStore(env['store'])
    conversations.send(cid, ConversationSend(expected_revision=conversations.get(cid)['revision'],
        idempotency_key='delayed-output-files', prompt='Produce a report and an annex.'))
    invocation = ConversationService(env['store']).seal(cid)['invocation_id']
    gateway = InquiryGateway(env['store'], NoProviderSupervisor())
    request = InquiryGatewayRequest(request_id='before-output-completion', action=InquiryAction(
        operation='context', content='artifacts', rationale='Inspect any completed output files.'))
    before = asyncio.run(gateway.invoke(scope, request))
    assert before['items'] == [], 'An active execution was presented as a completed empty output roster'
    assert before['pending']['state'] == 'active'
    assert before['cursor'] == 0
    complete_files(env['store'], invocation, 'delayed-output-files', {'late.md': 'Late retained file.'})
    # Replaying an observation retains that observation; a new read follows its
    # cursor and must see files committed after the first request.
    replacement = InquiryGateway(env['store'], NoProviderSupervisor())
    assert asyncio.run(replacement.invoke(scope, request)) == before
    after = asyncio.run(replacement.invoke(scope, InquiryGatewayRequest(request_id='after-output-completion',
        action=InquiryAction(operation='context', content='artifacts', after=before['cursor'],
            rationale='Inspect the newly completed respondent output.'))))
    assert after['pending'] is None
    assert after['items'][0]['invocation_id'] == invocation
    document = json.loads(after['items'][0]['content'])
    assert document['artifacts'][0]['content'] == 'Late retained file.'


@pytest.mark.oracle
def test_artifact_completion_refuses_a_foreign_execution_binding(lattice_env):
    env = lattice_env
    inquiry, _ = setup_inquiry(env)
    invocation, _ = unrelated(env)
    with env['store']._connect() as conn:
        row = conn.execute('''SELECT r.round_id,r.checkpoint_id,r.accepted_response_id
            FROM conversation_rounds r JOIN conversation_executions x USING(round_id)
            WHERE x.invocation_id=?''', (invocation,)).fetchone()
    env['store'].record_event(project_id=env['project']['project_id'],
        event_type='conversation.round-completed', subject_type='conversation',
        subject_id=inquiry['respondent_conversation_id'], payload={'round_id': row['round_id'],
            'checkpoint_id': row['checkpoint_id'], 'response_id': row['accepted_response_id']})
    with pytest.raises(LatticeConflict, match='outside this respondent'):
        InquiryStore(env['store']).context(inquiry['inquiry_id'], kind='artifacts')
