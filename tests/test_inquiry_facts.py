"""Asker inspection uses retained provider records, bounded and conversation scoped."""
import asyncio
import json

import pytest

from lattice.conversations import ConversationStore
from lattice.inquiries import InquiryOperator, InquiryStore
from lattice.inquiry_contracts import InquiryAction, InquiryCreate
from lattice.inquiry_gateway import InquiryGateway, InquiryGatewayRequest
from lattice.observations import ObservationStore
from lattice.store import LatticeConflict
from test_inquiries import NoProviderSupervisor, setup_inquiry
from test_inquiry_native import actor
from test_muse_observations import prepared, frame, wire


def owned(env, tmp_path, *, opaque=False):
    aid, journal = prepared(env, tmp_path, opaque=opaque)
    with env['store']._connect() as conn:
        cid = conn.execute('SELECT r.conversation_id FROM attempts a '
            'JOIN conversation_executions x USING(invocation_id) '
            'JOIN conversation_rounds r USING(round_id) WHERE a.attempt_id=?', (aid,)).fetchone()[0]
    inquiry = InquiryStore(env['store']).create(InquiryCreate(project_id=env['project']['project_id'],
        owning_task_ref='task:parent', assignment='Inspect this respondent only.',
        authorization='Synthetic local evidence; no external calls.',
        respondent_conversation_id=cid, idempotency_key='facts-inquiry'))
    return inquiry, aid, journal


def append(env, aid, journal, message, *, index=True):
    raw = wire(message)
    with journal.stdout.open('ab') as handle:
        handle.write(raw)
    ObservationStore(env['store']).append(aid, 'stdout', raw, index=index)
    return raw


@pytest.mark.oracle
def test_facts_page_exact_unicode_records_with_one_budget_and_raw_binding(lattice_env, tmp_path):
    env = lattice_env
    inquiry, aid, journal = owned(env, tmp_path)
    expected = [frame('tool.result', text='π🙂' * 300), frame('run.model.configured')]
    raw = [append(env, aid, journal, item) for item in expected]
    # Another actor's output must never enter this respondent's evidence view.
    gateway, scope = asyncio.run(actor(env, inquiry, InquiryOperator(env['store'], NoProviderSupervisor())))
    ObservationStore(env['store']).append(scope[2], 'stdout', wire(frame('tool.result', text='FOREIGN')))
    records = InquiryStore(env['store'])
    received, sources = {}, {}
    after = offset = 0
    for _ in range(30):
        page = records.observations(inquiry['inquiry_id'], kind='facts', after=after,
            offset=offset, characters=137, limit=2)
        assert page['latest_index']['state'] == 'complete'
        assert page['latest_index']['attempt_id'] == aid
        assert page['counts']['text_characters'] <= 137
        assert page['counts']['text_characters'] == sum(len(i['content']) for i in page['items'])
        for item in page['items']:
            assert item['attempt_id'] == aid and item['classification'] == 'known'
            key = item['event_cursor']
            assert item['text_offset'] == len(received.get(key, ''))
            received[key] = received.get(key, '') + item['content']
            sources[key] = env['store'].blobs.get(item['raw_sha256'])
            assert item['raw_source_ref'] == 'lattice:blob/' + item['raw_sha256']
        if not page['has_more']:
            break
        assert (page['cursor'], page['next_offset']) > (after, offset)
        after, offset = page['cursor'], page['next_offset']
    else:
        pytest.fail('facts pagination did not terminate')
    assert list(sources.values()) == raw
    decoded = [json.loads(text)[0] for text in received.values()]
    assert [r['kind'] for r in decoded] == ['tool-result', 'model']
    assert decoded[0]['result'] == 'π🙂' * 300
    assert all('FOREIGN' not in text for text in received.values())


@pytest.mark.oracle
@pytest.mark.parametrize('opaque', [False, True])
def test_not_indexed_or_pending_does_not_claim_zero_activity(lattice_env, tmp_path, opaque):
    env = lattice_env
    inquiry, aid, journal = owned(env, tmp_path, opaque=opaque)
    raw = append(env, aid, journal, frame('tool.result'), index=False)
    page = InquiryStore(env['store']).observations(inquiry['inquiry_id'], kind='facts')
    assert page['items'] == [] and page['state'] == ('not-indexed' if opaque else 'pending')
    assert page['latest_index']['admitted_bytes'] == len(raw)
    assert page['latest_index']['indexed_bytes'] == 0


@pytest.mark.oracle
def test_unknown_native_record_is_explicit_and_retains_original_source(lattice_env, tmp_path):
    env = lattice_env
    inquiry, aid, journal = owned(env, tmp_path)
    raw = append(env, aid, journal, frame('tool.result', future_effect='unknown'))
    page = InquiryStore(env['store']).observations(inquiry['inquiry_id'], kind='facts')
    item = page['items'][0]
    assert item['classification'] == 'unclassified' and item['fact_count'] == 0
    assert json.loads(item['content']) == []
    assert env['store'].blobs.get(item['raw_sha256']) == raw


@pytest.mark.contract
def test_no_attempt_and_invalid_view_are_distinct(lattice_env):
    inquiry, _ = setup_inquiry(lattice_env)
    records = InquiryStore(lattice_env['store'])
    page = records.observations(inquiry['inquiry_id'], kind='facts')
    assert page['state'] == 'no-attempt' and page['latest_index'] is None and page['items'] == []
    with pytest.raises(LatticeConflict, match='raw or facts'):
        records.observations(inquiry['inquiry_id'], kind='arbitrary-file')


@pytest.mark.oracle
def test_gateway_facts_read_is_observational_and_replays_retained_receipt(lattice_env, tmp_path):
    env = lattice_env
    inquiry, aid, journal = owned(env, tmp_path)
    gateway, scope = asyncio.run(actor(env, inquiry, InquiryOperator(env['store'], NoProviderSupervisor())))
    append(env, aid, journal, frame('tool.result'))
    cid = inquiry['respondent_conversation_id']
    revision = ConversationStore(env['store']).get(cid)['revision']
    request = InquiryGatewayRequest(request_id='facts-read', action=InquiryAction(
        operation='observations', content='facts', rationale='Inspect retained provider facts.'))
    result = asyncio.run(gateway.invoke(scope, request))
    assert result.get('ok') is not False and result['items'][0]['fact_count'] == 1
    assert ConversationStore(env['store']).get(cid)['revision'] == revision
    append(env, aid, journal, frame('run.model.configured'))
    replacement = InquiryGateway(env['store'], NoProviderSupervisor())
    assert asyncio.run(replacement.invoke(scope, request)) == result


@pytest.mark.oracle
def test_missing_fact_source_is_a_visible_gateway_failure(lattice_env, tmp_path, monkeypatch):
    env = lattice_env
    inquiry, aid, journal = owned(env, tmp_path)
    gateway, scope = asyncio.run(actor(env, inquiry, InquiryOperator(env['store'], NoProviderSupervisor())))
    append(env, aid, journal, frame('tool.result'))
    digest = InquiryStore(env['store']).observations(inquiry['inquiry_id'], kind='facts')['items'][0]['raw_sha256']
    actual = env['store'].blobs.get
    def missing(selected):
        if selected == digest:
            raise OSError('planted missing provider evidence')
        return actual(selected)
    monkeypatch.setattr(env['store'].blobs, 'get', missing)
    result = asyncio.run(gateway.invoke(scope, InquiryGatewayRequest(request_id='missing-facts',
        action=InquiryAction(operation='observations', content='facts', rationale='Inspect evidence.'))))
    assert result['ok'] is False and 'planted missing provider evidence' in result['error']
    assert 'items' not in result
