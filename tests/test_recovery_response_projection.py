"""Retained SQL/blob identities independently qualify duplicate answer exports."""
import hashlib
import json

import pytest

from lattice import LatticeStore
from lattice.contracts import AttemptState
from lattice.conversation_service import ConversationService
from test_conversation_recovery import attempt
from test_recoverable_conversations import create, admit
from test_recovery_input_projection import compiled, continuation, fake_provider, history_from_prompt


def answered(env, cs, identity, ordinal, text, *, export=None, companion=False):
    admit(env, cs, identity, ordinal)
    active = attempt(env, ConversationService(env['store']).seal(identity))
    artifacts = [{'name': 'result.md', 'media_type': 'text/markdown',
                  'content': text if export is None else export}]
    if companion:
        artifacts.append({'name': 'companion.txt', 'media_type': 'text/plain',
                          'content': f'Independent companion {ordinal}.'})
    env['store'].finish_successful_attempt(active['attempt_id'], response=text,
        artifacts=artifacts, journal_path='fixture:response-projection',
        runtime_receipt={'oracle': 'synthetic provider, native persistence'})
    return active


def retained_rows(store):
    with store._connect() as conn:
        return {table: [tuple(row) for row in conn.execute(f'SELECT * FROM {table} ORDER BY rowid')]
                for table in ('artifacts', 'conversation_checkpoints')}


@pytest.mark.oracle
def test_exported_answers_are_transmitted_once_without_changing_original_records(lattice_env):
    env = lattice_env
    store = env['store']
    cs, identity = create(env)
    expected = {}
    for ordinal in range(1, 4):
        text = f'Unique answer {ordinal}: ' + ('violet\nλ "quoted" ' * 350)
        expected[ordinal] = text
        answered(env, cs, identity, ordinal, text, companion=True)
    original = retained_rows(store)
    old = {row['invocation_id']: compiled(store, row['invocation_id'])[0]
           for round_ in cs.get(identity)['rounds'] for row in round_['executions']}
    admit(env, cs, identity, 4)
    service = ConversationService(store)
    preview = service.preview(identity)
    assert len(preview.get('artifact_projections', [])) == 3
    assert preview['history']['kind'] == 'conversation-portable-history-v3'
    sealed = service.seal(identity)
    raw, manifest = compiled(store, sealed['invocation_id'])
    history = history_from_prompt(raw)
    for round_ in history['completed_rounds']:
        assert round_['response'] == expected[round_['ordinal']]
        escaped = json.dumps(round_['response'], ensure_ascii=False)[1:-1]
        transported = json.dumps(escaped, ensure_ascii=False)[1:-1].encode()
        assert raw.count(transported) == 1
    with store._connect() as conn:
        for projection in preview['artifact_projections']:
            artifact = conn.execute('SELECT * FROM artifacts WHERE artifact_id=?',
                                    (projection['artifact_id'],)).fetchone()
            generated = json.loads(artifact['generated_json'])
            round_ = conn.execute('SELECT * FROM conversation_rounds WHERE round_id=?',
                                 (projection['source']['round_id'],)).fetchone()
            response = conn.execute('SELECT * FROM context_blocks WHERE block_id=?',
                                    (round_['accepted_response_id'],)).fetchone()
            assert projection['source']['ref'] == 'lattice:block/' + response['block_id']
            assert projection['source']['invocation_id'] == generated['producing_invocation_id'] == response['producing_invocation_id']
            assert projection['sha256'] == artifact['content_sha256'] == response['content_sha256']
            assert projection['byte_count'] == generated['byte_count'] == response['byte_count']
            assert store.blobs.get(projection['sha256']) == expected[round_['ordinal']].encode()
            view = next(a for a in history['retained_artifacts'] if a['artifact_id'] == projection['artifact_id'])
            canonical = json.dumps(view, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode()
            assert hashlib.sha256(canonical).hexdigest() == projection['projected_sha256']
        segment = next(s for s in manifest['segments'] if s['semantic_type'] == 'conversation-history')
        block = conn.execute('SELECT transformation_json FROM context_blocks WHERE block_id=?',
                             (segment['block_id'],)).fetchone()
        transformation = json.loads(block[0])
        assert transformation['kind'] == 'response-referenced-conversation-history-v1'
        assert transformation['artifact_projections'] == preview['artifact_projections']
        assert transformation['summarized'] is False
        assert {p['source']['ref'] for p in preview['artifact_projections']} <= {s['ref'] for s in transformation['sources']}
        assert {'lattice:artifact/' + p['artifact_id'] for p in preview['artifact_projections']} <= {s['ref'] for s in transformation['sources']}
    assert [a['content'] for a in history['retained_artifacts'] if 'content' in a] == [
        f'Independent companion {n}.' for n in range(1, 4)]
    assert retained_rows(store) == original
    assert all(compiled(store, invocation)[0] == value for invocation, value in old.items())
    active = attempt(env, sealed)
    store.finish_attempt(active['attempt_id'], state=AttemptState.interrupted, failure_kind='operator_interruption')
    replacement = ConversationService(LatticeStore(env['config']))
    recovered = replacement.preview(identity)
    assert recovered['history'] == preview['history']
    assert recovered['artifact_projections'] == preview['artifact_projections']


@pytest.mark.oracle
def test_omitting_an_answer_keeps_its_retained_export_readable(lattice_env):
    env = lattice_env
    cs, identity = create(env)
    for n in (1, 2):
        answered(env, cs, identity, n, f'Answer {n}.')
    admit(env, cs, identity, 3)
    service = ConversationService(env['store'])
    full = service.preview(identity)
    first = full['history']['completed_rounds'][0]
    selected = service.preview(identity, context_selection={
        'omitted_round_ids': [first['round_id']], 'reason': 'Keep the export, omit the conversational round.'})
    assert len(selected['artifact_projections']) == 1
    assert [a['content'] for a in selected['history']['retained_artifacts'] if 'content' in a] == ['Answer 1.']
    first_export = next(a for a in selected['history']['retained_artifacts'] if 'content' in a)
    omitted = service.preview(identity, context_selection={
        'omitted_artifact_ids': [first_export['artifact_id']], 'reason': 'Keep both answers, omit one export.'})
    assert len(omitted['history']['completed_rounds']) == 2
    assert first_export['artifact_id'] not in {a['artifact_id'] for a in omitted['history']['retained_artifacts']}
    assert len(omitted['artifact_projections']) == 1


@pytest.mark.oracle
@pytest.mark.parametrize('difference', ['content', 'producer', 'kind', 'name', 'media_type', 'byte_count'])
def test_only_exact_same_producer_answer_exports_are_referenced(lattice_env, monkeypatch, difference):
    env = lattice_env
    cs, identity = create(env)
    text = 'Accepted answer with a separate export.'
    active = answered(env, cs, identity, 1, text, export='Different exported evidence.' if difference == 'content' else None)
    admit(env, cs, identity, 2)
    get = env['store'].get_invocation

    def changed(invocation):
        value = get(invocation)
        if invocation == active['invocation_id'] and difference != 'content':
            artifact = value['artifacts'][0]
            generated = json.loads(artifact['generated_json'])
            if difference == 'kind':
                artifact['artifact_kind'] = 'separate-evidence'
            else:
                key, item = {'producer': ('producing_invocation_id', 'invocation_another'),
                             'name': ('name', 'separate.md'),
                             'media_type': ('media_type', 'text/plain'),
                             'byte_count': ('byte_count', 999)}[difference]
                generated[key] = item
            artifact['generated_json'] = json.dumps(generated)
        return value

    monkeypatch.setattr(env['store'], 'get_invocation', changed)
    preview = ConversationService(env['store']).preview(identity)
    assert not preview.get('artifact_projections')
    assert preview['history']['retained_artifacts'][0]['content'] == (
        'Different exported evidence.' if difference == 'content' else text)
    assert preview['history']['kind'] == 'conversation-portable-history-v1'


@pytest.mark.oracle
def test_identical_answers_keep_distinct_round_and_producer_identities(lattice_env):
    env = lattice_env
    cs, identity = create(env)
    producers = [answered(env, cs, identity, n, 'The same words from two independent executions.')['invocation_id']
                 for n in (1, 2)]
    admit(env, cs, identity, 3)
    preview = ConversationService(env['store']).preview(identity)
    projections = preview.get('artifact_projections', [])
    assert len(projections) == 2
    assert {p['source']['invocation_id'] for p in projections} == set(producers)
    assert len({p['source']['round_id'] for p in projections}) == 2
    assert len({p['artifact_id'] for p in projections}) == 2
    assert len(preview['history']['completed_rounds']) == 2
    for projection in projections:
        round_ = next(r for r in preview['history']['completed_rounds'] if r['round_id'] == projection['source']['round_id'])
        assert hashlib.sha256(round_['response'].encode()).hexdigest() == projection['sha256']


@pytest.mark.oracle
def test_answer_export_and_interrupted_input_references_compose(lattice_env, tmp_path):
    env = lattice_env
    cs, identity = create(env)
    answered(env, cs, identity, 1, 'One completed answer and its exported artifact.')
    admit(env, cs, identity, 2)
    service = ConversationService(env['store'])
    sealed = service.seal(identity)
    fake_provider(env, sealed, tmp_path)
    preview = service.preview(identity)
    assert len(preview['input_projections']) == len(preview['artifact_projections']) == 1
    assert preview['history']['kind'] == 'conversation-portable-history-v3'
    recovered = service.seal(identity, continuation=continuation(preview, 'compose-two-content-references'))
    raw, manifest = compiled(env['store'], recovered['invocation_id'])
    assert history_from_prompt(raw) == preview['history']
    segment = next(s for s in manifest['segments'] if s['semantic_type'] == 'conversation-history')
    block = env['store'].get_block(segment['block_id'])
    transform = json.loads(block['transformation_json'])
    assert transform['input_projections'] == preview['input_projections']
    assert transform['artifact_projections'] == preview['artifact_projections']
