"""Conversation observation work must not scale with unrelated global history."""
from contextlib import contextmanager
import hashlib
import json
import time

import pytest

from lattice.contracts import DirectActorBinding, DraftCreate
from lattice.conversation_contracts import ConversationCreate, ConversationSend
from lattice.conversations import ConversationStore


@pytest.mark.oracle
@pytest.mark.parametrize('unrelated_count', [0, 12000])
def test_conversation_read_seeks_its_creation_in_the_conversation_namespace(
        lattice_env, monkeypatch, unrelated_count):
    store = lattice_env['store']
    project = lattice_env['project']['project_id']
    identity = 'conversation_creation_seek_fixture'
    monkeypatch.setattr('lattice.conversations.opaque_id', lambda _prefix: identity)
    with store.transaction() as conn:
        for i in range(unrelated_count):
            store._event(conn, project_id=project, event_type='conversation.created',
                subject_type='conversation', subject_id=f'unrelated-conversation-{i}', payload={})
        # A creation-like event in another namespace cannot supply this
        # conversation's role binding, even when the textual identifier matches.
        store._event(conn, project_id=project, event_type='conversation.created',
            subject_type='artifact', subject_id=identity,
            payload={'role_session_id': 'foreign-role'})
    conversations = ConversationStore(store)
    conversations.create(ConversationCreate(project_id=project, title='Creation seek',
        owning_task_ref='task:creation-seek', route=lattice_env['route'],
        idempotency_key='creation-seek'))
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
    result = conversations.get(identity, limit=1)
    assert result['conversation_id'] == identity
    assert result['title'] == 'Creation seek'
    assert 'role_session_id' not in result
    assert result['rounds'] == []
    assert result['pending'] is None


@pytest.mark.oracle
def test_observation_pages_seek_owned_subjects_from_an_old_cursor(lattice_env, monkeypatch):
    store = lattice_env['store']
    project = lattice_env['project']['project_id']
    payload = '{"noise":true}'
    digest = hashlib.sha256(payload.encode()).hexdigest()
    with store.transaction() as conn:
        conn.executemany('''INSERT INTO events(event_id,project_id,event_type,subject_type,
            subject_id,payload_json,payload_sha256,occurred_at) VALUES(?,?,?,?,?,?,?,?)''',
            ((f'unrelated-event-{i}', project, 'diagnostic.noise', 'diagnostic',
              f'unrelated-subject-{i}', payload, digest, '20261117T000000') for i in range(12000)))
    conversations = ConversationStore(store)
    identity = conversations.create(ConversationCreate(project_id=project,
        title='Late conversation', owning_task_ref='task:observation-seek',
        route=lattice_env['route'], idempotency_key='observation-seek-create'))['conversation_id']
    admitted = conversations.send(identity, ConversationSend(prompt='one retained round',
        expected_revision=1, idempotency_key='observation-seek-send'))
    draft = store.create_draft(DraftCreate(project_id=project, actor_binding=DirectActorBinding(),
        prompt='one retained round', route=lattice_env['route']))
    invocation = lattice_env['lattice'].seal(draft['draft_id'])
    conversations.bind_execution(admitted['round_id'], invocation['invocation_id'], {'mode': 'fresh'})
    attempt = store.create_attempt(invocation['invocation_id'], 'observation-seek-execute',
        'fixture-boot', int(time.time()) + 100)
    store.mark_attempt_running(attempt['attempt_id'])
    with store.transaction() as conn:
        store._event(conn, project_id=project, event_type='attempt.fixture-observation',
            subject_type='attempt', subject_id=attempt['attempt_id'], payload={'retained': True})
        # An identifier in a different subject namespace conveys no membership.
        store._event(conn, project_id=project, event_type='artifact.fixture-noise',
            subject_type='artifact', subject_id=identity, payload={'foreign': True})
    with store._connect() as conn:
        rows = [dict(r) for r in conn.execute('SELECT * FROM events ORDER BY seq')]
    expected = [dict(seq=r['seq'], event_type=r['event_type'], subject_id=r['subject_id'],
        payload=json.loads(r['payload_json'])) for r in rows
        if (r['subject_type'], r['subject_id']) in {
            ('conversation', identity), ('attempt', attempt['attempt_id'])}]

    original = store._connect
    @contextmanager
    def bounded_connection():
        with original() as conn:
            callbacks = 0
            def progress():
                nonlocal callbacks
                callbacks += 1
                # A deterministic instruction allowance detects global scans;
                # this is not a wall-clock or whole-history latency guarantee.
                return int(callbacks > 300)
            conn.set_progress_handler(progress, 100)
            yield conn
    monkeypatch.setattr(store, '_connect', bounded_connection)
    cursor = 0
    observed = []
    while True:
        page = conversations.observations(identity, after=cursor, limit=2)
        observed.extend(page['items'])
        assert page['cursor'] > cursor
        cursor = page['cursor']
        if not page['has_more']:
            break
    assert observed == expected
    assert any(r['event_type'] == 'attempt.fixture-observation' for r in observed)
    assert conversations.observations(identity, after=cursor, limit=2) == {
        'items': [], 'has_more': False, 'cursor': cursor}
