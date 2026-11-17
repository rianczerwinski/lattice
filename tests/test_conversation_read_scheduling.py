"""Slow retained-history reads must leave the supervision event loop runnable."""
import asyncio

import pytest
from fastapi.testclient import TestClient

from lattice.conversation_contracts import ConversationCreate
from lattice.conversations import ConversationStore
from lattice.inquiries import InquiryOperator
from lattice.security import ensure_cli_token
from lattice.server import create_app


def outside_event_loop():
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return
    raise AssertionError('History I/O is blocking the service event loop')


@pytest.mark.oracle
@pytest.mark.parametrize('method', ['list', 'get', 'observations'])
def test_public_history_read_runs_outside_service_loop(lattice_env, monkeypatch, method):
    project = lattice_env['project']['project_id']
    identity = ConversationStore(lattice_env['store']).create(ConversationCreate(
        project_id=project, title='History scheduling', owning_task_ref='task:history-scheduling',
        route=lattice_env['route'], idempotency_key='history-scheduling-create'))['conversation_id']
    app = create_app(lattice_env['config'])
    token = ensure_cli_token(lattice_env['config'].operator_token)
    with TestClient(app, base_url='http://127.0.0.1:9010',
                    headers={'Authorization': 'Bearer ' + token}) as client:
        original = getattr(ConversationStore, method)
        called = []
        def read(self, *args, **kwargs):
            outside_event_loop()
            called.append(True)
            return original(self, *args, **kwargs)
        monkeypatch.setattr(ConversationStore, method, read)
        url = '/api/v1/conversations'
        params = {'project_id': project} if method == 'list' else {}
        if method != 'list':
            url += '/' + identity
        if method == 'observations':
            url += '/observations'
        response = client.get(url, params=params)
        assert response.status_code == 200, response.text
        assert called


@pytest.mark.oracle
@pytest.mark.asyncio
@pytest.mark.parametrize('operation,method', [
    ('read', 'view'), ('observations', 'observations'), ('diagnostics', 'diagnostics')])
async def test_operator_history_read_yields_service_loop(lattice_env, monkeypatch, operation, method):
    operator = InquiryOperator(lattice_env['store'], None)
    monkeypatch.setattr(operator.inquiries, 'get', lambda _iid: {'state': 'active'})
    receipts = []
    monkeypatch.setattr(operator.inquiries, 'append', lambda _iid, _kind, payload, _key: receipts.append(payload))
    def read(*args, **kwargs):
        outside_event_loop()
        return {'retained': 'original scoped history'}
    monkeypatch.setattr(operator.inquiries, method, read)
    await operator._act('fixture-inquiry', {'respondent_conversation_id': 'fixture-conversation'},
        {'key': 'fixture-read', 'operator_round_id': 'fixture-round', 'respondent_revision': 1,
         'action': {'operation': operation, 'rationale': 'Read retained evidence.'}})
    assert receipts == [{'key': 'fixture-read', 'result': {'retained': 'original scoped history'}}]
