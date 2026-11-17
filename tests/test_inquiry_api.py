"""The normal service runs the whole asker/respondent loop without its caller."""
import asyncio
import json

import pytest
from fastapi.testclient import TestClient

from lattice.execution.checkpoint import bind_request
from lattice.execution.journal import create_run_journal
from lattice.execution.provider_evidence import channel_declarations
from lattice.security import ensure_cli_token
from lattice.server import create_app


@pytest.mark.oracle
def test_authenticated_service_owns_and_completes_inquiry(lattice_env, monkeypatch):
    env = lattice_env
    actions = []

    def provider(adapter, **kwargs):
        operator = 'payload' in kwargs['schema'].get('properties', {})
        number = sum(item['operator'] for item in actions)
        actions.append({'operator': operator, 'prompt': kwargs['prompt']})
        journal = create_run_journal('codex', subject=kwargs['subject'], model='oracle', effort='high',
            timeout=10, runs_dir=kwargs['runs_dir'])
        bind_request(journal, prompt=kwargs['prompt'], response_format='json-schema', resume_strategy='codex',
            metadata={'evidence_channels': channel_declarations(journal.root, 'openai', {}, has_input=False)})
        kwargs['on_journal'](journal.root)
        if operator:
            operation, content = ('send', 'One source-grounded question.') if number == 0 else ('finish', 'The respondent established cobalt.')
            return {'payload': {'operation': operation, 'content': content, 'rationale': 'fixture decision'}}, journal.root
        return {'content': 'Cobalt, established from the bounded source.'}, journal.root

    monkeypatch.setattr('lattice.supervisor.invoke_subscription', provider)
    app = create_app(env['config'])
    headers = {'Authorization': 'Bearer ' + ensure_cli_token(env['config'].operator_token)}
    with TestClient(app, base_url='http://127.0.0.1:9010') as client:
        assert client.get('/api/v1/inquiries').status_code == 403
        target = client.post('/api/v1/conversations', headers=headers, json={
            'project_id': env['project']['project_id'], 'title': 'API respondent', 'owning_task_ref': 'task:api-inquiry',
            'route': env['route'].model_dump(mode='json'), 'idempotency_key': 'api-respondent-create'}).json()
        request = {'project_id': env['project']['project_id'], 'owning_task_ref': 'task:api-inquiry',
            'assignment': 'Ask the respondent for its grounded result and report it.',
            'authorization': 'Explicit owner grant for this bounded model conversation.',
            'respondent_conversation_id': target['conversation_id'], 'operator_route': env['route'].model_dump(mode='json'),
            'idempotency_key': 'api-inquiry-create'}
        started = client.post('/api/v1/inquiries', headers=headers, json=request)
        assert started.status_code == 200, started.text
        iid = started.json()['inquiry_id']
        assert client.post('/api/v1/inquiries', headers=headers, json=request).json()['inquiry_id'] == iid

        async def settle():
            await asyncio.wait_for(asyncio.shield(app.state.supervisor.inquiries._task), timeout=20)

        client.portal.call(settle)
        completed = client.get('/api/v1/inquiries/' + iid, headers=headers).json()
        assert completed['state'] == 'completed', completed
        assert completed['report'] == 'The respondent established cobalt.'
        assert [a['operator'] for a in actions] == [True, False, True]
        assert 'Cobalt, established' in actions[-1]['prompt']
