"""Real SDK protocol calls with an independent HTTP receipt boundary."""
import json

import httpx
import pytest
from mcp import Client

from lattice.inquiry_mcp import build_server


@pytest.mark.contract
@pytest.mark.parametrize('endpoint', ['https://example.com', 'http://example.com', 'http://user:secret@127.0.0.1:9010', 'http://127.0.0.1:9010/other'])
def test_mcp_refuses_credential_egress_or_changed_endpoint(endpoint):
    with pytest.raises(ValueError):
        build_server(endpoint, 'scoped-capability')


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_sdk_tools_hide_authority_and_forward_exact_operation_receipts():
    seen = []

    async def receive(request):
        assert str(request.url) == 'http://127.0.0.1:9010/api/v1/inquiry-gateway'
        assert request.headers['authorization'] == 'Bearer scoped-capability'
        body = json.loads(request.content)
        seen.append(body)
        return httpx.Response(200, json={'receipt': 'exact-'+body['request_id'], 'received': body})

    server = build_server('http://127.0.0.1:9010', 'scoped-capability', transport=httpx.MockTransport(receive))
    async with Client(server) as client:
        tools = (await client.list_tools()).tools
        assert {tool.name for tool in tools} == {'assignment', 'conversation_read', 'observations_read', 'diagnostics', 'act'}
        for tool in tools:
            fields = tool.input_schema.get('properties', {})
            assert not {'ctx', 'capability', 'endpoint', 'inquiry_id', 'conversation_id'} & fields.keys()
        read = await client.call_tool('observations_read', {'after': 17, 'offset': 900, 'characters': 100})
        assert not read.is_error
        assert seen[-1]['action']['operation'] == 'observations'
        assert (seen[-1]['action']['after'], seen[-1]['action']['offset'], seen[-1]['action']['characters']) == (17, 900, 100)
        acted = await client.call_tool('act', {'expected_revision': 4,
            'action': {'operation': 'send', 'content': 'Challenge the amber assumption.', 'rationale': 'Resolve a substantive uncertainty.'}})
        assert not acted.is_error
        assert seen[-1]['expected_respondent_revision'] == 4
        assert seen[-1]['action']['content'] == 'Challenge the amber assumption.'
        assert seen[0]['request_id'] != seen[1]['request_id']
        coordinated = await client.call_tool('act', {'expected_revision': 19,
            'action': {'operation': 'member_direct', 'member': 'approved-key',
                'expected_member_cursor': 42, 'content': 'Challenge its timing assumption.',
                'rationale': 'Direction through the assigned asker.'}})
        assert not coordinated.is_error
        assert seen[-1]['expected_respondent_revision'] == 19
        assert seen[-1]['action']['member'] == 'approved-key'
        assert seen[-1]['action']['expected_member_cursor'] == 42
        context = await client.call_tool('act', {'expected_revision': 4,
            'action': {'operation': 'context', 'content': 'manifest', 'after': 17,
                'offset': 80, 'characters': 100, 'rationale': 'Inspect retained context.'}})
        assert not context.is_error
        assert seen[-1]['action']['operation'] == 'context' and seen[-1]['action']['content'] == 'manifest'
        assert (seen[-1]['action']['after'], seen[-1]['action']['offset'], seen[-1]['action']['characters']) == (17, 80, 100)


@pytest.mark.contract
@pytest.mark.asyncio
async def test_mcp_failure_is_visible_instead_of_empty_success():
    server = build_server('http://127.0.0.1:9010', 'scoped-capability', transport=httpx.MockTransport(
        lambda request: httpx.Response(409, json={'detail': 'respondent revision changed'})))
    async with Client(server) as client:
        result = await client.call_tool('diagnostics')
        assert result.is_error
        assert 'respondent revision changed' in str(result.content)


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_stdio_entry_point_uses_only_the_supplied_scoped_capability():
    import asyncio
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from pathlib import Path
    import sys
    import threading
    from mcp import StdioServerParameters
    from lattice.inquiry_mcp import CAPABILITY_ENV
    seen = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers['content-length'])))
            seen.append((self.path, self.headers['authorization'], body))
            content = json.dumps({'assignment': 'one planted consultation', 'request_id': body['request_id']}).encode()
            self.send_response(200)
            self.send_header('content-type', 'application/json')
            self.send_header('content-length', str(len(content)))
            self.end_headers()
            self.wfile.write(content)

        def log_message(self, *_args):
            pass  # This synthetic receipt is asserted below, not a service log.

    http = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=http.serve_forever, daemon=True)
    thread.start()
    parameters = StdioServerParameters(command=sys.executable,
        args=['-m', 'lattice.inquiry_mcp', '--endpoint', f'http://127.0.0.1:{http.server_port}'],
        env={CAPABILITY_ENV: 'stdio-scoped-capability', 'PYTHONPATH': str(Path(__file__).parents[1])})
    try:
        async with Client(parameters, read_timeout_seconds=20) as client:
            result = await client.call_tool('assignment')
            assert not result.is_error
            assert 'one planted consultation' in str(result.content)
    finally:
        await asyncio.to_thread(http.shutdown)
        http.server_close()
        thread.join(timeout=2)
    assert len(seen) == 1
    assert seen[0][:2] == ('/api/v1/inquiry-gateway', 'Bearer stdio-scoped-capability')
    assert seen[0][2]['action'] is None
