"""Real SDK protocol calls against an independent HTTP receipt boundary."""
import json

import httpx
import pytest
from mcp import Client

from lattice.operator_mcp import build_server

TOKEN = 'operator-token-0123456789abcdef0123456789abcdef'
READ_TOOLS = {'health', 'routes', 'projects', 'project_invocations', 'invocation', 'invocation_text',
    'conversations', 'conversation', 'blob_text', 'api_get'}
WRITE_TOOLS = {'conversation_act', 'cancel_attempt', 'api_post'}


def recording(responder):
    seen = []

    async def receive(request):
        seen.append(request)
        return responder(request)

    return seen, httpx.MockTransport(receive)


@pytest.mark.contract
@pytest.mark.parametrize('endpoint', ['http://example.com', 'http://user:secret@127.0.0.1:9010',
    'http://127.0.0.1:9010/other', 'http://192.168.1.20:9010', 'ftp://127.0.0.1:9010'])
def test_refuses_token_egress_in_plaintext_or_to_an_ambiguous_target(endpoint):
    with pytest.raises(ValueError):
        build_server(endpoint, TOKEN)


@pytest.mark.contract
@pytest.mark.parametrize('endpoint', ['http://127.0.0.1:9010', 'http://100.97.220.50:9010',
    'http://axis-cloud.tail6dd320.ts.net:9010', 'https://lattice.example.com'])
def test_admits_loopback_tailnet_and_tls_targets(endpoint):
    build_server(endpoint, TOKEN)


@pytest.mark.contract
@pytest.mark.parametrize('token', ['', 'two words'])
def test_refuses_missing_or_malformed_token(token):
    with pytest.raises(ValueError):
        build_server('http://127.0.0.1:9010', token)


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_read_and_write_tools_are_separable_and_hide_authority():
    seen, transport = recording(lambda request: httpx.Response(200, json={'ok': True}))
    server = build_server('http://100.97.220.50:9010', TOKEN, host_header='127.0.0.1:9010', transport=transport)
    async with Client(server) as client:
        tools = {tool.name: tool for tool in (await client.list_tools()).tools}
        assert set(tools) == READ_TOOLS | WRITE_TOOLS
        for name, tool in tools.items():
            assert tool.annotations.read_only_hint is (name in READ_TOOLS)
            fields = tool.input_schema.get('properties', {})
            assert not {'token', 'base_url', 'host_header', 'authorization'} & fields.keys()
        for name in sorted(READ_TOOLS - {'invocation_text', 'blob_text'}):
            arguments = {'project_invocations': {'project_id': 'p'}, 'invocation': {'invocation_id': 'i'},
                'conversations': {'project_id': 'p'}, 'conversation': {'conversation_id': 'c'},
                'api_get': {'path': '/api/v1/runs'}}.get(name, {})
            result = await client.call_tool(name, arguments)
            assert not result.is_error, (name, result.content)
            assert TOKEN not in str(result.content)
        assert {request.method for request in seen} == {'GET'}
        for request in seen:
            assert request.headers['authorization'] == 'Bearer ' + TOKEN
            assert request.headers['host'] == '127.0.0.1:9010'
            assert request.url.host == '100.97.220.50'
        seen.clear()
        acted = await client.call_tool('conversation_act', {'conversation_id': 'conv/1', 'action': 'steer',
            'request': {'content': 'Preserve the north star.', 'idempotency_key': 'k1', 'expected_revision': 4}})
        assert not acted.is_error
        assert (seen[-1].method, seen[-1].url.raw_path) == ('POST', b'/api/v1/conversations/conv%2F1/steer')
        assert json.loads(seen[-1].content) == {'content': 'Preserve the north star.', 'idempotency_key': 'k1', 'expected_revision': 4}
        assert not (await client.call_tool('cancel_attempt', {'attempt_id': 'attempt_1'})).is_error
        assert (seen[-1].method, seen[-1].url.path) == ('POST', '/api/v1/attempts/attempt_1/cancel')
        assert not (await client.call_tool('api_post', {'path': '/api/v1/executions', 'body': {'a': 1}})).is_error
        assert (seen[-1].method, seen[-1].url.path, json.loads(seen[-1].content)) == ('POST', '/api/v1/executions', {'a': 1})


@pytest.mark.contract
@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['/health', 'api/v1/runs', '/api/v1/runs?limit=1', '/api/v1/../session', '/api//v1',
    '/api/session', '/api/session/bootstrap', '/api/v1/runs/r1/events/stream', 'http://evil.example/api/v1', '/api/v1/a b'])
async def test_generic_tools_refuse_paths_outside_the_literal_api(path):
    seen, transport = recording(lambda request: httpx.Response(200, json={}))
    server = build_server('http://127.0.0.1:9010', TOKEN, transport=transport)
    async with Client(server) as client:
        assert (await client.call_tool('api_get', {'path': path})).is_error
        assert (await client.call_tool('api_post', {'path': path, 'body': {}})).is_error
    assert seen == []


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_paging_reproduces_the_exact_result_and_never_truncates_silently():
    value = {'items': [{'n': index, 'text': 'é' * 40} for index in range(200)]}
    _seen, transport = recording(lambda request: httpx.Response(200, json=value))
    server = build_server('http://127.0.0.1:9010', TOKEN, transport=transport)
    async with Client(server) as client:
        whole = await client.call_tool('api_get', {'path': '/api/v1/runs', 'characters': 48000})
        assert whole.structured_content == {'result': value}
        text, offset, pages = '', 0, 0
        while offset is not None:
            page = (await client.call_tool('api_get', {'path': '/api/v1/runs', 'offset': offset, 'characters': 1000})).structured_content
            assert page['paged'] is True and page['offset'] == offset and len(page['text']) <= 1000
            text, offset, pages = text + page['text'], page['next_offset'], pages + 1
        assert pages > 1 and len(text) == page['total_characters']
        assert json.loads(text) == value
        assert (await client.call_tool('api_get', {'path': '/api/v1/runs', 'offset': 10**7})).is_error
        assert (await client.call_tool('api_get', {'path': '/api/v1/runs', 'offset': -1})).is_error


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_invocation_summary_names_what_it_omits_and_text_pages_exactly():
    record = {'invocation_id': 'invocation_x', 'state': 'succeeded', 'route': {'model': 'm'}, 'compiled_prompt': 'P' * 5000,
        'manifest': {'large': 'M' * 9000}, 'attempts': [{'attempt_id': 'a1', 'state': 'succeeded', 'journal_path': '/private'}],
        'artifacts': [{'artifact_id': 'art', 'artifact_kind': 'provider-output', 'generated_json': '{}'}],
        'output_block': {'content': 'R' * 4000, 'content_sha256': 'abc'}}
    _seen, transport = recording(lambda request: httpx.Response(200, json=record))
    server = build_server('http://127.0.0.1:9010', TOKEN, transport=transport)
    async with Client(server) as client:
        summary = (await client.call_tool('invocation', {'invocation_id': 'invocation_x'})).structured_content['result']
        assert summary['state'] == 'succeeded' and summary['route'] == {'model': 'm'}
        assert summary['prompt'] == {'characters': 5000}
        assert summary['output'] == {'characters': 4000, 'content_sha256': 'abc', 'preview': 'R' * 1500}
        assert summary['attempts'] == [{'attempt_id': 'a1', 'attempt_number': None, 'state': 'succeeded', 'started_at': None,
            'completed_at': None, 'failure_kind': None, 'error_text': None}]
        assert summary['omitted_fields'] == ['manifest']
        full = (await client.call_tool('invocation', {'invocation_id': 'invocation_x', 'view': 'full', 'characters': 48000})).structured_content
        assert full == {'result': record}
        first = (await client.call_tool('invocation_text', {'invocation_id': 'invocation_x', 'characters': 2500})).structured_content
        rest = (await client.call_tool('invocation_text', {'invocation_id': 'invocation_x', 'offset': first['next_offset']})).structured_content
        assert first['text'] + rest['text'] == 'R' * 4000 and rest['next_offset'] is None
        prompt = (await client.call_tool('invocation_text', {'invocation_id': 'invocation_x', 'part': 'prompt'})).structured_content
        assert prompt['text'] == 'P' * 5000


@pytest.mark.contract
@pytest.mark.asyncio
async def test_missing_text_and_binary_blobs_are_reported_not_invented():
    def respond(request):
        if request.url.path.startswith('/api/v1/blobs/'):
            return httpx.Response(200, content=b'caf\xc3\xa9 \xff\xfe', headers={'content-type': 'application/octet-stream'})
        return httpx.Response(200, json={'state': 'running', 'output_block': None})

    _seen, transport = recording(respond)
    server = build_server('http://127.0.0.1:9010', TOKEN, transport=transport)
    async with Client(server) as client:
        missing = await client.call_tool('invocation_text', {'invocation_id': 'i'})
        assert missing.is_error and 'running' in str(missing.content)
        blob = (await client.call_tool('blob_text', {'content_sha256': 'a' * 64})).structured_content
        assert blob['byte_count'] == len(b'caf\xc3\xa9 \xff\xfe') == 8 and blob['replaced_characters'] == 2 and blob['text'].startswith('café ')


@pytest.mark.contract
@pytest.mark.asyncio
async def test_failures_are_visible_instead_of_empty_success():
    _seen, refused = recording(lambda request: httpx.Response(404, json={'detail': 'not found: invocation_x'}))
    async with Client(build_server('http://127.0.0.1:9010', TOKEN, transport=refused)) as client:
        result = await client.call_tool('invocation', {'invocation_id': 'invocation_x'})
        assert result.is_error and '404' in str(result.content) and 'not found: invocation_x' in str(result.content)

    def unreachable(request):
        raise httpx.ConnectError('connection refused', request=request)

    async with Client(build_server('http://127.0.0.1:9010', TOKEN, transport=httpx.MockTransport(unreachable))) as client:
        result = await client.call_tool('health')
        assert result.is_error and 'unreachable' in str(result.content) and TOKEN not in str(result.content)
    _seen, html = recording(lambda request: httpx.Response(200, text='<html>cockpit</html>'))
    async with Client(build_server('http://127.0.0.1:9010', TOKEN, transport=html)) as client:
        result = await client.call_tool('api_get', {'path': '/api/v1/nope'})
        assert result.is_error and 'not JSON' in str(result.content)


@pytest.mark.oracle
@pytest.mark.asyncio
@pytest.mark.parametrize('source', ['file', 'command'])
async def test_stdio_entry_point_sends_the_configured_token_and_host(tmp_path, source):
    import asyncio
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from pathlib import Path
    import sys
    import threading
    from mcp import StdioServerParameters
    seen = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            seen.append((self.path, self.headers['authorization'], self.headers['host']))
            content = json.dumps({'status': 'ok', 'service': 'planted'}).encode()
            self.send_response(200)
            self.send_header('content-type', 'application/json')
            self.send_header('content-length', str(len(content)))
            self.end_headers()
            self.wfile.write(content)

        def log_message(self, *_args):
            pass  # The synthetic receipt is asserted below, not a service log.

    http = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=http.serve_forever, daemon=True)
    thread.start()
    token_file = tmp_path / 'operator-token'
    token_file.write_text(TOKEN + '\n', encoding='utf-8')
    token_args = ['--token-file', str(token_file)] if source == 'file' else ['--token-command', f'/bin/cat {token_file}']
    parameters = StdioServerParameters(command=sys.executable,
        args=['-m', 'lattice.operator_mcp', '--base-url', f'http://127.0.0.1:{http.server_port}',
            '--host-header', '127.0.0.1:9010', *token_args],
        env={'PYTHONPATH': str(Path(__file__).parents[1])})
    try:
        async with Client(parameters, read_timeout_seconds=20) as client:
            result = await client.call_tool('health')
            assert not result.is_error
            assert 'planted' in str(result.content) and TOKEN not in str(result.content)
    finally:
        await asyncio.to_thread(http.shutdown)
        http.server_close()
        thread.join(timeout=2)
    assert seen == [('/api/health', 'Bearer ' + TOKEN, '127.0.0.1:9010')]
