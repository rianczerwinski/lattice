"""Operator MCP view over one Lattice service's HTTP API.

Every tool is a named operation on the existing API; the service stays the
authority and validates each request. Read tools issue only GET and carry the
read-only hint, so a host can approve them separately from the tools that
change state. The operator token and the target address stay in process
configuration: they are never tool arguments and never appear in a result.
"""
from __future__ import annotations

import argparse
import ipaddress
import json
import shlex
import subprocess
from pathlib import Path
from typing import Any, Literal
from urllib.parse import quote, urlsplit

import httpx
from mcp.server import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations

from .http_boundary import canonical_origin


DEFAULT_CHARACTERS = 12000
MAX_CHARACTERS = 48000
# Tailscale assigns node addresses from the shared CGNAT block (RFC 6598).
# Traffic to them is already WireGuard-encrypted, so plaintext HTTP inside it
# does not expose the operator token on the path.
TAILNET_ADDRESSES = ipaddress.ip_network('100.64.0.0/10')
READ = ToolAnnotations(read_only_hint=True, destructive_hint=False, open_world_hint=False)
WRITE = ToolAnnotations(read_only_hint=False, open_world_hint=False)
SUMMARY_FIELDS = ('invocation_id', 'project_id', 'state', 'terminal_kind', 'created_at', 'completed_at',
    'role_session_id', 'actor_kind', 'draft_id', 'manifest_sha256', 'compiled_prompt_sha256', 'route')
ATTEMPT_FIELDS = ('attempt_id', 'attempt_number', 'state', 'started_at', 'completed_at', 'failure_kind', 'error_text')
ARTIFACT_FIELDS = ('artifact_id', 'artifact_kind', 'content_sha256', 'created_at')
ConversationAction = Literal['send', 'steer', 'interrupt', 'continue', 'withdraw', 'adopt', 'recovery-preview']


def _plaintext_allowed(host: str) -> bool:
    if host == 'localhost' or host.endswith('.ts.net'):
        return True
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return False
    return address.is_loopback or address in TAILNET_ADDRESSES


def _api_path(path: str) -> str:
    """Admit one literal API path; queries travel separately so they cannot smuggle a second resource."""
    if not isinstance(path, str) or not path.startswith('/api/') or any(c.isspace() or c in '?#\\' for c in path):
        raise ToolError('path must be a literal Lattice API path beginning with /api/, without a query')
    segments = path.split('/')[1:]
    if any(segment in ('', '.', '..') for segment in segments):
        raise ToolError('path cannot contain empty or relative segments')
    if segments[:2] == ['api', 'session']:
        raise ToolError('operator session endpoints are not available through this tool')
    if segments[-1] == 'stream':
        raise ToolError('event streams are not available through this tool; read the paged events endpoint')
    return path


def _page(value: Any, offset: int, characters: int) -> dict:
    """Return the value whole when it fits; otherwise one slice of its canonical JSON text.

    Concatenating successive `text` slices from offset 0 until `next_offset` is null
    reproduces the exact serialized result, so truncation is never silent.
    """
    if offset < 0:
        raise ToolError('offset cannot be negative')
    characters = max(1, min(characters, MAX_CHARACTERS))
    text = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'))
    if offset == 0 and len(text) <= characters:
        return {'result': value}
    if offset > len(text):
        raise ToolError(f'offset {offset} is beyond the {len(text)}-character result')
    end = min(len(text), offset + characters)
    return {'paged': True, 'total_characters': len(text), 'offset': offset,
        'next_offset': end if end < len(text) else None, 'text': text[offset:end]}


def _text_page(text: str, offset: int, characters: int) -> dict:
    if offset < 0 or offset > len(text):
        raise ToolError(f'offset {offset} is outside the {len(text)}-character text')
    characters = max(1, min(characters, MAX_CHARACTERS))
    end = min(len(text), offset + characters)
    return {'total_characters': len(text), 'offset': offset, 'next_offset': end if end < len(text) else None,
        'text': text[offset:end]}


def _summary(value: dict) -> dict:
    out: dict[str, Any] = {key: value.get(key) for key in SUMMARY_FIELDS}
    out['attempts'] = [{key: attempt.get(key) for key in ATTEMPT_FIELDS} for attempt in value.get('attempts') or []]
    out['artifacts'] = [{key: artifact.get(key) for key in ARTIFACT_FIELDS} for artifact in value.get('artifacts') or []]
    prompt = value.get('compiled_prompt')
    out['prompt'] = {'characters': len(prompt)} if isinstance(prompt, str) else None
    block = value.get('output_block') if isinstance(value.get('output_block'), dict) else {}
    content = block.get('content')
    out['output'] = {'characters': len(content), 'content_sha256': block.get('content_sha256'),
        'preview': content[:1500]} if isinstance(content, str) else None
    shown = set(SUMMARY_FIELDS) | {'attempts', 'artifacts', 'compiled_prompt', 'output_block'}
    out['omitted_fields'] = sorted(set(value) - shown)
    return out


def build_server(base_url: str, token: str, *, host_header: str | None = None, name: str = 'Lattice', transport=None):
    origin = canonical_origin(base_url, origin_only=True)
    parsed = urlsplit(origin)
    if parsed.scheme == 'http' and not _plaintext_allowed(parsed.hostname or ''):
        raise ValueError('plaintext HTTP is admitted only for loopback or tailnet addresses; use https elsewhere')
    if not token or any(character.isspace() for character in token):
        raise ValueError('missing or malformed operator token')
    headers = {'Authorization': 'Bearer ' + token, 'Accept': 'application/json'}
    if host_header:
        if any(c.isspace() or c in '/\\@' for c in host_header):
            raise ValueError('host header is malformed')
        headers['Host'] = host_header
    server = MCPServer(name, instructions=(
        'Named operations on one Lattice service. Read tools never change state. '
        'Large results are paged: follow next_offset with the same arguments. '
        'api_get reaches any other read endpoint; api_post and conversation_act change state and the service validates them.'))

    async def send(method: str, path: str, *, params: dict | None = None, body: Any = None, raw: bool = False):
        try:
            async with httpx.AsyncClient(transport=transport, timeout=35 if method == 'GET' else 90, trust_env=False) as client:
                response = await client.request(method, origin + path, headers=headers,
                    params={key: value for key, value in (params or {}).items() if value is not None} or None,
                    json=body if method != 'GET' else None)
        except httpx.RequestError as error:
            raise ToolError(f'Lattice service unreachable: {type(error).__name__}: {error}') from error
        if not response.is_success:
            try:
                payload = response.json()
                detail = payload.get('detail', payload) if isinstance(payload, dict) else payload
            except ValueError:
                detail = response.text[:2000]
            raise ToolError(f'Lattice HTTP {response.status_code}: {detail}')
        if raw:
            return response.content
        try:
            return response.json()
        except ValueError as error:
            raise ToolError(f'Lattice HTTP {response.status_code}: response is not JSON') from error

    def segment(value: str) -> str:
        if not value:
            raise ToolError('identifier cannot be empty')
        return quote(value, safe='')

    @server.tool(annotations=READ)
    async def health() -> dict[str, Any]:
        """Service readiness, runtime identity, recovery state and data root."""
        return {'result': await send('GET', '/api/health')}

    @server.tool(annotations=READ)
    async def routes(offset: int = 0, characters: int = DEFAULT_CHARACTERS) -> dict[str, Any]:
        """Provider routes with their installed and qualification state."""
        return _page(await send('GET', '/api/v1/routes'), offset, characters)

    @server.tool(annotations=READ)
    async def projects(offset: int = 0, characters: int = DEFAULT_CHARACTERS) -> dict[str, Any]:
        """List projects."""
        return _page(await send('GET', '/api/v1/projects'), offset, characters)

    @server.tool(annotations=READ)
    async def project_invocations(project_id: str, limit: int = 50, before_created_at: str | None = None,
                                  before_invocation_id: str | None = None, offset: int = 0,
                                  characters: int = DEFAULT_CHARACTERS) -> dict[str, Any]:
        """Newest-first invocations of one project; continue with the returned next_before values."""
        return _page(await send('GET', f'/api/v1/projects/{segment(project_id)}/invocations', params={
            'limit': limit, 'before_created_at': before_created_at, 'before_invocation_id': before_invocation_id}),
            offset, characters)

    @server.tool(annotations=READ)
    async def invocation(invocation_id: str, view: Literal['summary', 'full'] = 'summary', offset: int = 0,
                         characters: int = DEFAULT_CHARACTERS) -> dict[str, Any]:
        """One invocation. summary gives state, route, attempts, artifacts and an output preview, and names the fields it left out; full pages the whole record."""
        value = await send('GET', f'/api/v1/invocations/{segment(invocation_id)}')
        return _page(_summary(value) if view == 'summary' and isinstance(value, dict) else value, offset, characters)

    @server.tool(annotations=READ)
    async def invocation_text(invocation_id: str, part: Literal['output', 'prompt'] = 'output', offset: int = 0,
                              characters: int = DEFAULT_CHARACTERS) -> dict[str, Any]:
        """Page the exact response text or compiled prompt of one invocation."""
        value = await send('GET', f'/api/v1/invocations/{segment(invocation_id)}')
        block = value.get('output_block') if isinstance(value.get('output_block'), dict) else {}
        text = block.get('content') if part == 'output' else value.get('compiled_prompt')
        if not isinstance(text, str):
            raise ToolError(f'invocation has no {part} text; state is {value.get("state")!r}')
        return _text_page(text, offset, characters)

    @server.tool(annotations=READ)
    async def conversations(project_id: str, owning_task_ref: str | None = None, after: str = '', limit: int = 50,
                            offset: int = 0, characters: int = DEFAULT_CHARACTERS) -> dict[str, Any]:
        """List durable conversations of a project, optionally for one owning task."""
        return _page(await send('GET', '/api/v1/conversations', params={'project_id': project_id,
            'owning_task_ref': owning_task_ref, 'after': after, 'limit': limit}), offset, characters)

    @server.tool(annotations=READ)
    async def conversation(conversation_id: str, after: int = 0, limit: int = 20, offset: int = 0,
                           characters: int = DEFAULT_CHARACTERS) -> dict[str, Any]:
        """One conversation with its retained rounds; after is a round ordinal."""
        return _page(await send('GET', f'/api/v1/conversations/{segment(conversation_id)}',
            params={'after': after, 'limit': limit}), offset, characters)

    @server.tool(annotations=READ)
    async def blob_text(content_sha256: str, offset: int = 0, characters: int = DEFAULT_CHARACTERS) -> dict[str, Any]:
        """Page one content-addressed blob as UTF-8 text; undecodable bytes are replaced and counted."""
        data = await send('GET', f'/api/v1/blobs/{segment(content_sha256)}', raw=True)
        text = data.decode('utf-8', errors='replace')
        return {'byte_count': len(data), 'replaced_characters': text.count('�'), **_text_page(text, offset, characters)}

    @server.tool(annotations=READ)
    async def api_get(path: str, query: dict[str, str | int | bool] | None = None, offset: int = 0,
                      characters: int = DEFAULT_CHARACTERS) -> dict[str, Any]:
        """Read any other JSON endpoint under /api/ by its literal path, for example /api/v1/runs or /api/v1/inquiries."""
        return _page(await send('GET', _api_path(path), params=query), offset, characters)

    @server.tool(annotations=WRITE)
    async def conversation_act(conversation_id: str, action: ConversationAction, request: dict) -> dict[str, Any]:
        """Change a conversation: send, steer, interrupt, continue, withdraw, adopt or recovery-preview. request is the action's exact API body, including its idempotency key and expected revision."""
        return {'result': await send('POST', f'/api/v1/conversations/{segment(conversation_id)}/{action}', body=request)}

    @server.tool(annotations=WRITE)
    async def cancel_attempt(attempt_id: str) -> dict[str, Any]:
        """Request cancellation of one running provider attempt."""
        return {'result': await send('POST', f'/api/v1/attempts/{segment(attempt_id)}/cancel', body={})}

    @server.tool(annotations=WRITE)
    async def api_post(path: str, body: dict) -> dict[str, Any]:
        """Call any other state-changing endpoint under /api/ with its exact JSON body. This can start model executions."""
        return {'result': await send('POST', _api_path(path), body=body)}

    return server


def _read_token(args, parser) -> str:
    if args.token_file:
        try:
            token = Path(args.token_file).read_text(encoding='utf-8').strip()
        except OSError as error:
            parser.error(f'operator token file is unreadable: {error}')
    else:
        try:
            completed = subprocess.run(shlex.split(args.token_command), capture_output=True, text=True, timeout=30, check=False)
        except (OSError, ValueError, subprocess.TimeoutExpired) as error:
            parser.error(f'operator token command could not complete: {type(error).__name__}')
        if completed.returncode != 0:
            # stderr only: stdout is where a partial credential would be.
            parser.error(f'operator token command exited {completed.returncode}: {completed.stderr.strip()[:300]}')
        token = completed.stdout.strip()
    if not token:
        parser.error('operator token is empty')
    return token


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--base-url', required=True, help='service origin, such as http://127.0.0.1:9010')
    parser.add_argument('--host-header', help='Host value the service admits when it differs from the base URL')
    parser.add_argument('--name', default='Lattice', help='server name shown to the MCP host')
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument('--token-file', help='file holding the operator token')
    source.add_argument('--token-command', help='command whose standard output is the operator token; run without a shell')
    args = parser.parse_args()
    token = _read_token(args, parser)
    try:
        server = build_server(args.base_url, token, host_header=args.host_header, name=args.name)
    except ValueError as error:
        parser.error(str(error))
    server.run(transport='stdio')


if __name__ == '__main__':
    main()
