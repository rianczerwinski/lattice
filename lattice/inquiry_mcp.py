"""Official SDK stdio tools with only an attempt-bound gateway credential.

No owner token is read. Endpoint and capability are supplied by the executor,
outside tool arguments; RPC request identities supply stable operation keys.
"""
from __future__ import annotations

import argparse
import os
from urllib.parse import urlsplit

import httpx
from mcp.server import MCPServer
from mcp.server.mcpserver import Context
from mcp.server.mcpserver.exceptions import ToolError

from .http_boundary import canonical_origin
from .inquiry_contracts import InquiryAction
from .inquiry_group_contracts import InquiryGroupAction
from .execution.providers.codex import INQUIRY_CAPABILITY_ENV


CAPABILITY_ENV = INQUIRY_CAPABILITY_ENV


def build_server(endpoint: str, capability: str, *, transport=None):
    origin = canonical_origin(endpoint, origin_only=True)
    parsed = urlsplit(origin)
    if parsed.scheme != 'http' or parsed.hostname not in ('127.0.0.1', 'localhost'):
        raise ValueError('the inquiry gateway must be a loopback HTTP service')
    if not capability:
        raise ValueError('missing attempt-bound inquiry capability')
    server = MCPServer('Lattice inquiry', instructions='Read assignment first. Its bound role determines whether you conduct one respondent or coordinate the approved askers. Tools cannot widen that scope. Wait yields execution; finish reports substantive completion.')

    async def request(ctx, action=None, revision=None):
        body = {'request_id': str(ctx.request_id), 'action': action.model_dump(mode='json') if action else None,
            'expected_respondent_revision': revision}
        try:
            async with httpx.AsyncClient(transport=transport, timeout=90, trust_env=False) as client:
                response = await client.post(origin + '/api/v1/inquiry-gateway',
                    headers={'Authorization': 'Bearer ' + capability}, json=body)
        except httpx.RequestError as error:
            raise ToolError(f'Lattice gateway unreachable: {error}') from error
        try:
            payload = response.json()
        except ValueError as error:
            raise ToolError(f'Lattice gateway HTTP {response.status_code}: invalid JSON response') from error
        if not response.is_success:
            detail = payload.get('detail', payload) if isinstance(payload, dict) else payload
            raise ToolError(f'Lattice gateway HTTP {response.status_code}: {detail}')
        if not isinstance(payload, dict):
            raise ToolError('Lattice gateway returned a non-object response')
        return payload

    @server.tool()
    async def assignment(ctx: Context) -> dict:
        """Read your assignment, authority, current respondent and recent operation receipts."""
        return await request(ctx)

    @server.tool()
    async def conversation_read(ctx: Context, after: int = 0, limit: int = 3,
                                offset: int = 0, characters: int = 12000) -> dict:
        """Read ordered respondent rounds; after is an ordinal and offset pages answer text."""
        return await request(ctx, InquiryAction(operation='read', rationale='Inspect the retained respondent history.',
            after=after, limit=limit, offset=offset, characters=characters))

    @server.tool()
    async def observations_read(ctx: Context, after: int = 0, limit: int = 3,
                                offset: int = 0, characters: int = 12000) -> dict:
        """Read admitted partial output/tools. Continue with returned cursor and next_offset."""
        return await request(ctx, InquiryAction(operation='observations', rationale='Inspect original exposed work.',
            after=after, limit=limit, offset=offset, characters=characters))

    @server.tool()
    async def diagnostics(ctx: Context) -> dict:
        """Inspect the latest failure and actual retained-request recovery options."""
        return await request(ctx, InquiryAction(operation='diagnostics', rationale='Diagnose the observed execution boundary.'))

    @server.tool()
    async def act(action: InquiryAction | InquiryGroupAction, expected_revision: int, ctx: Context) -> dict:
        """Use your role's actions only. Askers use respondent revision; lieutenants use group revision and approved member keys. Preserve original source/model authority."""
        return await request(ctx, action, expected_revision)

    return server


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--endpoint', required=True)
    args = parser.parse_args()
    capability = os.environ.get(CAPABILITY_ENV)
    if not capability:
        parser.error('executor did not supply an attempt-bound inquiry capability')
    build_server(args.endpoint, capability).run(transport='stdio')


if __name__ == '__main__':
    main()
