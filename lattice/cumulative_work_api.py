"""Authenticated HTTP surface for cumulative work."""

from __future__ import annotations

import asyncio

from fastapi import APIRouter, Query

from .cumulative_work import CumulativeWorkRegistry
from .cumulative_work_contracts import (
    WorkCheckpointV1,
    WorkClaimV1,
    WorkDisputeCoverageV1,
    WorkFinishV1,
    WorkProposalV1,
    WorkRefreshV1,
    WorkRenewV1,
    WorkReserveV1,
    WorkWaitV1,
)
from .store import LatticeStore


def cumulative_work_router(store: LatticeStore) -> APIRouter:
    router = APIRouter(prefix="/api/v1/work", tags=["cumulative-work"])
    registry = CumulativeWorkRegistry(store)

    @router.post("/preflight")
    async def preflight(value: WorkProposalV1, limit: int = Query(default=100, ge=1, le=1000)):
        return await asyncio.to_thread(registry.preflight, value, limit=limit)

    @router.post("/proposals")
    async def propose(value: WorkProposalV1):
        return await asyncio.to_thread(registry.propose, value)

    @router.get("")
    async def list_work(
        state: str | None = None,
        scope_ref: str | None = None,
        query: str | None = None,
        limit: int = Query(default=100, ge=1, le=1000),
    ):
        return await asyncio.to_thread(registry.list, state=state, scope_ref=scope_ref, query=query, limit=limit)

    @router.get("/status")
    async def status():
        return await asyncio.to_thread(registry.status)

    @router.get("/{work_id}")
    async def inspect(work_id: str):
        return await asyncio.to_thread(registry.get, work_id)

    @router.post("/{work_id}/refresh")
    async def refresh(work_id: str, value: WorkRefreshV1):
        return await asyncio.to_thread(registry.refresh, work_id, expected_revision=value.expected_revision,
                                       reuse_completed=value.reuse_completed)

    @router.post("/{work_id}/dispute-coverage")
    async def dispute_coverage(work_id: str, value: WorkDisputeCoverageV1):
        return await asyncio.to_thread(registry.dispute_coverage, work_id, value)

    @router.post("/{work_id}/reserve")
    async def reserve(work_id: str, value: WorkReserveV1):
        return await asyncio.to_thread(registry.reserve, work_id, value)

    @router.post("/{work_id}/claim")
    async def claim(work_id: str, value: WorkClaimV1):
        return await asyncio.to_thread(registry.claim, work_id, value)

    @router.post("/{work_id}/renew")
    async def renew(work_id: str, value: WorkRenewV1):
        return await asyncio.to_thread(registry.renew, work_id, value)

    @router.post("/{work_id}/checkpoint")
    async def checkpoint(work_id: str, value: WorkCheckpointV1):
        return await asyncio.to_thread(registry.checkpoint, work_id, value)

    @router.post("/{work_id}/wait")
    async def wait(work_id: str, value: WorkWaitV1):
        return await asyncio.to_thread(registry.wait, work_id, value)

    @router.post("/{work_id}/finish")
    async def finish(work_id: str, value: WorkFinishV1):
        return await asyncio.to_thread(registry.finish, work_id, value)

    return router
