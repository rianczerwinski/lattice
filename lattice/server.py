"""Single-origin Lattice API and response-first cockpit host."""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
from contextlib import asynccontextmanager
from dataclasses import asdict
from pathlib import Path
from typing import Any, Literal
from urllib.parse import quote

from fastapi import FastAPI, HTTPException, Query, Request, Response
from fastapi.responses import FileResponse, HTMLResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field, model_validator

from .maintenance import Maintenance, MaintenanceDeferred, OwnedMutations, recovery_scope
from .__about__ import __version__
from .config import WEB_DIST, LatticeConfig
from .canonical import canonical_bytes, opaque_id, sha256_bytes, strict_json_loads
from .manifest_reader import ManifestVerificationError
from .contracts import (
    MaintenanceTransitionV1,
    ActorBindingV1,
    ContextBlockCreate,
    ContextSelection,
    ContextModuleDefinition,
    DerivedTextBlockCreate,
    DraftCreate,
    DraftPatch,
    DurableRunDeclarationV1,
    DurableRunDeclarationV2,
    RunBudgetAccountV1,
    RunBudgetBindingV1,
    RunBudgetSettlementV1,
    ExecuteRequest,
    ExternalOperationWithdrawalRequestV1,
    ExternalOperationWithdrawalV1,
    ExecutionResultV1,
    ExecutionSubmissionV1,
    HistoricalExecutionImportResultV1,
    HistoricalExecutionImportV1,
    ImportConversationRequest,
    InvocationBatchCreateV1,
    InvocationBatchPreviewV1,
    NativeApprovalDecisionV1,
    ProjectCreate,
    ProviderRoute,
    RoleCreate,
    RolePinCreate,
    RoleSessionCreate,
    RouteAmendmentRequest,
    RouteAmendmentDecision,
    SliceCreate,
    TagRequest,
    WorkflowTransitionRequest,
    WorkflowAdapterEvidenceV1,
    WorkflowAutomationGrantRequest,
    EdgeRelation,
    EpisodeCreate,
    EpisodeMemberCreate,
)
from .exact_file import ExactFileCaptureError, capture_exact_file
from .octopus_import import OctopusImporter
from .context_modules import ContextModuleError, ContextModuleRunner, read_bounded_local_file
from .operations import Lattice
from .quaternary import QuaternaryAdapter, QuaternaryBoundaryError, QuaternaryOutcomeUnknown
from .platform_foundry import PlatformFoundryAdapter
from .runtime_identity import installed_runtime_identity, latest_closure_state
from .run_journal import async_journal_startup_guard
from .run_supervisor import DurableRunSupervisor
from .security import OperatorBoundaryMiddleware, OperatorSessions, ServiceInstanceLock, configured_development_origin, ensure_cli_token
from .store import LatticeConflict, LatticeNotFound, LatticeStore
from .supervisor import ExecutionSupervisor
from .workflows import WorkflowRegistry
from . import route_amendments
from . import native_approvals
from .workspace_control import WorkspaceControl, WorkspaceControlError


class StrictRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")


def _attachment_headers(name: str, byte_count: int) -> dict[str, str]:
    return {
        "Content-Disposition": f"attachment; filename*=UTF-8''{quote(name, safe='')}",
        "Content-Length": str(byte_count),
    }


def _capture_external_artifact(path: Path, *, expected_sha256: str, expected_bytes: int, max_bytes: int) -> bytes:
    """Capture verified bounded bytes from one external file descriptor."""

    if expected_bytes > max_bytes:
        raise LatticeConflict(f"external durable-run artifacts larger than {max_bytes} bytes require admission into Lattice CAS before retrieval")
    try:
        return capture_exact_file(path, expected_sha256=expected_sha256, expected_bytes=expected_bytes, max_bytes=max_bytes)
    except ExactFileCaptureError as error:
        raise LatticeConflict(f"external durable-run artifact is unavailable: {error}") from error


class ForkRequest(StrictRequest):
    role_session_id: str | None = None
    actor_binding: ActorBindingV1 | None = None
    prompt: str = Field(min_length=1)
    route: ProviderRoute


class JoinRequest(ForkRequest):
    invocation_ids: list[str] = Field(min_length=2, max_length=32)


class ReplayRequest(StrictRequest):
    prompt: str | None = None
    route: ProviderRoute | None = None


class SealDraftRequest(StrictRequest):
    expected_revision: int = Field(ge=1)
    expected_preflight_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")


class ExtractRequest(StrictRequest):
    project_id: str
    invocation_ids: list[str] = Field(min_length=1, max_length=1000)
    title: str = Field(min_length=1, max_length=300)


class MaterializeTemplateStepRequest(StrictRequest):
    expected_template_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    project_id: str
    role_session_id: str | None = None
    context_bindings: dict[str, str] = Field(default_factory=dict, max_length=1000)
    invocation_bindings: dict[str, str] = Field(default_factory=dict, max_length=1000)
    route: ProviderRoute | None = None


class BootstrapProjectRequest(StrictRequest):
    title: str = Field(min_length=1, max_length=300)
    purpose: str = ""
    role_name: str = "Operator"
    role_instructions: str = "Answer the current request using only the context Lattice explicitly supplies. Name material uncertainty and do not invent hidden state."


class ManualProjectRequest(StrictRequest):
    title: str = Field(min_length=1, max_length=300)
    purpose: str = Field(default="", max_length=20_000)


class WorkflowInspectRequest(StrictRequest):
    selector: dict[str, Any] = Field(default_factory=dict)


class WorkflowCommandRequest(StrictRequest):
    project_id: str
    expected_revision: int = Field(ge=1)
    operation: str = Field(min_length=1)
    arguments: dict[str, Any] = Field(default_factory=dict)
    idempotency_key: str = Field(min_length=8, max_length=200)
    review_sha256: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")


class WorkflowCommandPreflightRequest(StrictRequest):
    project_id: str
    expected_revision: int = Field(ge=1)
    operation: str = Field(min_length=1)
    arguments: dict[str, Any] = Field(default_factory=dict)


class WorkflowProjectRequest(StrictRequest):
    title: str = Field(min_length=1, max_length=300)
    purpose: str = ""
    selector: dict[str, Any] = Field(default_factory=dict)
    slice_external_ref: str | None = Field(default=None, min_length=1, max_length=500, pattern=r"^[^\x00-\x1f\x7f]+$")
    supersedes_project_id: str | None = Field(default=None, min_length=1, max_length=96, pattern=r"^[A-Za-z0-9_:-]+$")

    @model_validator(mode="after")
    def supersession_transfers_a_stable_slice(self) -> "WorkflowProjectRequest":
        if self.supersedes_project_id is not None and self.slice_external_ref is None:
            raise ValueError("workflow project supersession requires the stable slice identity to transfer")
        return self


class WorkflowAdapterEvidenceRequest(StrictRequest):
    expected_revision: int = Field(ge=1)
    evidence_kind: str = Field(pattern=r"^[a-z][a-z0-9-]{0,119}$")
    subject: dict[str, Any] = Field(default_factory=dict)


class ResolveContextModuleRequest(StrictRequest):
    project_id: str
    definition: ContextModuleDefinition
    expected_sha256: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    expected_byte_count: int | None = Field(default=None, ge=0)

    @model_validator(mode="after")
    def exact_file_precondition_is_complete(self) -> "ResolveContextModuleRequest":
        if (self.expected_sha256 is None) != (self.expected_byte_count is None):
            raise ValueError("exact-file capture requires both expected_sha256 and expected_byte_count")
        if self.expected_sha256 is not None and self.definition.source_kind not in {"file", "surface"}:
            raise ValueError("exact-file preconditions apply only to file-backed context modules")
        return self


class RedeemOperatorBootstrapRequest(StrictRequest):
    bootstrap_token: str = Field(min_length=32, max_length=256)


class WorkspaceRequest(StrictRequest):
    workspace: str = Field(min_length=1, max_length=4096)


class WorkspaceDirectoryRequest(WorkspaceRequest):
    path: str = Field(default="", max_length=4096)
    limit: int = Field(default=500, ge=1, le=500)


class WorkspaceFileRequest(WorkspaceRequest):
    path: str = Field(min_length=1, max_length=4096)
    start_line: int = Field(default=1, ge=1)
    line_count: int = Field(default=240, ge=1, le=1000)


class WorkspaceSearchRequest(WorkspaceRequest):
    query: str = Field(min_length=1, max_length=1000)
    mode: Literal["text", "path", "symbol"] = "text"
    limit: int = Field(default=200, ge=1, le=500)


class WorkspaceDiffRequest(WorkspaceRequest):
    view: Literal["unstaged", "staged", "revision"] = "unstaged"
    revision: str | None = Field(default=None, max_length=500)
    path: str | None = Field(default=None, max_length=4096)


def _initialize_runtime(config: LatticeConfig):
    """Acquire canonical ownership before opening or migrating any durable state."""
    cli_token = ensure_cli_token(config.operator_token)
    service_lock = ServiceInstanceLock(config.data_root / "service.lock")
    service_lock.acquire()
    try:
        store = LatticeStore(config)
        lattice = Lattice(store)
        supervisor = ExecutionSupervisor(store)
        run_supervisor = DurableRunSupervisor(store)
        sessions = OperatorSessions()
        importer = OctopusImporter(store, lattice, config.octopus_base_url)
        context_modules = ContextModuleRunner(allowed_file_roots=config.allowed_file_roots, octopus_base_url=config.octopus_base_url)
        pack_roots = list(config.workflow_pack_roots)
        if config.quaternary_root and (config.quaternary_root / "workflows").is_dir():
            pack_roots.append(config.quaternary_root / "workflows")
        workflows = WorkflowRegistry(pack_roots)
        if config.quaternary_database and config.quaternary_database.is_file() and config.quaternary_gatherctl and config.quaternary_gatherctl.is_file() and config.quaternary_command_prefix:
            workflows.register("quaternary", QuaternaryAdapter(config.quaternary_database, config.quaternary_gatherctl, command_prefix=config.quaternary_command_prefix, allowed_input_roots=config.allowed_file_roots, blob_reader=store.blobs.get, blob_writer=store.blobs.put))
        workflows.register("platform-foundry", PlatformFoundryAdapter(config.octopus_base_url))
        loaded_packs: dict[str, dict[str, Any]] = {}
        workflow_pack_failures = workflows.catalogue()["failures"]
        for pack_id in workflows.adapters:
            try:
                loaded_packs[pack_id] = workflows.load(pack_id)
            except (FileNotFoundError, OSError, ValueError) as error:
                if not any(failure["pack_id"] == pack_id for failure in workflow_pack_failures):
                    workflow_pack_failures.append({"pack_id": pack_id, "detail": str(error)})
    except BaseException:
        service_lock.release()
        raise
    return store, lattice, supervisor, run_supervisor, sessions, cli_token, importer, context_modules, workflows, loaded_packs, workflow_pack_failures, service_lock


def create_app(config: LatticeConfig | None = None) -> FastAPI:
    config = config or LatticeConfig.from_environment()
    configured_development_origin()
    store, lattice, supervisor, run_supervisor, sessions, cli_token, importer, context_modules, workflows, loaded_packs, workflow_pack_failures, service_lock = _initialize_runtime(config)

    def load_workflow_pack(pack_id: str) -> dict[str, Any]:
        try:
            return workflows.load(pack_id)
        except (FileNotFoundError, OSError, ValueError) as error:
            raise HTTPException(422, f"workflow pack is unavailable: {error}") from error

    async def refresh_workflow_state(pack_id: str, project_id: str) -> dict[str, Any]:
        instance, _loaded = require_current_workflow_instance(pack_id, project_id)
        state = await asyncio.to_thread(workflows.inspect, pack_id, instance["selector"])
        raw = canonical_bytes(state)
        block = store.refresh_workflow_blackboard(project_id, content=raw, source_ref=f"{pack_id}:state:{sha256_bytes(raw)}")
        return {"workflow": store.get_workflow_instance(project_id), "blackboard": block}

    def require_current_workflow_instance(pack_id: str, project_id: str, loaded: dict[str, Any] | None = None) -> tuple[dict[str, Any], dict[str, Any]]:
        instance = store.get_workflow_instance(project_id)
        if instance["pack_id"] != pack_id:
            raise LatticeConflict("project is not governed by this workflow pack")
        loaded = loaded or load_workflow_pack(pack_id)
        if instance.get("pack_canonical_sha256") != loaded["canonical_sha256"]:
            raise LatticeConflict("workflow pack generation changed; preserve this history and open a current-generation workflow project")
        return instance, loaded

    def prepare_workflow_command(pack_id: str, project_id: str, expected_revision: int, operation: str, arguments: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any], list[tuple[str, bytes]]]:
        instance, loaded = require_current_workflow_instance(pack_id, project_id)
        if instance["revision"] != expected_revision:
            raise LatticeConflict("workflow state changed before command review")
        resolved = workflows.resolve_command(pack_id, operation, arguments)
        command_definition = next(item for item in loaded["definition"]["commands"] if item["operation"] == operation)
        state_basis = None
        if command_definition["authority"] != "read":
            blackboard_id = instance.get("current_blackboard_block_id")
            if not blackboard_id:
                raise LatticeConflict("workflow command lacks an authoritative state snapshot")
            blackboard = store.get_block(blackboard_id)
            try:
                recorded_state = strict_json_loads(blackboard["content"])
            except (UnicodeDecodeError, ValueError, json.JSONDecodeError) as error:
                raise LatticeConflict("workflow authoritative state snapshot is not exact JSON") from error
            fresh_state = workflows.inspect(pack_id, instance["selector"])
            recorded_revision = recorded_state.get("state_sha256") if isinstance(recorded_state, dict) else None
            fresh_revision = fresh_state.get("state_sha256") if isinstance(fresh_state, dict) else None
            if not isinstance(recorded_revision, str) or not isinstance(fresh_revision, str):
                raise LatticeConflict("workflow adapter does not expose a stable state revision for controlled commands")
            if recorded_revision != fresh_revision:
                raise LatticeConflict("authoritative workflow state changed; refresh it before reviewing this command")
            state_basis = {"blackboard_block_id": blackboard_id, "blackboard_sha256": blackboard["content_sha256"], "adapter_state_sha256": fresh_revision}
        prepared = dict(resolved)
        file_receipts = []
        file_blobs: list[tuple[str, bytes]] = []
        for argument in command_definition["arguments"]:
            if argument["value_type"] != "file" or argument["key"] not in resolved:
                continue
            source, content = read_bounded_local_file(str(resolved[argument["key"]]), allowed_roots=config.allowed_file_roots, max_bytes=argument["max_bytes"] or 64 * 1024 * 1024)
            digest = sha256_bytes(content)
            prepared[argument["key"]] = f"lattice:blob/{digest}"
            file_receipts.append({"argument": argument["key"], "source_ref": f"file:{source}", "content_sha256": digest, "byte_count": len(content)})
            file_blobs.append((digest, content))
        review = {"kind": "lattice-workflow-command-review-v1", "project_id": project_id, "workflow_revision": expected_revision, "pack_id": pack_id, "pack_canonical_sha256": loaded["canonical_sha256"], "operation": operation, "authority": command_definition["authority"], "state_basis": state_basis, "requested_arguments_sha256": sha256_bytes(canonical_bytes(resolved)), "prepared_arguments_sha256": sha256_bytes(canonical_bytes(prepared)), "file_receipts": file_receipts}
        review["review_sha256"] = sha256_bytes(canonical_bytes(review))
        return prepared, review, command_definition, file_blobs

    recovery = {'state': 'pending', 'error': None}
    recovery_lock = asyncio.Lock()
    recovery_lock_for_release = asyncio.Lock()
    recovered_this_boot = False

    async def reconcile_runtime(*, event_id=None):
        nonlocal recovered_this_boot
        async with recovery_lock:
            if recovered_this_boot:
                return
            recovery.update(state='running', error=None)
            try:
                with recovery_scope(event_id):
                    async with async_journal_startup_guard(config.data_root):
                        await asyncio.to_thread(store.reconcile_conversation_imports, importer.boot_id)
                        await asyncio.to_thread(store.reconcile_workflow_instances, {pack_id: loaded['definition']['initial_state'] for pack_id, loaded in loaded_packs.items()})
                        await asyncio.to_thread(store.reconcile_workflow_role_policies, {pack_id: {'canonical_sha256': loaded['canonical_sha256'], 'roles': loaded['definition']['roles']} for pack_id, loaded in loaded_packs.items()})
                        await supervisor.start(recovering=True)
                        await run_supervisor.start(recovering=True)
                recovered_this_boot = True
                recovery.update(state='ready', error=None)
            except Exception as error:
                recovery.update(state='failed', error=f'{type(error).__name__}: {error}')
                if event_id is not None:
                    await asyncio.to_thread(Maintenance(store).recovery_failed, event_id, error)
                raise

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        from .payload_retirement import RetirementLoop
        retirement = RetirementLoop(config.data_root, store.publication_owners, held=Maintenance(store).held, configuration=config.retirement_configuration)
        _app.state.payload_retirement = retirement
        try:
            if await asyncio.to_thread(Maintenance(store).held):
                recovery['state'] = 'held'
            else:
                await reconcile_runtime()
                supervisor._ensure_recovery_worker()
                await supervisor.dispatch_pending()
            try:
                retirement.start()
                yield
            finally:
                await retirement.stop()
                await run_supervisor.shutdown_for_restart()
                await supervisor.stop()
        finally:
            service_lock.release()

    app = FastAPI(title="Lattice", version=__version__, lifespan=lifespan)
    app.state.config = config
    app.state.store = store
    app.state.lattice = lattice
    app.state.supervisor = supervisor
    from .conversation_api import conversation_router
    app.include_router(conversation_router(store, supervisor))
    from .inquiry_api import inquiry_router
    app.include_router(inquiry_router(store, supervisor))
    from .inquiry_gateway import InquiryGateway, inquiry_gateway_router
    app.state.inquiry_gateway = InquiryGateway(store, supervisor)
    app.state.operator_sessions = sessions
    supervisor.inquiry_gateway = app.state.inquiry_gateway
    supervisor.operator_sessions = sessions
    app.include_router(inquiry_gateway_router(app.state.inquiry_gateway))
    from .cumulative_work_api import cumulative_work_router
    app.include_router(cumulative_work_router(store))
    app.state.run_supervisor = run_supervisor
    app.state.workflows = workflows
    app.add_middleware(OperatorBoundaryMiddleware, cli_token=cli_token, sessions=sessions, port=config.port, public_url=config.public_url, frame_origins=config.frame_origins)

    @app.exception_handler(MaintenanceDeferred)
    async def maintenance_deferred(_request: Request, error: MaintenanceDeferred):
        return Response(json.dumps({"detail": str(error), "code": "maintenance_deferred",
                                    "maintenance": error.state, "operation": error.operation}),
                        status_code=503, media_type="application/json")

    app.add_middleware(OwnedMutations, active=store.publication_owners)

    def maintenance_local_blockers() -> tuple[str, ...]:
        return store.publication_owners.snapshot()

    @app.get("/api/v1/maintenance")
    async def maintenance_status():
        result = await asyncio.to_thread(Maintenance(store).status)
        return {**result, "local_blockers": maintenance_local_blockers(), "startup_recovery": dict(recovery), "store_open_validation": store.open_validation,
                "payload_retirement": dict(app.state.payload_retirement.status)}

    @app.post("/api/v1/maintenance")
    async def maintenance_transition(value: MaintenanceTransitionV1):
        # The registry is thread-safe and never waits on the loop or Store.
        # Keep its snapshot inside the writer reservation: ledger admission
        # cannot cross the observed frozen boundary, even for a new request.
        result = await asyncio.to_thread(Maintenance(store).transition, value,
                                         local_blockers=maintenance_local_blockers)
        if value.action == "release" and result['phase'] == 'recovering':
            # Remain transactionally fenced until the skipped recovery settles.
            # The ASGI request owns this task even when the caller disconnects.
            async with recovery_lock_for_release:
                current = await asyncio.to_thread(Maintenance(store).status)
                if current['phase'] == 'recovering':
                    await reconcile_runtime(event_id=current['event_id'])
                    result = await asyncio.to_thread(Maintenance(store).finish_recovery, current['event_id'])
                    supervisor._ensure_recovery_worker()
                    await supervisor.dispatch_pending()
                else:
                    result = current
        return result

    @app.exception_handler(LatticeNotFound)
    async def missing(_request: Request, error: LatticeNotFound):
        return Response(json.dumps({"detail": f"not found: {error.args[0]}"}), status_code=404, media_type="application/json")

    @app.exception_handler(LatticeConflict)
    async def conflict(_request: Request, error: LatticeConflict):
        return Response(json.dumps({"detail": str(error)}), status_code=409, media_type="application/json")

    @app.exception_handler(ManifestVerificationError)
    async def invalid_manifest(_request: Request, error: ManifestVerificationError):
        return Response(json.dumps({"detail": str(error), "code": "manifest_verification_failed"}), status_code=422, media_type="application/json")

    @app.exception_handler(QuaternaryBoundaryError)
    async def quaternary_boundary(_request: Request, error: QuaternaryBoundaryError):
        return Response(json.dumps({"detail": str(error)}), status_code=422, media_type="application/json")

    @app.exception_handler(WorkspaceControlError)
    async def workspace_boundary(_request: Request, error: WorkspaceControlError):
        return Response(json.dumps({"detail": str(error)}), status_code=422, media_type="application/json")

    @app.get("/api/health")
    async def health() -> dict[str, Any]:
        runtime = installed_runtime_identity(config.runtime_id)
        # Health describes the service, not every optional provider installation.
        # The selected adapter checks its required capabilities before dispatch.
        provider_execution_ready = None
        provider_execution_error = None
        hold_state = await asyncio.to_thread(Maintenance(store).held)
        degraded = bool(supervisor.startup_recovery_failures or workflow_pack_failures or recovery['state'] == 'failed')
        closure = latest_closure_state(config.data_root)
        return {"status": "degraded" if degraded else "ok", "service": "lattice", "startup_recovery": dict(recovery), "maintenance_held": hold_state, "conversation_ready": not hold_state and recovery["state"] == "ready" and not supervisor.startup_recovery_failures, "provider_execution_ready": provider_execution_ready, "provider_execution_error": provider_execution_error, "durable_run_ready": not hold_state and recovery["state"] == "ready", "workflow_ready": not workflow_pack_failures, "boot_id": supervisor.boot_id, "durable_run_boot_id": run_supervisor.boot_id, "port": config.port, "data_root": str(config.data_root.resolve()), "version": __version__, **{key: runtime[key] for key in ("runtime_id", "runtime_artifact_id", "runtime_tree_digest", "provider_attestation_digest")}, "closure": closure, "startup_recovery_failures": supervisor.startup_recovery_failures, "startup_recovery_history": supervisor.startup_recovery_history, "startup_recovery_status": supervisor.startup_recovery_status, "durable_run_startup_reconciliation": run_supervisor.startup_reconciliation, "durable_run_startup_counts": run_supervisor.startup_reconciliation_counts, "store_open_validation": store.open_validation, "workflow_pack_failures": workflow_pack_failures}

    def set_operator_cookie(response: Response, session: str) -> None:
        response.set_cookie("lattice_operator", session, httponly=True, samesite="strict", secure=bool(config.public_url and config.public_url.startswith("https://")), path="/", max_age=sessions.ttl_seconds)

    @app.get("/api/session")
    async def recover_or_create_session(request: Request, response: Response) -> dict[str, str]:
        csrf = sessions.csrf_for(request.cookies.get("lattice_operator"))
        if csrf is None:
            session, csrf = sessions.issue()
            set_operator_cookie(response, session)
        return {"csrf": csrf}

    @app.post("/api/session/bootstrap")
    async def create_session_bootstrap() -> dict[str, Any]:
        return {"bootstrap_token": sessions.issue_bootstrap(), "expires_in": sessions.bootstrap_ttl_seconds}

    @app.post("/api/session/redeem")
    async def redeem_session_bootstrap(value: RedeemOperatorBootstrapRequest, response: Response) -> dict[str, str]:
        issued = sessions.redeem_bootstrap(value.bootstrap_token)
        if issued is None:
            raise HTTPException(status_code=403, detail="operator bootstrap is invalid, expired, or already used")
        session, csrf = issued
        set_operator_cookie(response, session)
        return {"csrf": csrf}

    def bind_current_provider_qualifications(statuses: list[dict[str, Any]]) -> list[dict[str, Any]]:
        for status in statuses:
            qualification = store.latest_provider_qualification(status["profile_id"])
            status["latest_qualification"] = qualification
            current = bool(qualification and qualification["binary_sha256"] == status.get("binary_sha256"))
            status["qualification_current"] = current
            if current:
                receipt = qualification["receipt"]
                passed = qualification["state"] == "passed"
                status["qualified"] = bool(status["qualified"] and passed)
                status["operational"] = passed
                status["control_surface_qualified"] = receipt.get("control_surface_qualified")
                status["control_surface_detail"] = receipt.get("control_surface_detail")
                if not passed:
                    status["qualification_blocker"] = receipt.get("control_surface_detail") or "provider capability probe failed"
            # A missing or stale receipt is unknown, not a failed capability.
            # Keep an installed route selectable; dispatch probes that adapter.
        return statuses

    @app.get("/api/v1/routes")
    async def routes(probe: bool = Query(default=False)) -> list[dict[str, Any]]:
        from .execution import installed_adapter_status
        from .execution.adapters import CLAUDE_EFFORTS
        from .execution.model_families import listed_family_models
        if probe:
            raise HTTPException(status_code=405, detail="provider probes require an authenticated POST")
        statuses = await asyncio.to_thread(installed_adapter_status, probe_versions=False)
        for status in statuses:
            status["listed_family_models"] = listed_family_models(status["provider_code"],
                status.get("available_models", status.get("supported_models", [])))
            status["available_efforts"] = list(CLAUDE_EFFORTS) if status["provider_code"] == "anthropic" else status["supported_efforts"]
        return bind_current_provider_qualifications(statuses)

    @app.post("/api/v1/routes/probe")
    async def probe_routes() -> list[dict[str, Any]]:
        from .execution import installed_adapter_status
        statuses = await asyncio.to_thread(installed_adapter_status, probe_versions=True)
        for status in statuses:
            binary_sha256 = status.get("binary_sha256")
            if isinstance(binary_sha256, str):
                passed = bool(status.get("qualified")) and status.get("operational") is True and status.get("control_surface_qualified") is not False
                status["latest_qualification"] = store.record_provider_qualification(status["profile_id"], binary_sha256, status, state="passed" if passed else "failed")
            else:
                status["latest_qualification"] = None
        return statuses

    def workspace_control(path: str) -> WorkspaceControl:
        return WorkspaceControl(Path(path), allowed_roots=config.allowed_file_roots)

    @app.post("/api/v1/workspaces/directory")
    async def workspace_directory(value: WorkspaceDirectoryRequest) -> dict[str, object]:
        control = workspace_control(value.workspace)
        return await asyncio.to_thread(control.list_directory, value.path, limit=value.limit)

    @app.post("/api/v1/workspaces/file")
    async def workspace_file(value: WorkspaceFileRequest) -> dict[str, object]:
        control = workspace_control(value.workspace)
        view = await asyncio.to_thread(control.read_file, value.path, start_line=value.start_line, line_count=value.line_count)
        return asdict(view)

    @app.post("/api/v1/workspaces/search")
    async def workspace_search(value: WorkspaceSearchRequest) -> list[dict[str, object]]:
        control = workspace_control(value.workspace)
        hits = await asyncio.to_thread(control.search, value.query, mode=value.mode, limit=value.limit)
        return [asdict(hit) for hit in hits]

    @app.post("/api/v1/workspaces/review/status")
    async def workspace_review_status(value: WorkspaceRequest) -> dict[str, object]:
        return await asyncio.to_thread(workspace_control(value.workspace).git_status)

    @app.post("/api/v1/workspaces/review/diff")
    async def workspace_review_diff(value: WorkspaceDiffRequest) -> dict[str, object]:
        control = workspace_control(value.workspace)
        return await asyncio.to_thread(control.git_diff, view=value.view, revision=value.revision, relative=value.path)

    async def resolve_trigger_route(project_id: str, action: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
        project = store.get_project(project_id)
        role = next((item for item in project["roles"] if item["workflow_role_key"] == action["role_id"]), None)
        if role is None:
            raise LatticeConflict(f"workflow trigger role is unavailable: {action['role_id']}")
        session = next(item for item in project["sessions"] if item["role_id"] == role["role_id"])
        policy = role["route_policy"]
        if policy["kind"] != "model":
            raise LatticeConflict("automatic invocation trigger requires a model-bound role")
        from .execution import installed_adapter_status
        statuses = await asyncio.to_thread(installed_adapter_status, probe_versions=False)
        bind_current_provider_qualifications(statuses)
        route_status = next((item for item in statuses if item["qualified"] and item["provider_code"] == policy["provider"] and item["official_cli"] == policy["harness"]), None)
        if route_status is None:
            raise LatticeConflict(f"qualified {policy['provider']} trigger route is unavailable")
        if policy["allowed_models"]:
            selected_model = next((model for model in policy["allowed_models"] if model in route_status.get("supported_models", [])), None)
            if selected_model is None:
                raise LatticeConflict(f"qualified {policy['provider']} trigger route admits none of the workflow's allowed models")
            route_status = {**route_status, "model_code": selected_model}
        return session, policy, route_status

    def materialize_trigger_invocation(*, project_id: str, trigger: dict[str, Any], action: dict[str, Any], evidence_block_ids: list[str], trigger_plan: tuple[dict[str, Any], dict[str, Any], dict[str, Any]]) -> dict[str, Any]:
        session, policy, route_status = trigger_plan
        selections = [ContextSelection(block_id=block_id, plane="knowledge", label=f"independent-evidence:{index}") for index, block_id in enumerate(evidence_block_ids)]
        draft = store.create_draft(DraftCreate(project_id=project_id, role_session_id=session["role_session_id"], prompt=action["prompt"], route=ProviderRoute(provider=policy["provider"], model=route_status["model_code"], harness=policy["harness"], effort="high"), selections=selections, relation=EdgeRelation.triggered_by))
        return lattice.seal(draft["draft_id"], trigger_id=trigger["trigger_id"])

    async def dispatch_trigger_invocation(invocation_id: str, trigger_id: str, *, retry: bool = False) -> dict[str, Any]:
        idempotency_key = opaque_id("trigger_retry") if retry else f"workflow-trigger:{trigger_id}"
        return await supervisor.execute(invocation_id, ExecuteRequest(idempotency_key=idempotency_key))

    @app.post("/api/v1/projects")
    async def create_project(value: ManualProjectRequest):
        return store.create_project(ProjectCreate(title=value.title, purpose=value.purpose))

    @app.post("/api/v1/projects/bootstrap")
    async def bootstrap_project(value: BootstrapProjectRequest):
        project = store.create_project(ProjectCreate(title=value.title, purpose=value.purpose))
        role = store.create_role(project["project_id"], RoleCreate(name=value.role_name, instructions=value.role_instructions))
        session = store.create_role_session(RoleSessionCreate(project_id=project["project_id"], role_id=role["role_id"], label=f"{value.role_name} spine"))
        return {"project": project, "role": role, "session": session}

    @app.get("/api/v1/projects")
    async def list_projects():
        return store.list_projects()

    @app.get("/api/v1/projects/{project_id}")
    async def get_project(project_id: str):
        project = store.get_project(project_id)
        page = store.page_invocations(project_id, limit=250)
        project["invocations"] = page["items"]
        project["invocation_page"] = {key: page[key] for key in ("has_older", "next_before")}
        return project

    @app.get("/api/v1/projects/{project_id}/invocations")
    async def project_invocations(
        project_id: str,
        limit: int = Query(default=250, ge=1, le=500),
        before_created_at: str | None = Query(default=None, min_length=15, max_length=15, pattern=r"^\d{8}T\d{6}$"),
        before_invocation_id: str | None = Query(default=None, min_length=1, max_length=96, pattern=r"^[A-Za-z0-9_:-]+$"),
    ):
        return store.page_invocations(project_id, limit=limit, before_created_at=before_created_at, before_invocation_id=before_invocation_id)

    @app.get("/api/v1/projects/{project_id}/search")
    async def project_search(
        project_id: str,
        q: str = Query(min_length=1, max_length=200),
        limit: int = Query(default=40, ge=1, le=80),
    ):
        return store.search_project(project_id, q, limit=limit)

    @app.get("/api/v1/invocation-activity")
    async def invocation_activity(project_id: str | None = None, limit: int = Query(default=20, ge=0, le=100)):
        if project_id is not None:
            store.get_project(project_id)
        return store.list_invocation_activity(project_id, limit=limit)

    @app.get("/api/v1/projects/{project_id}/trailheads")
    async def project_trailheads(
        project_id: str,
        limit: int = Query(default=50, ge=1, le=500),
        before_created_at: str | None = Query(default=None, min_length=15, max_length=15, pattern=r"^\d{8}T\d{6}$"),
        before_invocation_id: str | None = Query(default=None, min_length=1, max_length=96, pattern=r"^[A-Za-z0-9_:-]+$"),
    ):
        return store.page_trailheads(project_id, limit=limit, before_created_at=before_created_at, before_invocation_id=before_invocation_id)

    @app.post("/api/v1/projects/{project_id}/roles")
    async def create_role(project_id: str, value: RoleCreate):
        return store.create_role(project_id, value)

    @app.post("/api/v1/invocations/{invocation_id}/roles")
    async def pin_invocation_as_role(invocation_id: str, value: RolePinCreate):
        return store.pin_invocation_as_role(invocation_id, value)

    @app.post("/api/v1/role-sessions")
    async def create_role_session(value: RoleSessionCreate):
        return store.create_role_session(value)

    @app.get("/api/v1/role-sessions/{session_id}/route-amendments")
    async def inspect_route_amendments(session_id: str):
        return route_amendments.inspect(store, session_id)

    @app.post("/api/v1/role-sessions/{session_id}/route-amendments")
    async def request_route_amendment(session_id: str, value: RouteAmendmentRequest):
        return route_amendments.request(store, session_id, value)

    @app.post("/api/v1/role-sessions/{session_id}/route-amendments/{amendment_id}/decision")
    async def decide_route_amendment(session_id: str, amendment_id: str, value: RouteAmendmentDecision):
        return route_amendments.decide(store, session_id, amendment_id, value)

    @app.post("/api/v1/context-blocks")
    async def create_context_block(value: ContextBlockCreate):
        return store.create_context_block(value)

    @app.post("/api/v1/context-blocks/excerpts")
    async def create_context_excerpt(value: DerivedTextBlockCreate):
        return store.create_derived_text_block(value)

    @app.get("/api/v1/context-blocks/{block_id}")
    async def get_context_block(block_id: str):
        return store.get_block(block_id)

    @app.post("/api/v1/drafts")
    async def create_draft(value: DraftCreate):
        return lattice.invoke(value)

    @app.get("/api/v1/drafts/{draft_id}")
    async def get_draft(draft_id: str):
        return store.get_draft(draft_id)

    @app.get("/api/v1/drafts/{draft_id}/preview")
    async def preview_draft(draft_id: str):
        draft = store.get_draft(draft_id)
        preflight, prompt = lattice.compositor.compile(draft, preview=True)
        parent_deltas = []
        for parent_id in draft["parents"]:
            parent = store.get_invocation(parent_id)
            parent_deltas.append({"invocation_id": parent_id, "manifest_sha256": parent["manifest_sha256"], **lattice.context_delta(parent["manifest"], preflight)})
        return {"draft_id": draft_id, "revision": draft["revision"], "preflight": preflight, "parent_deltas": parent_deltas, "compiled_prompt_preview": prompt.decode("utf-8")}

    @app.patch("/api/v1/drafts/{draft_id}")
    async def patch_draft(draft_id: str, value: DraftPatch):
        return store.patch_draft(draft_id, value)

    @app.post("/api/v1/drafts/{draft_id}/seal")
    async def seal_draft(draft_id: str, value: SealDraftRequest):
        return lattice.seal(draft_id, expected_revision=value.expected_revision, expected_preflight_sha256=value.expected_preflight_sha256)

    @app.post("/api/v1/invocation-batches/preview")
    async def preview_invocation_batch(value: InvocationBatchPreviewV1):
        return lattice.preview_invocation_batch(value)

    @app.post("/api/v1/invocation-batches", status_code=202)
    async def create_invocation_batch(value: InvocationBatchCreateV1):
        batch = lattice.create_invocation_batch(value)
        attempts = []
        dispatch_failures = []
        for member in batch["members"]:
            try:
                attempts.append(await supervisor.execute(member["invocation_id"], ExecuteRequest(idempotency_key=f"batch:{value.batch_id}:{member['spec_id']}")))
            except MaintenanceDeferred as error:
                return {**store.get_invocation_batch(value.batch_id), "execution_attempts": attempts,
                        "dispatch_failures": dispatch_failures, "maintenance_deferred": error.state}
            except Exception as error:
                failure = {"spec_id": member["spec_id"], "invocation_id": member["invocation_id"], "error": f"{type(error).__name__}: {error}"}
                dispatch_failures.append(failure)
                try:
                    store.record_event(project_id=batch["project_id"], event_type="invocation-batch.dispatch-failed", subject_type="invocation", subject_id=member["invocation_id"], payload={"batch_id": value.batch_id, **failure})
                except Exception as receipt_error:
                    failure["receipt_error"] = f"{type(receipt_error).__name__}: {receipt_error}"
        return {**store.get_invocation_batch(value.batch_id), "execution_attempts": attempts, "dispatch_failures": dispatch_failures}

    def external_result(external_project_key: str, operation_key: str) -> dict[str, Any]:
        resolved = store.external_execution_result(external_project_key, operation_key)
        invocation = resolved.get("invocation")
        if invocation is None:
            raise LatticeConflict("external execution was reserved but has no sealed invocation")
        attempt = resolved.get("attempt")
        receipt = attempt.get("runtime_receipt") if isinstance(attempt, dict) else None
        observed = receipt.get("observed") if isinstance(receipt, dict) else None
        return ExecutionResultV1(
            external_project_key=external_project_key,
            operation_key=operation_key,
            project_id=resolved["project_id"],
            invocation_id=invocation["invocation_id"],
            attempt_id=attempt.get("attempt_id") if isinstance(attempt, dict) else None,
            state=invocation["state"],
            terminal_kind=invocation.get("terminal_kind"),
            typed_failure=attempt.get("failure_kind") if isinstance(attempt, dict) else None,
            output_block_id=invocation.get("output_block_id"),
            output_sha256=attempt.get("output_sha256") if isinstance(attempt, dict) else None,
            output_artifact_ids=[item["artifact_id"] for item in invocation.get("artifacts", [])],
            manifest_sha256=invocation["manifest_sha256"],
            journal_receipt=receipt,
            material_authority=resolved["request"].get("material_authority"),
            provider_attestation={
                "profile_id": invocation["route"].get("provider_profile_id"),
                "provider": invocation["route"]["provider"],
                "harness": invocation["route"]["harness"],
                "requested_model": invocation["route"]["model"],
                "observed": observed,
            },
        ).model_dump(mode="json")

    @app.post("/api/v1/executions", status_code=202)
    async def submit_execution(value: ExecutionSubmissionV1):
        operation = lattice.seal_execution_submission(value)
        invocation = store.get_invocation(operation["invocation_id"])
        attempts = invocation["attempts"]
        execution = ExecuteRequest.for_external_submission(value.idempotency_key)
        dispatch = invocation["state"] == "sealed" and not attempts
        if dispatch:
            store.mark_external_submission_dispatched(value.external_project_key, value.operation_key)
        elif invocation["state"] == "leased" and attempts:
            # An interrupted request may have committed its lease before scheduling.
            attempt = attempts[-1]
            dispatch = (
                attempt["state"] == "leased"
                and attempt["idempotency_key"] == execution.idempotency_key
                and attempt["owner_boot_id"] == supervisor.boot_id
            )
        if dispatch:
            await supervisor.execute(invocation["invocation_id"], execution)
        return external_result(value.external_project_key, value.operation_key)

    @app.post("/api/v1/external-operations/withdraw")
    async def withdraw_external_operation(value: ExternalOperationWithdrawalRequestV1):
        # The operator middleware authenticates both bearer and browser controls.
        # Attribution names that shared authority, never a caller-supplied principal.
        result = await asyncio.to_thread(store.withdraw_external_submission,
            value.external_project_key, value.operation_key,
            expected_request_sha256=value.expected_request_sha256, reason=value.reason,
            authority={"kind": "operator", "boundary": "authenticated-local-operator"})
        return ExternalOperationWithdrawalV1.model_validate(result).model_dump(mode="json")

    @app.get("/api/v1/executions")
    async def get_execution(external_project_key: str = Query(min_length=1), operation_key: str = Query(min_length=1)):
        return external_result(external_project_key, operation_key)

    @app.post("/api/v1/historical-executions", status_code=201)
    async def import_historical_execution(value: HistoricalExecutionImportV1):
        request = value.model_dump(mode="json", exclude_unset=True)
        row = store.import_historical_execution(request, sha256_bytes(canonical_bytes(request)))
        return HistoricalExecutionImportResultV1(
            import_id=row["import_id"],
            external_project_key=row["external_project_key"],
            project_id=row["project_id"],
            operation_key=row["operation_key"],
            source_ref=row["source_ref"],
            source_census_sha256=row["source_census_sha256"],
            imported_at=row["imported_at"],
        ).model_dump(mode="json")

    @app.post("/api/v1/runs", status_code=201)
    async def declare_durable_run(value: DurableRunDeclarationV1 | DurableRunDeclarationV2):
        return store.declare_run(value)

    @app.post("/api/v1/run-budget-accounts", status_code=201)
    async def create_run_budget_account(value: RunBudgetAccountV1):
        return store.create_run_budget_account(value)

    @app.get("/api/v1/run-budget-accounts/{account_key}")
    async def inspect_run_budget_account(account_key: str):
        return store.get_run_budget_account(account_key)

    @app.post("/api/v1/runs/{run_id}/budget")
    async def bind_run_budget(run_id: str, value: RunBudgetBindingV1):
        return store.bind_run_budget(run_id, value)

    @app.get("/api/v1/runs/{run_id}/budget")
    async def inspect_run_budget(run_id: str):
        return store.get_run_budget(run_id)

    @app.post("/api/v1/run-budget-reservations/{attempt_id}/settlements")
    async def settle_run_budget(attempt_id: str, value: RunBudgetSettlementV1):
        return store.settle_run_budget(attempt_id, value)

    @app.get("/api/v1/runs")
    async def list_durable_runs(project_id: str | None = None, limit: int = Query(default=200, ge=1, le=1000)):
        return store.list_runs(project_id, limit=limit)

    @app.get("/api/v1/projects/{project_id}/runs")
    async def list_project_durable_runs(project_id: str, limit: int = Query(default=200, ge=1, le=1000)):
        store.get_project(project_id)
        return store.list_runs(project_id, limit=limit)

    @app.get("/api/v1/runs/{run_id}")
    async def inspect_durable_run(run_id: str):
        return await run_supervisor.inspect_public_run(run_id)

    @app.get("/api/v1/runs/{run_id}/attempts/{attempt_id}")
    async def inspect_durable_run_attempt(run_id: str, attempt_id: str):
        return await run_supervisor.inspect_public_attempt(run_id, attempt_id)

    @app.post("/api/v1/runs/{run_id}/attempts/{attempt_id}/reconcile-projection")
    async def reconcile_durable_run_projection(run_id: str, attempt_id: str):
        return await run_supervisor.inspect_public_attempt(run_id, attempt_id, repair=True)

    @app.post("/api/v1/runs/{run_id}/admit")
    async def admit_durable_run(run_id: str):
        return store.admit_run(run_id)

    @app.post("/api/v1/runs/{run_id}/start", status_code=202)
    async def start_durable_run(run_id: str, value: ExecuteRequest):
        return await run_supervisor.execute(run_id, value.idempotency_key)

    @app.post("/api/v1/runs/{run_id}/stop", status_code=202)
    async def stop_durable_run(run_id: str):
        return await run_supervisor.request_stop(run_id)

    @app.post("/api/v1/runs/{run_id}/resume", status_code=202)
    async def resume_durable_run(run_id: str, value: ExecuteRequest):
        return await run_supervisor.execute(run_id, value.idempotency_key)

    @app.get("/api/v1/runs/{run_id}/artifacts")
    async def durable_run_artifacts(run_id: str):
        return store.get_run(run_id)["artifacts"]

    @app.get("/api/v1/runs/{run_id}/attempts/{attempt_id}/logs/{stream}")
    async def durable_run_attempt_log(run_id: str, attempt_id: str, stream: Literal["stdout", "stderr"]):
        byte_count, chunks = await run_supervisor.stream_attempt_log(run_id, attempt_id, stream)
        # Reject first-chunk failures before headers. Later corruption aborts the
        # stream: Content-Length remains the pinned full extent, never a shorter
        # successful log. A status change is impossible once headers are sent.
        first = await anext(chunks, b"")

        async def generate():
            try:
                if first:
                    yield first
                async for chunk in chunks:
                    yield chunk
            finally:
                await chunks.aclose()

        return StreamingResponse(
            generate(),
            media_type="text/plain",
            headers=_attachment_headers(f"{attempt_id}-{stream}.log", byte_count),
        )

    @app.get("/api/v1/runs/{run_id}/events")
    async def durable_run_events(run_id: str, after: int = Query(default=0, ge=0), limit: int = Query(default=200, ge=1, le=1000)):
        return store.run_events_after(run_id, after=after, limit=limit)

    @app.get("/api/v1/runs/{run_id}/events/stream")
    async def durable_run_event_stream(run_id: str, after: int = Query(default=0, ge=0)):
        store.get_run(run_id)

        async def generate():
            cursor = after
            while True:
                batch = store.run_events_after(run_id, after=cursor)
                if batch:
                    for event in batch:
                        cursor = event["seq"]
                        yield f"id: {cursor}\nevent: {event['event_type']}\ndata: {json.dumps(event, ensure_ascii=False)}\n\n"
                else:
                    yield ": keepalive\n\n"
                await asyncio.sleep(1)

        return StreamingResponse(generate(), media_type="text/event-stream")

    @app.get("/api/v1/run-artifacts/{artifact_id}")
    async def inspect_durable_run_artifact(artifact_id: str):
        return store.get_run_artifact(artifact_id)

    @app.get("/api/v1/run-artifacts/{artifact_id}/content")
    async def retrieve_durable_run_artifact(artifact_id: str):
        artifact = store.get_run_artifact(artifact_id)
        if artifact["state"] != "present":
            raise LatticeConflict("durable-run artifact is no longer present")
        locator = artifact["storage_locator"]
        if locator.startswith("lattice:blob/"):
            path, byte_count = store.blobs.verify_file(artifact["content_sha256"])
            if byte_count != artifact["byte_count"]:
                raise LatticeConflict("durable-run artifact byte count disagrees with its Lattice CAS object")
            return FileResponse(path, media_type=artifact["media_type"], filename=artifact["name"])
        elif locator.startswith("file:"):
            path = Path(locator.removeprefix("file:"))
            content = await asyncio.to_thread(
                _capture_external_artifact,
                path,
                expected_sha256=artifact["content_sha256"],
                expected_bytes=artifact["byte_count"],
                max_bytes=store.SLICE_INLINE_RESPONSE_BYTES,
            )
            return Response(content=content, media_type=artifact["media_type"], headers=_attachment_headers(artifact["name"], len(content)))
        else:
            raise LatticeConflict("durable-run artifact locator cannot be retrieved by this Lattice service")

    @app.post("/api/v1/run-artifacts/{artifact_id}/context-blocks")
    async def graft_durable_run_artifact(artifact_id: str):
        return store.create_run_artifact_context_block(artifact_id)

    @app.get("/api/v1/invocation-batches/{batch_id}")
    async def get_invocation_batch(batch_id: str):
        return store.get_invocation_batch(batch_id)

    @app.post("/api/v1/invocations/{invocation_id}/forks")
    async def fork(invocation_id: str, value: ForkRequest):
        return lattice.fork(invocation_id, role_session_id=value.role_session_id, actor_binding=value.actor_binding, prompt=value.prompt, route=value.route)

    @app.post("/api/v1/joins")
    async def join(value: JoinRequest):
        return lattice.join(value.invocation_ids, role_session_id=value.role_session_id, actor_binding=value.actor_binding, prompt=value.prompt, route=value.route)

    @app.post("/api/v1/invocations/{invocation_id}/replays")
    async def replay(invocation_id: str, value: ReplayRequest):
        return lattice.replay(invocation_id, prompt=value.prompt, route=value.route)

    @app.post("/api/v1/invocations/{invocation_id}/execute", status_code=202)
    async def execute(invocation_id: str, value: ExecuteRequest):
        return await supervisor.execute(invocation_id, value)

    @app.post("/api/v1/attempts/{attempt_id}/cancel", status_code=202)
    async def cancel(attempt_id: str):
        return await supervisor.cancel(attempt_id)

    @app.get("/api/v1/attempts/{attempt_id}/native-approvals")
    async def inspect_native_approvals(attempt_id: str):
        return native_approvals.inspect(store, attempt_id)

    @app.post("/api/v1/attempts/{attempt_id}/native-approvals/{request_id}/decision")
    async def decide_native_approval(attempt_id: str, request_id: str, value: NativeApprovalDecisionV1):
        return await asyncio.to_thread(native_approvals.decide, store, attempt_id, request_id, value, owner_boot_id=supervisor.boot_id)

    @app.get("/api/v1/invocations/{invocation_id}")
    async def inspect(invocation_id: str):
        return lattice.inspect(invocation_id)

    @app.get("/api/v1/artifacts/{artifact_id}")
    async def inspect_artifact(artifact_id: str):
        return store.get_artifact(artifact_id)

    @app.get("/api/v1/blobs/{content_sha256}")
    async def inspect_blob(content_sha256: str):
        if len(content_sha256) != 64 or any(character not in "0123456789abcdef" for character in content_sha256):
            raise HTTPException(status_code=422, detail="blob identity must be a lowercase SHA-256 digest")
        return Response(content=store.blobs.get(content_sha256), media_type="application/octet-stream")

    @app.post("/api/v1/artifacts/{artifact_id}/context-blocks")
    async def graft_artifact(artifact_id: str):
        return store.create_artifact_context_block(artifact_id)

    @app.get("/api/v1/invocations/{invocation_id}/neighborhood")
    async def neighborhood(
        invocation_id: str,
        depth: int = Query(default=2, ge=0, le=5),
        max_nodes: int = Query(default=LatticeStore.NEIGHBORHOOD_DEFAULT_MAX_NODES, ge=1, le=LatticeStore.NEIGHBORHOOD_MAX_NODES),
        max_edges: int = Query(default=LatticeStore.NEIGHBORHOOD_DEFAULT_MAX_EDGES, ge=1, le=LatticeStore.NEIGHBORHOOD_MAX_EDGES),
    ):
        return store.graph_neighborhood(invocation_id, depth, max_nodes=max_nodes, max_edges=max_edges)

    @app.get("/api/v1/diff")
    async def diff(left: str, right: str):
        return lattice.diff(left, right)

    @app.post("/api/v1/invocations/{invocation_id}/tags")
    async def tag(invocation_id: str, value: TagRequest):
        return lattice.tag(invocation_id, value)

    @app.post("/api/v1/context-blocks/{block_id}/tags")
    async def tag_context_block(block_id: str, value: TagRequest):
        return store.tag_context_block(block_id, value)

    @app.post("/api/v1/slices")
    async def create_slice(value: SliceCreate):
        return store.create_slice(value)

    @app.post("/api/v1/episodes")
    async def create_episode(value: EpisodeCreate):
        return store.create_episode(value)

    @app.get("/api/v1/projects/{project_id}/episodes")
    async def project_episodes(project_id: str):
        return store.list_project_episodes(project_id)

    @app.get("/api/v1/invocations/{invocation_id}/episodes")
    async def invocation_episodes(invocation_id: str):
        return store.list_invocation_episodes(invocation_id)

    @app.get("/api/v1/invocations/{invocation_id}/navigation")
    async def invocation_navigation(invocation_id: str):
        return store.invocation_navigation(invocation_id)

    @app.post("/api/v1/episodes/{episode_id}/members")
    async def add_episode_member(episode_id: str, value: EpisodeMemberCreate):
        return store.add_episode_member(episode_id, value)

    @app.get("/api/v1/slices/{slice_id}")
    async def get_slice(
        slice_id: str,
        limit: int = Query(default=LatticeStore.SLICE_DEFAULT_LIMIT, ge=1, le=LatticeStore.SLICE_MAX_LIMIT),
        after_created_at: str | None = Query(default=None, min_length=1, max_length=100),
        after_object_type: str | None = Query(default=None, min_length=1, max_length=30),
        after_object_id: str | None = Query(default=None, min_length=1, max_length=200),
        snapshot_event_seq: int | None = Query(default=None, ge=1),
    ):
        return store.get_slice(
            slice_id,
            limit=limit,
            after_created_at=after_created_at,
            after_object_type=after_object_type,
            after_object_id=after_object_id,
            snapshot_event_seq=snapshot_event_seq,
        )

    @app.get("/api/v1/slices/by-external-ref/{external_ref:path}")
    async def slice_by_external_ref(
        external_ref: str,
        limit: int = Query(default=LatticeStore.SLICE_DEFAULT_LIMIT, ge=1, le=LatticeStore.SLICE_MAX_LIMIT),
        after_created_at: str | None = Query(default=None, min_length=1, max_length=100),
        after_object_type: str | None = Query(default=None, min_length=1, max_length=30),
        after_object_id: str | None = Query(default=None, min_length=1, max_length=200),
        snapshot_event_seq: int | None = Query(default=None, ge=1),
    ):
        value = store.get_slice_by_external_ref(
            external_ref,
            limit=limit,
            after_created_at=after_created_at,
            after_object_type=after_object_type,
            after_object_id=after_object_id,
            snapshot_event_seq=snapshot_event_seq,
        )
        if value is None:
            raise HTTPException(404, "slice not found")
        return value

    @app.post("/api/v1/workflows/extract")
    async def extract(value: ExtractRequest):
        return lattice.extract(value.project_id, value.invocation_ids, value.title)

    @app.post("/api/v1/workflow-templates/{artifact_id}/steps/{step_id}/drafts")
    async def materialize_template_step(artifact_id: str, step_id: str, value: MaterializeTemplateStepRequest):
        return lattice.materialize_template_step(artifact_id, step_id, expected_template_sha256=value.expected_template_sha256, project_id=value.project_id, role_session_id=value.role_session_id, context_bindings=value.context_bindings, invocation_bindings=value.invocation_bindings, route=value.route)

    @app.get("/api/v1/workflow-packs/{pack_id}")
    async def workflow_pack(pack_id: str):
        return load_workflow_pack(pack_id)

    @app.get("/api/v1/workflow-packs")
    async def workflow_packs():
        return workflows.catalogue()

    @app.post("/api/v1/workflow-packs/{pack_id}/projects")
    async def create_workflow_project(pack_id: str, value: WorkflowProjectRequest):
        loaded = load_workflow_pack(pack_id)
        definition = loaded["definition"]
        try:
            selector = workflows.resolve_selector(pack_id, value.selector)
        except ValueError as error:
            raise HTTPException(422, str(error)) from error
        pack_definition_sha256 = store.blobs.put(canonical_bytes(definition))
        if pack_definition_sha256 != loaded["canonical_sha256"]:
            raise OSError("workflow pack canonical identity changed during installation")
        try:
            state = await asyncio.to_thread(workflows.inspect, pack_id, selector)
        except (ValueError, QuaternaryBoundaryError, FileNotFoundError, sqlite3.Error) as error:
            raise HTTPException(422, str(error)) from error
        state_bytes = canonical_bytes(state)
        resolved_modules = []
        for module_value in definition["context_modules"]:
            definition_model = ContextModuleDefinition.model_validate(module_value)
            if definition_model.mode.value == "manual":
                continue
            try:
                resolved = await asyncio.to_thread(context_modules.resolve, definition_model)
            except ContextModuleError as error:
                raise HTTPException(422, f"required workflow context failed: {definition_model.module_id}: {error}") from error
            resolved_modules.append({"definition": definition_model.model_dump(mode="json"), "content": resolved.content, "receipt": resolved.receipt})
        role_specs = []
        for role_spec in definition["roles"]:
            instructions = role_spec.get("instructions") or f"Act only as {role_spec['name']} inside the {definition['title']} workflow. Your authority is {role_spec['authority']}. Treat model outputs as proposals unless the authoritative workflow explicitly accepts them."
            role_specs.append({**role_spec, "instructions": instructions})
        return store.create_workflow_project_atomic(title=value.title, purpose=value.purpose, workflow_pack=pack_id, initial_state=definition["initial_state"], role_specs=role_specs, blackboard_content=state_bytes, blackboard_source_ref=f"{pack_id}:state:{sha256_bytes(state_bytes)}", slice_external_ref=value.slice_external_ref, selector=selector, context_modules=resolved_modules, pack_canonical_sha256=loaded["canonical_sha256"], pack_definition_sha256=pack_definition_sha256, supersedes_project_id=value.supersedes_project_id)

    @app.post("/api/v1/workflow-packs/{pack_id}/inspect")
    async def inspect_workflow(pack_id: str, value: WorkflowInspectRequest):
        try:
            return await asyncio.to_thread(workflows.inspect, pack_id, value.selector)
        except (ValueError, QuaternaryBoundaryError, FileNotFoundError, sqlite3.Error) as error:
            raise HTTPException(422, str(error)) from error

    @app.post("/api/v1/workflow-packs/{pack_id}/commands")
    async def command_workflow(pack_id: str, value: WorkflowCommandRequest):
        prior = store.get_workflow_command_by_idempotency(value.idempotency_key)
        if prior is not None:
            try:
                retried_arguments = workflows.resolve_command(pack_id, value.operation, value.arguments)
            except ValueError as error:
                raise HTTPException(422, str(error)) from error
            expected_request_sha = sha256_bytes(canonical_bytes(retried_arguments))
            if prior["project_id"] != value.project_id or prior["pack_id"] != pack_id or prior["operation"] != value.operation or prior["expected_workflow_revision"] != value.expected_revision or prior["review"].get("requested_arguments_sha256") != expected_request_sha or (value.review_sha256 is not None and prior["review_sha256"] != value.review_sha256):
                raise LatticeConflict("workflow idempotency key was reused for another command")
            return {"command": store.get_workflow_command(prior["command_id"], include_result=True), "blackboard_state": "not-refreshed-idempotent-replay"}
        try:
            prepared_arguments, review, command_definition, file_blobs = await asyncio.to_thread(prepare_workflow_command, pack_id, value.project_id, value.expected_revision, value.operation, value.arguments)
        except (ValueError, ContextModuleError) as error:
            raise HTTPException(422, str(error)) from error
        if command_definition["authority"] != "read" and value.review_sha256 != review["review_sha256"]:
            raise LatticeConflict("workflow command bytes or authority changed after review")
        for digest, content in file_blobs:
            if store.blobs.put(content) != digest:
                raise OSError("workflow command file identity changed during binding")
        command = store.claim_workflow_command(project_id=value.project_id, pack_id=pack_id, expected_workflow_revision=value.expected_revision, pack_canonical_sha256=review["pack_canonical_sha256"], operation=value.operation, arguments=prepared_arguments, review=review, idempotency_key=value.idempotency_key, boot_id=supervisor.boot_id)
        if command["state"] != "running" or command["owner_boot_id"] != supervisor.boot_id:
            return {"command": store.get_workflow_command(command["command_id"], include_result=True), "blackboard_state": "not-refreshed-idempotent-replay"}
        try:
            result = await asyncio.to_thread(workflows.command, pack_id, value.operation, prepared_arguments)
            completed = store.complete_workflow_command(command["command_id"], result=result)
            try:
                refreshed = await refresh_workflow_state(pack_id, value.project_id)
            except BaseException as refresh_error:
                store.record_event(project_id=value.project_id, event_type="workflow.blackboard-refresh-failed", subject_type="workflow-command", subject_id=command["command_id"], payload={"error": f"{type(refresh_error).__name__}: {refresh_error}"})
                return {"command": completed, "blackboard_state": "request_failure", "blackboard_error": f"{type(refresh_error).__name__}: {refresh_error}"}
            return {"command": completed, "blackboard_state": "data", **refreshed}
        except QuaternaryOutcomeUnknown as error:
            store.fail_workflow_command(command["command_id"], error_text=str(error), outcome_unknown=True)
            raise HTTPException(409, str(error)) from error
        except (ValueError, QuaternaryBoundaryError) as error:
            store.fail_workflow_command(command["command_id"], error_text=str(error))
            raise HTTPException(422, str(error)) from error
        except BaseException as error:
            store.fail_workflow_command(command["command_id"], error_text=f"{type(error).__name__}: {error}", outcome_unknown=True)
            raise

    @app.post("/api/v1/workflow-packs/{pack_id}/commands/preflight")
    async def preflight_workflow_command(pack_id: str, value: WorkflowCommandPreflightRequest):
        try:
            _prepared, review, _definition, _file_blobs = await asyncio.to_thread(prepare_workflow_command, pack_id, value.project_id, value.expected_revision, value.operation, value.arguments)
            return review
        except (ValueError, ContextModuleError) as error:
            raise HTTPException(422, str(error)) from error

    @app.get("/api/v1/workflow-commands/{command_id}")
    async def inspect_workflow_command(command_id: str):
        return store.get_workflow_command(command_id, include_result=True)

    @app.get("/api/v1/workflow-projects/{project_id}")
    async def inspect_workflow_project(project_id: str):
        return store.get_project(project_id)

    @app.post("/api/v1/workflow-packs/{pack_id}/projects/{project_id}/refresh")
    async def refresh_workflow_project(pack_id: str, project_id: str):
        try:
            return await refresh_workflow_state(pack_id, project_id)
        except (ValueError, QuaternaryBoundaryError, FileNotFoundError, sqlite3.Error) as error:
            raise HTTPException(422, str(error)) from error

    @app.post("/api/v1/workflow-packs/{pack_id}/projects/{project_id}/adapter-evidence")
    async def create_workflow_adapter_evidence(pack_id: str, project_id: str, value: WorkflowAdapterEvidenceRequest):
        instance, _loaded = require_current_workflow_instance(pack_id, project_id)
        if instance["revision"] != value.expected_revision:
            raise LatticeConflict("workflow state changed before adapter evidence production")
        try:
            produced = WorkflowAdapterEvidenceV1.model_validate(
                await asyncio.to_thread(
                    workflows.evidence,
                    pack_id,
                    value.evidence_kind,
                    instance["selector"],
                    value.subject,
                )
            )
        except (ValueError, QuaternaryBoundaryError, FileNotFoundError, sqlite3.Error) as error:
            raise HTTPException(422, str(error)) from error
        content = canonical_bytes(produced.content).decode("utf-8")
        block = ContextBlockCreate(
            project_id=project_id,
            semantic_type=produced.semantic_type,
            content=content,
            source_ref=produced.source_ref,
            source_sha256=produced.source_sha256,
            authority=produced.authority,
            evidence_level=produced.evidence_level,
            sensitivity="private",
        )
        return store.create_workflow_adapter_evidence(
            block,
            pack_id=pack_id,
            expected_workflow_revision=value.expected_revision,
            issuer_ref=produced.issuer_ref,
        )

    @app.post("/api/v1/workflow-packs/{pack_id}/transitions")
    async def transition_workflow(pack_id: str, value: WorkflowTransitionRequest):
        try:
            loaded = load_workflow_pack(pack_id)
            require_current_workflow_instance(pack_id, value.project_id, loaded)
            declared = workflows.validate_transition(pack_id, value.from_state, value.to_state)
        except ValueError as error:
            raise HTTPException(422, str(error)) from error
        trigger_definition = declared["trigger_definition"]
        if len(set(value.evidence_block_ids)) != len(value.evidence_block_ids):
            raise HTTPException(422, "workflow evidence block IDs must be unique")
        if len(value.evidence_block_ids) < declared["minimum_evidence_blocks"]:
            raise HTTPException(422, f"workflow transition requires at least {declared['minimum_evidence_blocks']} evidence block(s)")
        if declared["maximum_evidence_blocks"] is not None and len(value.evidence_block_ids) > declared["maximum_evidence_blocks"]:
            raise HTTPException(422, f"workflow transition permits at most {declared['maximum_evidence_blocks']} evidence block(s)")
        action = trigger_definition["action"] if trigger_definition else None
        excluded_block_id = None
        if action and action["type"] == "invoke_role" and action.get("exclude_payload_block_field"):
            field = action["exclude_payload_block_field"]
            excluded_block_id = value.payload.get(field)
            if not isinstance(excluded_block_id, str):
                raise HTTPException(422, f"workflow trigger requires block payload field {field}")
            excluded = store.get_block(excluded_block_id, include_content=False)
            if excluded["project_id"] != value.project_id:
                raise HTTPException(409, "excluded trigger context belongs to another project")
            if excluded_block_id in value.evidence_block_ids:
                raise HTTPException(422, "trigger evidence cannot include its explicitly excluded block")
        trigger_plan = None
        workflow = store.get_workflow_instance(value.project_id)
        automatic_grant = None
        if trigger_definition:
            action_sha = sha256_bytes(canonical_bytes(trigger_definition["action"]))
            automatic_grant = next((grant for grant in workflow["automatic_grants"] if isinstance(grant, dict) and grant.get("trigger") == trigger_definition["trigger"] and grant.get("pack_canonical_sha256") == loaded["canonical_sha256"] and grant.get("action_sha256") == action_sha), None)
        if trigger_definition and trigger_definition["automatic"] and automatic_grant and action["type"] == "invoke_role":
            trigger_plan = await resolve_trigger_route(value.project_id, action)
        receipt = store.advance_workflow(project_id=value.project_id, pack_id=pack_id, expected_revision=value.expected_revision, from_state=value.from_state, to_state=value.to_state, evidence_block_ids=value.evidence_block_ids, payload=value.payload, trigger=trigger_definition, requires_completed_trigger=declared.get("requires_completed_trigger"), trigger_pack_sha256=loaded["canonical_sha256"] if trigger_definition else None, minimum_evidence_blocks=declared["minimum_evidence_blocks"], maximum_evidence_blocks=declared["maximum_evidence_blocks"], minimum_terminal_invocation_outputs=declared["minimum_terminal_invocation_outputs"], terminal_outputs_after_current_state_entry=declared["terminal_outputs_after_current_state_entry"], terminal_output_requirements=declared["terminal_output_requirements"], evidence_requirements=declared["evidence_requirements"], expected_pack_canonical_sha256=loaded["canonical_sha256"])
        trigger = receipt.get("trigger")
        if trigger and trigger_definition and trigger_definition["automatic"] and not automatic_grant and action["type"] == "invoke_role":
            receipt["activation_required"] = True
        if trigger and trigger_plan:
            try:
                invocation = materialize_trigger_invocation(project_id=value.project_id, trigger=trigger, action=action, evidence_block_ids=value.evidence_block_ids, trigger_plan=trigger_plan)
                receipt["challenger_invocation"] = invocation
            except MaintenanceDeferred:
                raise
            except BaseException as error:
                trigger_error = f"{type(error).__name__}: {error}"
                store.fail_workflow_trigger_planning(trigger["trigger_id"], error_text=trigger_error)
                receipt["trigger"] = store.get_workflow_trigger(trigger["trigger_id"])
                receipt["trigger_error"] = trigger_error
            else:
                try:
                    receipt["challenger_attempt"] = await dispatch_trigger_invocation(invocation["invocation_id"], trigger["trigger_id"])
                except MaintenanceDeferred:
                    raise
                except BaseException as error:
                    trigger_error = f"{type(error).__name__}: {error}"
                    store.record_workflow_trigger_dispatch_failure(trigger["trigger_id"], error_text=trigger_error)
                    receipt["trigger"] = store.get_workflow_trigger(trigger["trigger_id"])
                    receipt["trigger_error"] = trigger_error
        return receipt

    @app.put("/api/v1/workflow-packs/{pack_id}/projects/{project_id}/automatic-grants/{trigger_name}")
    async def set_automatic_grant(pack_id: str, project_id: str, trigger_name: str, value: WorkflowAutomationGrantRequest):
        loaded = load_workflow_pack(pack_id)
        require_current_workflow_instance(pack_id, project_id, loaded)
        if value.pack_canonical_sha256 != loaded["canonical_sha256"]:
            raise LatticeConflict("workflow pack changed before automation consent")
        trigger = next((item for item in loaded["definition"]["triggers"] if item["trigger"] == trigger_name and item["automatic"]), None)
        if trigger is None:
            raise HTTPException(422, "workflow trigger is not declared automatic")
        grant = None
        if value.enabled:
            grant = {"trigger": trigger_name, "pack_canonical_sha256": loaded["canonical_sha256"], "action_sha256": sha256_bytes(canonical_bytes(trigger["action"]))}
        return store.set_workflow_automatic_grant(project_id, expected_revision=value.expected_revision, trigger_name=trigger_name, grant=grant)

    @app.post("/api/v1/workflow-triggers/{trigger_id}/retry")
    async def retry_workflow_trigger(trigger_id: str):
        trigger = store.get_workflow_trigger(trigger_id)
        if trigger["action"] is None or trigger["action"]["type"] != "invoke_role":
            raise LatticeConflict("workflow trigger has no retryable invocation")
        current_pack = load_workflow_pack(trigger["pack_id"])
        instance = store.get_workflow_instance(trigger["project_id"])
        if trigger["pack_canonical_sha256"] != current_pack["canonical_sha256"] or instance["pack_canonical_sha256"] != trigger["pack_canonical_sha256"]:
            raise LatticeConflict("workflow pack changed after this trigger was created; remodel the transition instead of reinterpreting it")
        if instance["state"] != trigger["to_state"]:
            raise LatticeConflict("workflow has moved beyond this trigger's causal state; remodel instead of dispatching stale work")
        if trigger["state"] == "pending":
            try:
                trigger_plan = await resolve_trigger_route(trigger["project_id"], trigger["action"])
                invocation = materialize_trigger_invocation(project_id=trigger["project_id"], trigger=trigger, action=trigger["action"], evidence_block_ids=trigger["evidence_block_ids"], trigger_plan=trigger_plan)
            except MaintenanceDeferred:
                raise
            except BaseException as error:
                trigger_error = f"{type(error).__name__}: {error}"
                store.fail_workflow_trigger_planning(trigger_id, error_text=trigger_error)
                raise HTTPException(409, trigger_error) from error
        elif trigger["state"] in {"planned", "execution_failed"} and trigger.get("result_ref"):
            invocation = store.get_invocation(trigger["result_ref"])
        else:
            raise LatticeConflict("workflow trigger is not retryable")
        try:
            attempt = await dispatch_trigger_invocation(invocation["invocation_id"], trigger_id, retry=True)
            return {"trigger": store.get_workflow_trigger(trigger_id), "challenger_invocation": invocation, "challenger_attempt": attempt}
        except MaintenanceDeferred:
            raise
        except BaseException as error:
            trigger_error = f"{type(error).__name__}: {error}"
            store.record_workflow_trigger_dispatch_failure(trigger_id, error_text=trigger_error)
            raise HTTPException(409, trigger_error) from error

    @app.post("/api/v1/import/octopus")
    async def import_octopus(value: ImportConversationRequest):
        return await asyncio.to_thread(importer.import_conversation, project_id=value.project_id, conversation_id=value.conversation_id, provider=value.provider)

    @app.get("/api/v1/context-modules")
    async def context_module_catalogue():
        return context_modules.catalogue()

    @app.post("/api/v1/context-modules/resolve")
    async def resolve_context_module(value: ResolveContextModuleRequest):
        if value.definition.mode.value in {"role_default", "workflow_required"}:
            raise HTTPException(422, f"{value.definition.mode.value} is a governed workflow-pack mode and cannot be installed through the manual context surface")
        try:
            result = await asyncio.to_thread(context_modules.resolve, value.definition)
        except ContextModuleError as error:
            receipt = context_modules.failure_receipt(value.definition, error)
            store.record_event(project_id=value.project_id, event_type="context-module.failed", subject_type="context-module", subject_id=value.definition.module_id, payload={"receipt": receipt})
            raise HTTPException(422, str(error)) from error
        if value.expected_sha256 is not None and (
            result.receipt["content_sha256"] != value.expected_sha256
            or result.receipt["byte_count"] != value.expected_byte_count
        ):
            raise LatticeConflict("file changed after workspace inspection; reopen it before adding it to context")
        block = store.create_context_module_block(
            ContextBlockCreate(project_id=value.project_id, semantic_type=f"context-module:{value.definition.module_id}", content=result.content.decode("utf-8"), source_ref=result.receipt["source_ref"], source_sha256=result.receipt["content_sha256"], authority=value.definition.module_id, evidence_level="module-receipt", sensitivity="private", transformation=result.receipt),
            module_id=value.definition.module_id,
            module_version=value.definition.version,
            receipt_sha256=result.receipt["receipt_sha256"],
        )
        default = None
        if value.definition.mode.value in {"project_default", "workflow_required"}:
            default = store.set_project_context_default(value.project_id, block["block_id"], module_id=value.definition.module_id, mode=value.definition.mode.value)
        return {"block": block, "receipt": result.receipt, "project_default": default}

    @app.delete("/api/v1/projects/{project_id}/context-defaults/{module_id}", status_code=204)
    async def remove_project_context_default(project_id: str, module_id: str):
        store.remove_project_context_default(project_id, module_id)
        return Response(status_code=204)

    @app.delete("/api/v1/roles/{role_id}/context-defaults/{block_id}", status_code=204)
    async def remove_context_default(role_id: str, block_id: str):
        store.remove_role_context_default(role_id, block_id)
        return Response(status_code=204)

    @app.get("/api/v1/projects/{project_id}/events")
    async def events(project_id: str, after: int = 0):
        return store.events_after(project_id, after)

    @app.get("/api/v1/projects/{project_id}/events/stream")
    async def event_stream(project_id: str, after: int = 0):
        async def generate():
            cursor = after
            while True:
                batch = store.events_after(project_id, cursor)
                if batch:
                    for event in batch:
                        cursor = event["seq"]
                        yield f"id: {cursor}\nevent: {event['event_type']}\ndata: {json.dumps(event, ensure_ascii=False)}\n\n"
                else:
                    yield ": keepalive\n\n"
                await asyncio.sleep(1)
        return StreamingResponse(generate(), media_type="text/event-stream")

    dist = WEB_DIST
    if (dist / "assets").is_dir():
        app.mount("/assets", StaticFiles(directory=dist / "assets"), name="assets")

    @app.get("/{path:path}")
    async def cockpit(path: str):
        if path == "api" or path.startswith("api/"):
            return Response(json.dumps({"detail": "API route not found"}), status_code=404, media_type="application/json")
        index = dist / "index.html"
        if index.is_file():
            return FileResponse(index)
        return HTMLResponse("<main><h1>Lattice API is running</h1><p>Build <code>web/</code> to install the cockpit.</p></main>")

    return app
    DerivedTextBlockCreate,
    InvocationBatchCreateV1,
    InvocationBatchPreviewV1,
