"""Versioned contracts at Lattice's operator, storage, and provider boundaries."""

from __future__ import annotations

import hashlib
import json
import re
from enum import StrEnum
from pathlib import Path
from typing import Annotated, Any, Literal

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, PlainSerializer, ValidationError, WithJsonSchema, field_validator, model_serializer, model_validator

from .canonical import canonical_bytes, sha256_bytes


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class EdgeRelation(StrEnum):
    inherited_context_from = "inherited_context_from"
    consumed_artifact = "consumed_artifact"
    derived_from = "derived_from"
    responds_to = "responds_to"
    challenges = "challenges"
    supersedes = "supersedes"
    validates = "validates"
    triggered_by = "triggered_by"
    concerns = "concerns"
    scoped_by = "scoped_by"
    produced = "produced"
    satisfied_by = "satisfied_by"
    extends = "extends"
    overlaps = "overlaps"
    contradicts = "contradicts"
    distinct_from = "distinct_from"


class BlockDisposition(StrEnum):
    selected = "selected"
    summarized = "summarized"
    excluded_superseded = "excluded_superseded"
    omitted = "omitted"
    unavailable = "unavailable"
    provider_opaque = "provider_opaque"


class BlockStatus(StrEnum):
    active = "active"
    superseded = "superseded"
    disputed = "disputed"
    rejected = "rejected"
    unknown = "unknown"


class DraftState(StrEnum):
    editable = "editable"
    sealed = "sealed"
    abandoned = "abandoned"


class InvocationState(StrEnum):
    sealed = "sealed"
    leased = "leased"
    running = "running"
    succeeded = "succeeded"
    failed = "failed"
    interrupted = "interrupted"
    imported = "imported"


class AttemptState(StrEnum):
    leased = "leased"
    running = "running"
    succeeded = "succeeded"
    failed = "failed"
    interrupted = "interrupted"
    orphaned = "orphaned"


class DurableRunState(StrEnum):
    declared = "declared"
    admitted = "admitted"
    running = "running"
    waiting = "waiting"
    stopping = "stopping"
    stopped = "stopped"
    failed = "failed"
    completed = "completed"


class DurableRunAttemptState(StrEnum):
    running = "running"
    waiting = "waiting"
    stopping = "stopping"
    stopped = "stopped"
    failed = "failed"
    completed = "completed"
    orphaned = "orphaned"


class DurableRunUnitState(StrEnum):
    pending = "pending"
    eligible = "eligible"
    running = "running"
    completed = "completed"
    refused = "refused"
    failed = "failed"


class RunArtifactClass(StrEnum):
    durable_evidence = "durable_evidence"
    durable_report = "durable_report"
    checkpoint = "checkpoint"
    disposable = "disposable"


class RunArtifactState(StrEnum):
    present = "present"
    removed = "removed"


class DurableRunAuthorityV1(StrictModel):
    kind: Literal["operator", "invocation", "workflow", "system"]
    actor_ref: str = Field(min_length=1, max_length=500, pattern=r"^[^\x00-\x1f\x7f]+$")
    permissions: list[str] = Field(default_factory=list, max_length=1000)
    constraints: dict[str, Any] = Field(default_factory=dict)

    @field_validator("permissions")
    @classmethod
    def permissions_are_unique_and_printable(cls, value: list[str]) -> list[str]:
        if len(value) != len(set(value)):
            raise ValueError("durable-run permissions must be unique")
        if any(not item or len(item) > 500 or any(ord(char) < 32 or ord(char) == 127 for char in item) for item in value):
            raise ValueError("durable-run permissions must be printable")
        return value


class RunUnitDeclarationV1(StrictModel):
    unit_key: str = Field(pattern=r"^[a-zA-Z0-9][a-zA-Z0-9._:/-]{0,299}$")
    input_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    depends_on: list[str] = Field(default_factory=list, max_length=10_000)
    metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("depends_on")
    @classmethod
    def dependencies_are_unique(cls, value: list[str]) -> list[str]:
        if len(value) != len(set(value)):
            raise ValueError("durable-run unit dependencies must be unique")
        return value


class DurableRunDeclarationV1(StrictModel):
    """Immutable identity and exact semantic population for one local durable run."""

    contract_version: Literal["DurableRunDeclaration/1.0"] = "DurableRunDeclaration/1.0"
    project_id: str = Field(min_length=1)
    external_project_key: str = Field(min_length=1, max_length=300, pattern=r"^[^\x00-\x1f\x7f]+$")
    operation_key: str = Field(min_length=1, max_length=300, pattern=r"^[^\x00-\x1f\x7f]+$")
    name: str = Field(min_length=1, max_length=300, pattern=r"^[^\x00-\x1f\x7f]+$")
    initiating_invocation_id: str | None = Field(default=None, min_length=1)
    executable_ref: str = Field(min_length=1, max_length=4000, pattern=r"^[^\x00-\x1f\x7f]+$")
    executable_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    code_revision: str = Field(min_length=1, max_length=500, pattern=r"^[^\x00-\x1f\x7f]+$")
    configuration_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    inputs_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    environment_profile_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    executor_identity: str = Field(min_length=1, max_length=500, pattern=r"^[^\x00-\x1f\x7f]+$")
    executor_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    unit_namespace: str = Field(min_length=1, max_length=300, pattern=r"^[^\x00-\x1f\x7f]+$")
    resume_strategy: str = Field(min_length=1, max_length=500, pattern=r"^[^\x00-\x1f\x7f]+$")
    max_parallel_units: int = Field(default=1, ge=1, le=100_000)
    unit_manifest_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    units: list[RunUnitDeclarationV1] = Field(min_length=1, max_length=100_000)
    authority: DurableRunAuthorityV1

    @model_validator(mode="after")
    def semantic_population_is_exact_and_acyclic(self) -> "DurableRunDeclarationV1":
        keys = [unit.unit_key for unit in self.units]
        if len(keys) != len(set(keys)):
            raise ValueError("durable-run unit keys must be unique")
        if self.max_parallel_units > len(keys):
            raise ValueError("durable-run parallel-unit limit cannot exceed its declared population")
        known = set(keys)
        incoming: dict[str, int] = {}
        children: dict[str, list[str]] = {key: [] for key in keys}
        for unit in self.units:
            unknown = sorted(set(unit.depends_on) - known)
            if unknown:
                raise ValueError(f"durable-run unit dependencies are undeclared: {unknown}")
            if unit.unit_key in unit.depends_on:
                raise ValueError(f"durable-run unit cannot depend on itself: {unit.unit_key}")
            incoming[unit.unit_key] = len(unit.depends_on)
            for dependency in unit.depends_on:
                children[dependency].append(unit.unit_key)
        ready = [key for key in keys if incoming[key] == 0]
        visited = 0
        while ready:
            key = ready.pop()
            visited += 1
            for child in children[key]:
                incoming[child] -= 1
                if incoming[child] == 0:
                    ready.append(child)
        if visited != len(keys):
            raise ValueError("durable-run unit dependencies contain a cycle")
        material = {
            "unit_namespace": self.unit_namespace,
            "units": [unit.model_dump(mode="json") for unit in self.units],
        }
        if sha256_bytes(canonical_bytes(material)) != self.unit_manifest_sha256:
            raise ValueError("durable-run unit manifest hash does not bind the declared population")
        return self


class LocalRunEnvironmentLiteralV1(StrictModel):
    """An operator-attested non-secret value which may safely enter the ledger."""

    exposure: Literal["persistable_non_secret"]
    value: str = Field(max_length=100_000)

    @field_validator("value")
    @classmethod
    def value_is_process_safe(cls, value: str) -> str:
        if "\x00" in value:
            raise ValueError("local durable-run environment literals cannot contain NUL")
        return value


class LocalRunLaunchProfileV1(StrictModel):
    """Immutable foreground-process-group relaunch material with a no-secrets proof limit."""

    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)
    contract_version: Literal["LocalRunLaunchProfile/1.0"] = "LocalRunLaunchProfile/1.0"
    environment_policy: Literal["persisted_non_secret_literals_only"] = "persisted_non_secret_literals_only"
    process_contract: Literal["foreground-process-group/1.0"] = "foreground-process-group/1.0"
    command: list[str] = Field(min_length=1, max_length=1000)
    cwd: str = Field(min_length=1, max_length=4000, pattern=r"^[^\x00-\x1f\x7f]+$")
    environment: dict[str, LocalRunEnvironmentLiteralV1] = Field(default_factory=dict, max_length=1000)
    artifact_roots: list[str] = Field(min_length=1, max_length=100)

    @field_validator("command")
    @classmethod
    def command_is_exact_and_process_safe(cls, value: list[str]) -> list[str]:
        if any(not item or len(item) > 100_000 or "\x00" in item for item in value):
            raise ValueError("local durable-run command arguments must be non-empty NUL-free strings")
        if not Path(value[0]).is_absolute():
            raise ValueError("local durable-run executable must be an absolute path")
        return value

    @field_validator("environment")
    @classmethod
    def environment_names_are_process_safe(cls, value: dict[str, LocalRunEnvironmentLiteralV1]) -> dict[str, LocalRunEnvironmentLiteralV1]:
        if any(not key or "=" in key or "\x00" in key for key in value):
            raise ValueError("local durable-run environment names are not process-safe")
        return value

    @field_validator("cwd")
    @classmethod
    def cwd_is_absolute(cls, value: str) -> str:
        if not Path(value).is_absolute() or ".." in Path(value).parts:
            raise ValueError("local durable-run cwd must be an absolute normalized path")
        return value

    @field_validator("artifact_roots")
    @classmethod
    def roots_are_unique_absolute_paths(cls, value: list[str]) -> list[str]:
        if len(value) != len(set(value)):
            raise ValueError("local durable-run artifact roots must be unique")
        if any(not Path(item).is_absolute() or ".." in Path(item).parts for item in value):
            raise ValueError("local durable-run artifact roots must be absolute normalized paths")
        return value

    @model_validator(mode="after")
    def profile_is_bounded(self) -> "LocalRunLaunchProfileV1":
        if len(canonical_bytes(self.model_dump(mode="json"))) > 1024 * 1024:
            raise ValueError("local durable-run launch profile exceeds its one-megabyte limit")
        return self

    def literal_environment(self) -> dict[str, str]:
        return {key: entry.value for key, entry in self.environment.items()}


class LocalFileBindingV1(StrictModel):
    """One locally verifiable file or population-manifest binding."""

    binding_kind: Literal["file", "manifest"] = "file"
    path: str = Field(min_length=1, max_length=4000, pattern=r"^[^\x00-\x1f\x7f]+$")
    content_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    byte_count: int = Field(ge=0)

    @field_validator("path")
    @classmethod
    def path_is_absolute_and_normalized(cls, value: str) -> str:
        path = Path(value)
        if not path.is_absolute() or ".." in path.parts:
            raise ValueError("local closure paths must be absolute normalized paths")
        return value


class LocalFileClosureV1(StrictModel):
    """Exact code or input closure; a large population may bind one manifest file."""

    contract_version: Literal["LocalFileClosure/1.0"] = "LocalFileClosure/1.0"
    bindings: list[LocalFileBindingV1] = Field(min_length=1, max_length=10_000)

    @model_validator(mode="after")
    def bindings_are_unique_and_bounded(self) -> "LocalFileClosureV1":
        paths = [binding.path for binding in self.bindings]
        if len(paths) != len(set(paths)):
            raise ValueError("local closure paths must be unique")
        if len(canonical_bytes(self.model_dump(mode="json"))) > 8 * 1024 * 1024:
            raise ValueError("local closure exceeds its eight-megabyte declaration limit; bind a manifest file instead")
        return self

    def identity_sha256(self) -> str:
        return sha256_bytes(canonical_bytes(self.model_dump(mode="json")))


class DurableRunDeclarationV2(DurableRunDeclarationV1):
    """Successor declaration carrying everything needed for a secret-free relaunch."""

    contract_version: Literal["DurableRunDeclaration/2.0"] = "DurableRunDeclaration/2.0"
    local_launch_profile: LocalRunLaunchProfileV1
    code_closure: LocalFileClosureV1
    input_closure: LocalFileClosureV1

    @model_validator(mode="after")
    def launch_profile_matches_bound_identity(self) -> "DurableRunDeclarationV2":
        profile = self.local_launch_profile
        if profile.command[0] != self.executable_ref:
            raise ValueError("local launch command disagrees with executable_ref")
        configuration_sha256 = sha256_bytes(canonical_bytes({"argv": profile.command[1:]}))
        environment_profile_sha256 = sha256_bytes(
            canonical_bytes(
                {
                    "cwd": profile.cwd,
                    "environment": profile.literal_environment(),
                    "artifact_roots": profile.artifact_roots,
                }
            )
        )
        changed = []
        if configuration_sha256 != self.configuration_sha256:
            changed.append("configuration_sha256")
        if environment_profile_sha256 != self.environment_profile_sha256:
            changed.append("environment_profile_sha256")
        if self.code_closure.identity_sha256() != self.code_revision:
            changed.append("code_revision")
        if self.input_closure.identity_sha256() != self.inputs_sha256:
            changed.append("inputs_sha256")
        if changed:
            raise ValueError(f"local launch profile disagrees with bound identity: {', '.join(changed)}")
        return self


class RunProcessIdentityV1(StrictModel):
    """Crash-recoverable process identity anchored by an inherited file lock."""

    contract_version: Literal["RunProcessIdentity/1.0"] = "RunProcessIdentity/1.0"
    run_id: str = Field(min_length=1, max_length=300)
    attempt_id: str = Field(min_length=1, max_length=300)
    pid: int = Field(gt=1)
    process_group_id: int = Field(gt=1)
    nonce: str = Field(pattern=r"^[0-9a-f]{64}$")
    lock_path: str = Field(min_length=1, max_length=4000, pattern=r"^[^\x00-\x1f\x7f]+$")
    record_path: str = Field(min_length=1, max_length=4000, pattern=r"^[^\x00-\x1f\x7f]+$")

    @field_validator("lock_path", "record_path")
    @classmethod
    def identity_paths_are_absolute(cls, value: str) -> str:
        if not Path(value).is_absolute() or ".." in Path(value).parts:
            raise ValueError("run-process identity paths must be absolute normalized paths")
        return value

    @model_validator(mode="after")
    def process_group_is_its_own_session(self) -> "RunProcessIdentityV1":
        if self.pid != self.process_group_id:
            raise ValueError("durable-run launcher must own its process group")
        return self


class RunProcessIdentityV2(StrictModel):
    """Crash-recoverable guardian identity with exact pre/post-gate environments."""

    contract_version: Literal["RunProcessIdentity/2.0"] = "RunProcessIdentity/2.0"
    run_id: str = Field(min_length=1, max_length=300)
    attempt_id: str = Field(min_length=1, max_length=300)
    pid: int = Field(gt=1)
    process_group_id: int = Field(gt=1)
    nonce: str = Field(pattern=r"^[0-9a-f]{64}$")
    lock_path: str = Field(min_length=1, max_length=4000, pattern=r"^[^\x00-\x1f\x7f]+$")
    record_path: str = Field(min_length=1, max_length=4000, pattern=r"^[^\x00-\x1f\x7f]+$")
    target_environment_path: str = Field(min_length=1, max_length=4000, pattern=r"^[^\x00-\x1f\x7f]+$")
    target_environment_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    launcher_environment_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")

    @field_validator("lock_path", "record_path", "target_environment_path")
    @classmethod
    def identity_paths_are_absolute(cls, value: str) -> str:
        if not Path(value).is_absolute() or ".." in Path(value).parts:
            raise ValueError("run-process identity paths must be absolute normalized paths")
        return value

    @model_validator(mode="after")
    def guardian_owns_the_managed_process_group(self) -> "RunProcessIdentityV2":
        if self.pid != self.process_group_id:
            raise ValueError("durable-run guardian must own its managed process group")
        return self


class RunAttemptStartV1(StrictModel):
    contract_version: Literal["RunAttemptStart/1.0"] = "RunAttemptStart/1.0"
    idempotency_key: str = Field(min_length=8, max_length=300, pattern=r"^[^\x00-\x1f\x7f]+$")
    executor_identity: str = Field(min_length=1, max_length=500, pattern=r"^[^\x00-\x1f\x7f]+$")
    owner_boot_id: str = Field(min_length=1, max_length=300, pattern=r"^[^\x00-\x1f\x7f]+$")
    executor_binding: dict[str, Any] = Field(default_factory=dict)
    checkpoint_artifact_id: str | None = Field(default=None, min_length=1)


class RunUnitResultV1(StrictModel):
    contract_version: Literal["RunUnitResult/1.0"] = "RunUnitResult/1.0"
    state: DurableRunUnitState
    output_sha256: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    failure_kind: str | None = Field(default=None, min_length=1, max_length=200)
    error_text: str | None = Field(default=None, max_length=20_000)

    @model_validator(mode="after")
    def state_is_terminal_and_explained(self) -> "RunUnitResultV1":
        if self.state not in {DurableRunUnitState.completed, DurableRunUnitState.refused, DurableRunUnitState.failed}:
            raise ValueError("run-unit results must be completed, refused, or failed")
        if self.state == DurableRunUnitState.completed:
            if self.failure_kind is not None or self.error_text is not None:
                raise ValueError("completed run units cannot carry failure information")
        elif self.failure_kind is None:
            raise ValueError("refused or failed run units require a failure kind")
        return self


class RunArtifactCreateV1(StrictModel):
    contract_version: Literal["RunArtifact/1.0"] = "RunArtifact/1.0"
    artifact_key: str = Field(pattern=r"^[a-zA-Z0-9][a-zA-Z0-9._:/-]{0,299}$")
    name: str = Field(min_length=1, max_length=300, pattern=r"^[^\x00-\x1f\x7f]+$")
    artifact_class: RunArtifactClass = RunArtifactClass.durable_evidence
    sensitive: bool = False
    media_type: str = Field(min_length=1, max_length=200, pattern=r"^[^\x00-\x1f\x7f]+$")
    byte_count: int = Field(ge=0)
    content_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    storage_locator: str = Field(min_length=1, max_length=4000, pattern=r"^[^\x00-\x1f\x7f]+$")
    regeneration: dict[str, Any] | None = None

    @model_validator(mode="after")
    def storage_and_lifecycle_are_bound(self) -> "RunArtifactCreateV1":
        if self.storage_locator.startswith("lattice:blob/") and self.storage_locator.removeprefix("lattice:blob/") != self.content_sha256:
            raise ValueError("Lattice CAS locator disagrees with run-artifact content identity")
        if self.artifact_class == RunArtifactClass.disposable and self.regeneration is None:
            raise ValueError("disposable run artifacts require a regeneration method")
        return self


class RunAttemptFinishV1(StrictModel):
    contract_version: Literal["RunAttemptFinish/1.0"] = "RunAttemptFinish/1.0"
    state: DurableRunAttemptState
    failure_kind: str | None = Field(default=None, min_length=1, max_length=200)
    error_text: str | None = Field(default=None, max_length=20_000)

    @model_validator(mode="after")
    def state_is_terminal_and_explained(self) -> "RunAttemptFinishV1":
        if self.state not in {DurableRunAttemptState.stopped, DurableRunAttemptState.failed, DurableRunAttemptState.completed, DurableRunAttemptState.orphaned}:
            raise ValueError("run attempts can finish only as stopped, failed, completed, or orphaned")
        if self.state in {DurableRunAttemptState.failed, DurableRunAttemptState.orphaned}:
            if self.failure_kind is None:
                raise ValueError("failed or orphaned run attempts require a failure kind")
        elif self.failure_kind is not None or self.error_text is not None:
            raise ValueError("only failed or orphaned run attempts can carry failure information")
        return self


class ProviderRoute(StrictModel):
    route_kind: Literal["execution", "historical-import"] = "execution"
    provider: Literal["anthropic", "openai", "google", "xai", "meta"]
    model: str = Field(min_length=1)
    harness: Literal["claude", "codex", "antigravity", "grok", "muse"]
    provider_profile_id: str | None = Field(default=None, pattern=r"^provider-profile:[0-9a-f]{64}$")
    effort: Literal["low", "medium", "high", "xhigh", "max", "ultra"] = "high"
    response_transport: Literal['structured', 'native-text'] = 'structured'
    execution_profile: Literal["compiled-fresh", "research-fresh", "workspace-agent", "workspace-confined", "native-continuation", "conversation-operator"] = "compiled-fresh"
    session_policy: Literal["fresh", "visible_native_continuation"] = "fresh"
    continuation_mode: Literal["resume", "fork"] | None = None
    native_parent_invocation_id: str | None = None
    native_session_id: str | None = Field(default=None, pattern=r"^[0-9a-fA-F-]{36}$")
    tools: list[str] = Field(default_factory=list)
    permissions: list[str] = Field(default_factory=list)
    workspace: str | None = None
    sandbox: Literal["read-only", "workspace-write", "provider-permissions"] = "read-only"
    approval_policy: Literal["never", "on-request"] = "never"
    network_policy: Literal["disabled", "provider_managed", "declared_allowlist"] = "disabled"

    @model_validator(mode="after")
    def provider_matches_official_harness(self) -> "ProviderRoute":
        expected = {"anthropic": "claude", "openai": "codex", "google": "antigravity", "xai": "grok", "meta": "muse"}
        if expected[self.provider] != self.harness:
            raise ValueError(f"{self.provider} is qualified only through {expected[self.provider]}")
        if self.route_kind == "historical-import":
            if self.response_transport != 'structured':
                raise ValueError('historical imports cannot claim a native response transport')
            if self.provider_profile_id is not None:
                raise ValueError("historical imports cannot claim a current executable provider profile")
            if not self.model.startswith("historical-"):
                raise ValueError("historical imports must name their unverified historical model explicitly")
            if self.execution_profile != "compiled-fresh" or self.session_policy != "fresh" or self.continuation_mode is not None or self.native_parent_invocation_id is not None or self.native_session_id is not None or self.tools or self.permissions or self.workspace is not None or self.sandbox != "read-only" or self.approval_policy != "never" or self.network_policy != "disabled":
                raise ValueError("historical imports cannot carry executable authority")
            return self
        from .execution import route_adapter
        try:
            profile = route_adapter(self.model_dump(mode='json'))
        except RuntimeError as error:
            raise ValueError(str(error)) from error
        if self.provider == 'anthropic' and self.effort not in profile.supported_efforts:
            raise ValueError(f"Claude Code does not accept effort {self.effort!r}")
        if self.provider_profile_id is None:
            self.provider_profile_id = profile.profile_id
        elif self.provider_profile_id != profile.profile_id:
            raise ValueError("provider profile identity disagrees with provider, harness, and model")
        if self.response_transport == 'native-text' and self.execution_profile not in profile.qualified_profiles:
            raise ValueError('response transport does not admit this execution profile')
        native = self.execution_profile == "native-continuation"
        if native:
            if self.session_policy != "visible_native_continuation":
                raise ValueError("native continuation requires visible_native_continuation session policy")
            if self.continuation_mode is None or self.native_parent_invocation_id is None:
                raise ValueError("native continuation requires an explicit parent and resume or fork mode")
        elif self.session_policy != "fresh" or self.continuation_mode is not None or self.native_parent_invocation_id is not None or self.native_session_id is not None:
            raise ValueError("only native continuation may carry provider-session ancestry")
        return self


def execution_policy(route: dict[str, Any]) -> dict[str, Any]:
    """Project a stored Lattice route into the enforceable execution-policy surface."""

    execution_profile = route.get("execution_profile", "native-continuation" if route.get("session_policy") == "visible_native_continuation" else "compiled-fresh")
    return {
        "execution_profile": execution_profile,
        "session_policy": route.get("session_policy", "visible_native_continuation" if execution_profile == "native-continuation" else "fresh"),
        "continuation_mode": route.get("continuation_mode"),
        "native_session_id": route.get("native_session_id"),
        "tools": route.get("tools", []),
        "permissions": route.get("permissions", []),
        "workspace": route.get("workspace"),
        "sandbox": route.get("sandbox", "read-only"),
        "approval_policy": route.get("approval_policy", "never"),
        "network_policy": route.get("network_policy", "disabled"),
    }


class DirectActorBinding(StrictModel):
    kind: Literal["direct"] = "direct"


class RoleSessionActorBinding(StrictModel):
    kind: Literal["role-session"] = "role-session"
    role_session_id: str = Field(min_length=1)


ActorBindingV1 = Annotated[DirectActorBinding | RoleSessionActorBinding, Field(discriminator="kind")]


class ProjectCreate(StrictModel):
    title: str = Field(min_length=1, max_length=300)
    purpose: str = Field(default="", max_length=20_000)
    workflow_pack: str | None = None


class RoleCreate(StrictModel):
    name: str = Field(min_length=1, max_length=120)
    instructions: str = Field(min_length=1, max_length=100_000)
    incentives: list[str] = Field(default_factory=list)
    authority_limits: list[str] = Field(default_factory=list)


class RoleSessionCreate(StrictModel):
    project_id: str = Field(min_length=1)
    role_id: str = Field(min_length=1)
    label: str = Field(min_length=1, max_length=200)


class RouteAmendmentRequest(StrictModel):
    source_invocation_id: str = Field(min_length=1)
    proposed_route: ProviderRoute
    reason: str = Field(min_length=1, max_length=4000)
    failure_evidence_block_id: str = Field(min_length=1)
    qualification_evidence_block_id: str = Field(min_length=1)
    route_scope_sets: list[list[str]] = Field(min_length=1, max_length=16)

    @field_validator("route_scope_sets")
    @classmethod
    def route_scopes_are_exact_and_canonical(cls, value: list[list[str]]) -> list[list[str]]:
        canonical: list[list[str]] = []
        for scope_refs in value:
            if not scope_refs or len(scope_refs) > 16:
                raise ValueError("each route scope must contain one to sixteen identities")
            if len(scope_refs) != len(set(scope_refs)) or scope_refs != sorted(scope_refs):
                raise ValueError("route scope identities must be unique and lexically ordered")
            if any(not item or len(item) > 500 or any(ord(char) < 32 or ord(char) == 127 for char in item) for item in scope_refs):
                raise ValueError("route scope identities must be printable")
            canonical.append(scope_refs)
        if len({tuple(item) for item in canonical}) != len(canonical) or canonical != sorted(canonical):
            raise ValueError("route scope sets must be unique and lexically ordered")
        return value


class RouteAmendmentDecision(StrictModel):
    decision: Literal["approve", "resume-current"]
    note: str = Field(min_length=1, max_length=4000)


class NativeToolActionV1(StrictModel):
    """Exact native callback data; descriptions and suggestions confer no authority."""

    tool_use_id: str = Field(min_length=1, max_length=256)
    tool_name: str = Field(min_length=1, max_length=256)
    tool_input: dict[str, Any]
    context: dict[str, Any] = Field(default_factory=dict)

    @field_validator("tool_use_id", "tool_name")
    @classmethod
    def native_identity_is_printable(cls, value: str) -> str:
        if any(ord(character) < 32 or ord(character) == 127 for character in value):
            raise ValueError("native action identities must be printable")
        return value


class NativeApprovalDecisionV1(StrictModel):
    request_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    decision: Literal["allow", "deny"]
    note: str = Field(default="", max_length=4000)


class RolePinCreate(RoleCreate):
    """Create a future role from an exact completed conversational demonstration."""

    session_label: str = Field(min_length=1, max_length=200)


class ContextBlockCreate(StrictModel):
    project_id: str
    semantic_type: str = Field(min_length=1, max_length=120)
    content: str
    status: BlockStatus = BlockStatus.active
    producing_invocation_id: str | None = None
    source_ref: str | None = None
    source_sha256: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    authority: str = "operator"
    evidence_level: str = "assertion"
    sensitivity: Literal["private", "shareable", "public"] = "private"
    transformation: dict[str, Any] | None = None

    @model_validator(mode="after")
    def exact_external_sources_are_bound(self) -> "ContextBlockCreate":
        if (self.source_ref is None) != (self.source_sha256 is None):
            raise ValueError("external context sources require both ref and exact SHA-256")
        return self


class ContextSelection(StrictModel):
    block_id: str
    disposition: BlockDisposition = BlockDisposition.selected
    plane: Literal["instruction", "knowledge", "state", "ancestry", "current_prompt"]
    label: str = Field(min_length=1, max_length=200)
    derived_from_block_ids: list[str] = Field(default_factory=list, max_length=1000)
    reason: str | None = None
    presentation: Literal["assistant"] | None = None

    @model_validator(mode="after")
    def assistant_presentation_selects_an_exact_reply(self) -> "ContextSelection":
        if self.presentation and (
            self.plane != "ancestry" or self.disposition != BlockDisposition.selected or self.derived_from_block_ids
        ):
            raise ValueError("assistant presentation requires a directly selected parent reply")
        return self

    @model_serializer(mode="wrap")
    def omit_default_presentation(self, serialize):
        fields = serialize(self)
        if self.presentation is None:
            fields.pop("presentation", None)
        return fields

    @field_validator("label")
    @classmethod
    def label_is_single_line_and_unambiguous(cls, value: str) -> str:
        if any(ord(char) < 32 or ord(char) == 127 for char in value) or "<<<" in value:
            raise ValueError("context labels cannot contain controls or Lattice framing tokens")
        return value

    @field_validator("derived_from_block_ids")
    @classmethod
    def derivation_sources_are_unique(cls, value: list[str]) -> list[str]:
        if len(value) != len(set(value)):
            raise ValueError("derived context source IDs must be unique")
        return value


def standard_response_contract() -> dict[str, Any]:
    """Return the only response envelope the current persistence layer can preserve losslessly."""
    return {
        "type": "object",
        "additionalProperties": False,
        "required": ["response", "artifacts"],
        "properties": {
            "response": {"type": "string", "maxLength": 67_108_864},
            "artifacts": {
                "type": "array",
                "maxItems": 256,
                "items": {
                    "type": "object",
                    "additionalProperties": False,
                    "required": ["name", "media_type", "content"],
                    "properties": {
                        "name": {"type": "string", "minLength": 1, "maxLength": 300},
                        "media_type": {"type": "string", "minLength": 1, "maxLength": 200},
                        "content": {"type": "string", "maxLength": 67_108_864},
                    },
                },
            },
        },
    }


class OutputContractV2(StrictModel):
    """Lossless result shape requested by a caller.

    Structured routes receive a JSON Schema. Explicit native-text routes
    accept native terminal prose and construct the persistence envelope locally.
    Text and Markdown retain exact UTF-8 content and a content-addressed artifact.
    """

    contract_version: Literal["OutputContract/2.0"] = "OutputContract/2.0"
    mode: Literal["conversation", "json", "text", "markdown"] = "conversation"
    json_schema: dict[str, Any] | None = None
    media_type: str | None = Field(default=None, min_length=1, max_length=200)

    @model_validator(mode="after")
    def mode_has_exact_payload_contract(self) -> "OutputContractV2":
        if self.mode == "json":
            if self.json_schema is None:
                raise ValueError("JSON output requires an arbitrary strict JSON Schema")
            if self.media_type not in {None, "application/json"}:
                raise ValueError("JSON output media type is application/json")
            self.media_type = "application/json"
        elif self.json_schema is not None:
            raise ValueError(f"{self.mode} output cannot carry a JSON payload schema")
        elif self.mode == "markdown":
            if self.media_type not in {None, "text/markdown"}:
                raise ValueError("Markdown output media type is text/markdown")
            self.media_type = "text/markdown"
        elif self.mode == "text":
            if self.media_type not in {None, "text/plain"}:
                raise ValueError("text output media type is text/plain")
            self.media_type = "text/plain"
        elif self.media_type is not None:
            raise ValueError("conversation output uses its response-and-artifacts envelope")
        return self

    def provider_schema(self) -> dict[str, Any]:
        if self.mode == "conversation":
            return standard_response_contract()
        if self.mode == "json":
            assert self.json_schema is not None
            return {
                "type": "object",
                "additionalProperties": False,
                "required": ["payload"],
                "properties": {"payload": self.json_schema},
            }
        return {
            "type": "object",
            "additionalProperties": False,
            "required": ["content"],
            "properties": {"content": {"type": "string", "maxLength": 67_108_864}},
        }

    @classmethod
    def from_stored(cls, value: dict[str, Any]) -> "OutputContractV2":
        if value == standard_response_contract():
            return cls()
        return cls.model_validate(value)


def validate_stored_output_contract(value: dict[str, Any]) -> dict[str, Any]:
    """Accept the exact legacy envelope or a versioned OutputContract/2.0."""

    try:
        OutputContractV2.from_stored(value)
    except ValidationError as error:
        raise ValueError("output must use the lossless response-and-artifacts envelope or OutputContract/2.0") from error
    return value


class DraftCreate(StrictModel):
    project_id: str
    actor_binding: ActorBindingV1 | None = None
    role_session_id: str | None = None
    # Context-only invocations and exact historical imports can legitimately carry
    # an empty visible prompt. Presence is represented by the block, not its length.
    prompt: str = Field(max_length=1_000_000)
    route: ProviderRoute
    selections: list[ContextSelection] = Field(default_factory=list, max_length=1000)
    parent_invocation_ids: list[str] = Field(default_factory=list, max_length=32)
    relation: EdgeRelation = EdgeRelation.responds_to
    context_mode: Literal["standard", "explicit"] = "standard"
    response_schema: dict[str, Any] = Field(default_factory=standard_response_contract)

    @field_validator("parent_invocation_ids")
    @classmethod
    def parents_are_unique(cls, value: list[str]) -> list[str]:
        if len(value) != len(set(value)):
            raise ValueError("parent invocation IDs must be unique")
        return value

    @model_validator(mode="after")
    def explicit_context_is_complete(self) -> "DraftCreate":
        if self.actor_binding is None:
            if self.role_session_id is None:
                raise ValueError("drafts require an explicit direct or role-session actor binding")
            self.actor_binding = RoleSessionActorBinding(role_session_id=self.role_session_id)
        elif isinstance(self.actor_binding, DirectActorBinding):
            if self.role_session_id is not None:
                raise ValueError("direct actor bindings cannot carry a role session")
        else:
            if self.role_session_id is not None and self.role_session_id != self.actor_binding.role_session_id:
                raise ValueError("role session compatibility field disagrees with actor binding")
            self.role_session_id = self.actor_binding.role_session_id
        if self.context_mode == "explicit":
            prompts = [item for item in self.selections if item.plane == "current_prompt"]
            if len(prompts) != 1 or prompts[0].disposition != BlockDisposition.selected:
                raise ValueError("explicit context requires exactly one directly selected current-prompt block")
        return self

    @field_validator("response_schema")
    @classmethod
    def response_contract_is_losslessly_supported(cls, value: dict[str, Any]) -> dict[str, Any]:
        return validate_stored_output_contract(value)


class DraftPatch(StrictModel):
    expected_revision: int = Field(ge=1)
    prompt: str | None = Field(default=None, min_length=1, max_length=1_000_000)
    route: ProviderRoute | None = None
    selections: list[ContextSelection] | None = Field(default=None, max_length=1000)
    parent_invocation_ids: list[str] | None = Field(default=None, max_length=32)

    @field_validator("parent_invocation_ids")
    @classmethod
    def parents_are_unique_when_replaced(cls, value: list[str] | None) -> list[str] | None:
        if value is not None and len(value) != len(set(value)):
            raise ValueError("parent invocation IDs must be unique")
        return value


class ContextAssemblyV1(StrictModel):
    """The route-neutral semantic context shared by one or more invocations."""

    project_id: str = Field(min_length=1)
    actor_binding: ActorBindingV1 = Field(default_factory=DirectActorBinding)
    prompt: str = Field(max_length=1_000_000)
    selections: list[ContextSelection] = Field(default_factory=list, max_length=1000)
    parent_invocation_ids: list[str] = Field(default_factory=list, max_length=32)
    relation: EdgeRelation = EdgeRelation.responds_to
    context_mode: Literal["standard", "explicit"] = "standard"
    response_schema: dict[str, Any] = Field(default_factory=standard_response_contract)

    @field_validator("parent_invocation_ids")
    @classmethod
    def assembly_parents_are_unique(cls, value: list[str]) -> list[str]:
        if len(value) != len(set(value)):
            raise ValueError("parent invocation IDs must be unique")
        return value

    @model_validator(mode="after")
    def assembly_context_is_complete(self) -> "ContextAssemblyV1":
        if self.context_mode == "explicit":
            prompts = [item for item in self.selections if item.plane == "current_prompt"]
            if len(prompts) != 1 or prompts[0].disposition != BlockDisposition.selected:
                raise ValueError("explicit context requires exactly one directly selected current-prompt block")
        validate_stored_output_contract(self.response_schema)
        return self


GUARDED_MATERIAL_OPERATION = "guarded-materials-model:"


class MaterialDispatchAuthorityV1(StrictModel):
    """Exact retained Materials request a provider worker must reopen before launch."""

    contract_version: Literal["MaterialDispatchAuthority/1.0"] = "MaterialDispatchAuthority/1.0"
    version_id: str = Field(pattern=r"^mver_[0-9a-f]{64}$")
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    scopes: list[Annotated[str, Field(min_length=1, max_length=128, pattern=r"^[^\x00-\x1f\x7f]+$")]] = Field(min_length=1, max_length=128)

    @field_validator("scopes")
    @classmethod
    def scopes_are_unique(cls, value: list[str]) -> list[str]:
        if len(value) != len(set(value)):
            raise ValueError("material authority scopes must be unique")
        return value


class ExecutionSubmissionV1(StrictModel):
    """Atomic direct-call contract shared by the service, CLI, and clients."""

    contract_version: Literal["ExecutionSubmission/1.0"] = "ExecutionSubmission/1.0"
    external_project_key: str = Field(min_length=1, max_length=300, pattern=r"^[^\x00-\x1f\x7f]+$")
    operation_key: str = Field(min_length=1, max_length=300, pattern=r"^[^\x00-\x1f\x7f]+$")
    actor: str = Field(min_length=1, max_length=200, pattern=r"^[^\x00-\x1f\x7f]+$")
    workflow_role: str | None = Field(default=None, min_length=1, max_length=200, pattern=r"^[^\x00-\x1f\x7f]+$")
    prompt: str = Field(max_length=1_000_000)
    context_block_ids: list[str] = Field(default_factory=list, max_length=1000)
    parent_invocation_ids: list[str] = Field(default_factory=list, max_length=32)
    route: ProviderRoute
    output_contract: OutputContractV2 = Field(default_factory=OutputContractV2)
    idempotency_key: str = Field(min_length=8, max_length=300)
    material_authority: MaterialDispatchAuthorityV1 | None = None

    @model_serializer(mode="wrap")
    def serialize_submission(self, handler):
        body = handler(self)
        if self.material_authority is None:
            # Existing external reservations hash the original field roster.
            body.pop("material_authority", None)
        return body

    @model_validator(mode="after")
    def identities_and_references_are_unique(self) -> "ExecutionSubmissionV1":
        if len(self.context_block_ids) != len(set(self.context_block_ids)):
            raise ValueError("submission context block IDs must be unique")
        if len(self.parent_invocation_ids) != len(set(self.parent_invocation_ids)):
            raise ValueError("submission parent invocation IDs must be unique")
        guarded = self.operation_key.startswith(GUARDED_MATERIAL_OPERATION)
        if guarded and self.material_authority is None:
            raise ValueError("guarded material operation requires its retained source authority")
        if self.material_authority is not None and (
            self.external_project_key != "octopus.model-execution" or self.actor != "octopus.materials"
            or not re.fullmatch(r"(?:guarded-)?materials-model:[0-9a-f]{64}", self.operation_key)
            or self.context_block_ids or self.parent_invocation_ids
            or self.route.execution_profile != "compiled-fresh"
        ):
            raise ValueError("material authority requires a standalone compiled Octopus Materials effect")
        return self


class ExternalOperationWithdrawalRequestV1(StrictModel):
    contract_version: Literal["ExternalOperationWithdrawalRequest/1.0"] = "ExternalOperationWithdrawalRequest/1.0"
    external_project_key: str = Field(min_length=1, max_length=300, pattern=r"^[^\x00-\x1f\x7f]+$")
    operation_key: str = Field(min_length=1, max_length=300, pattern=r"^[^\x00-\x1f\x7f]+$")
    expected_request_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    reason: str = Field(min_length=1, max_length=4000)

    @field_validator("reason")
    @classmethod
    def reason_is_not_blank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("withdrawal reason must not be blank")
        return value


class ExternalOperationWithdrawalV1(StrictModel):
    contract_version: Literal["ExternalOperationWithdrawal/1.0"] = "ExternalOperationWithdrawal/1.0"
    state: Literal["withdrawn"] = "withdrawn"
    invocation_id: None = None
    receipt: dict[str, Any]


class ExecutionResultV1(StrictModel):
    contract_version: Literal["ExecutionResult/1.0"] = "ExecutionResult/1.0"
    external_project_key: str
    operation_key: str
    project_id: str
    invocation_id: str
    attempt_id: str | None = None
    state: InvocationState
    terminal_kind: str | None = None
    typed_failure: str | None = None
    output_block_id: str | None = None
    output_sha256: str | None = None
    output_artifact_ids: list[str] = Field(default_factory=list)
    manifest_sha256: str
    journal_receipt: dict[str, Any] | None = None
    provider_attestation: dict[str, Any]
    material_authority: MaterialDispatchAuthorityV1 | None = None

    @model_serializer(mode="wrap")
    def serialize_result(self, handler):
        body = handler(self)
        if self.material_authority is None:
            body.pop("material_authority", None)
        return body


class HistoricalExecutionFileV1(StrictModel):
    relative_path: str = Field(min_length=1, max_length=1000, pattern=r"^[^\x00-\x1f\x7f]+$")
    content_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    byte_count: int = Field(ge=0)
    file_type: Literal["regular", "symlink"] = "regular"

    @field_validator("relative_path")
    @classmethod
    def path_is_relative_and_contained(cls, value: str) -> str:
        if value.startswith(("/", "\\")) or ".." in value.replace("\\", "/").split("/"):
            raise ValueError("historical execution file paths must be relative and contained")
        return value


class HistoricalExecutionImportV1(StrictModel):
    contract_version: Literal["HistoricalExecutionImport/1.0"] = "HistoricalExecutionImport/1.0"
    external_project_key: str = Field(min_length=1, max_length=300, pattern=r"^[^\x00-\x1f\x7f]+$")
    operation_key: str = Field(min_length=1, max_length=300, pattern=r"^[^\x00-\x1f\x7f]+$")
    source_ref: str = Field(min_length=1, max_length=4000, pattern=r"^[^\x00-\x1f\x7f]+$")
    source_census_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    files: list[HistoricalExecutionFileV1] = Field(max_length=10000)
    provider: str | None = Field(default=None, max_length=100)
    model: str | None = Field(default=None, max_length=200)
    original_invocation_id: str | None = Field(default=None, max_length=300)
    terminal_state: str | None = Field(default=None, max_length=100)

    @model_validator(mode="after")
    def census_is_unique(self) -> "HistoricalExecutionImportV1":
        paths = [item.relative_path for item in self.files]
        if len(paths) != len(set(paths)):
            raise ValueError("historical execution file paths must be unique")
        canonical_files = [item.model_dump(mode="json", exclude_unset=True) for item in sorted(self.files, key=lambda item: item.relative_path)]
        encoded = json.dumps(canonical_files, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
        if hashlib.sha256(encoded).hexdigest() != self.source_census_sha256:
            raise ValueError("historical execution census hash does not bind its exact file inventory")
        if not self.files and self.terminal_state != "incomplete-empty":
            raise ValueError("an empty historical directory must be represented as incomplete-empty")
        return self


class HistoricalExecutionImportResultV1(StrictModel):
    contract_version: Literal["HistoricalExecutionImportResult/1.0"] = "HistoricalExecutionImportResult/1.0"
    import_id: str
    external_project_key: str
    project_id: str
    operation_key: str
    source_ref: str
    source_census_sha256: str
    imported_at: str


class InvocationSpecV1(StrictModel):
    spec_id: str = Field(pattern=r"^[a-zA-Z0-9][a-zA-Z0-9._-]{0,119}$")
    assembly: ContextAssemblyV1
    route: ProviderRoute
    concern_refs: list[str] = Field(default_factory=list, max_length=100)
    route_scope_refs: list[str] = Field(default_factory=list, max_length=16)

    @field_validator("concern_refs")
    @classmethod
    def concerns_are_unique_and_printable(cls, value: list[str]) -> list[str]:
        if len(value) != len(set(value)):
            raise ValueError("invocation concern identities must be unique")
        if any(not item or len(item) > 500 or any(ord(char) < 32 or ord(char) == 127 for char in item) for item in value):
            raise ValueError("invocation concern identities must be printable")
        return value

    @field_validator("route_scope_refs")
    @classmethod
    def route_scopes_are_unique_printable_and_canonical(cls, value: list[str]) -> list[str]:
        if len(value) != len(set(value)) or value != sorted(value):
            raise ValueError("invocation route scope identities must be unique and lexically ordered")
        if any(not item or len(item) > 500 or any(ord(char) < 32 or ord(char) == 127 for char in item) for item in value):
            raise ValueError("invocation route scope identities must be printable")
        return value


class InvocationBatchPreviewV1(StrictModel):
    batch_id: str = Field(pattern=r"^batch_[0-9a-f]{32}$")
    specifications: list[InvocationSpecV1] = Field(min_length=1, max_length=16)

    @model_validator(mode="after")
    def batch_is_one_project_with_unique_members(self) -> "InvocationBatchPreviewV1":
        spec_ids = [item.spec_id for item in self.specifications]
        if len(spec_ids) != len(set(spec_ids)):
            raise ValueError("batch specification IDs must be unique")
        if len({item.assembly.project_id for item in self.specifications}) != 1:
            raise ValueError("one invocation batch cannot cross projects")
        return self


class InvocationBatchCreateV1(InvocationBatchPreviewV1):
    idempotency_key: str = Field(min_length=8, max_length=200)
    expected_preview_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    confirmed_reason_sha256s: list[str] = Field(default_factory=list, max_length=100, min_length=0)

    @field_validator("confirmed_reason_sha256s")
    @classmethod
    def confirmations_are_unique(cls, value: list[str]) -> list[str]:
        if len(value) != len(set(value)):
            raise ValueError("confirmation reason identities must be unique")
        return value


class InvocationBatchReceiptV1(StrictModel):
    batch_id: str
    project_id: str
    request_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    preview_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    invocation_ids: list[str] = Field(min_length=1, max_length=16)
    manifest_sha256s: list[str] = Field(min_length=1, max_length=16)
    assembly_sha256s: list[str] = Field(min_length=1, max_length=16)
    generated_object: dict[str, Any]
    receipt_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")


class DerivedTextBlockCreate(StrictModel):
    project_id: str
    source_block_id: str = Field(min_length=1)
    start_byte: int = Field(ge=0)
    end_byte: int = Field(gt=0)
    semantic_type: str = Field(default="exact-excerpt", min_length=1, max_length=120)
    sensitivity: Literal["private", "shareable", "public"] | None = None

    @model_validator(mode="after")
    def excerpt_range_is_forward(self) -> "DerivedTextBlockCreate":
        if self.end_byte <= self.start_byte:
            raise ValueError("excerpt end byte must follow its start byte")
        return self


class EpisodeCreate(StrictModel):
    project_id: str
    name: str = Field(min_length=1, max_length=300)
    parent_episode_id: str | None = None
    anchor_type: Literal["invocation", "context-block", "artifact"]
    anchor_id: str = Field(min_length=1)


class EpisodeMemberCreate(StrictModel):
    object_type: Literal["invocation", "context-block", "artifact"]
    object_id: str = Field(min_length=1)


_EXECUTE_KEY_LIMIT = 200


class ExecuteRequest(StrictModel):
    idempotency_key: str = Field(min_length=8, max_length=_EXECUTE_KEY_LIMIT)

    @classmethod
    def for_external_submission(cls, idempotency_key: str) -> ExecuteRequest:
        key = f"external:{idempotency_key}"
        if len(key) > _EXECUTE_KEY_LIMIT:
            # Keep existing keys verbatim. The separate digest namespace
            # avoids collisions with a literal external key of that spelling.
            key = f"external-sha256:{sha256_bytes(idempotency_key.encode('utf-8'))}"
        return cls(idempotency_key=key)


class TagRequest(StrictModel):
    concern_ref: str = Field(min_length=1, max_length=500, pattern=r"^[^\x00-\x1f\x7f]+$")
    label: str = Field(min_length=1, max_length=300)


class SliceQuery(StrictModel):
    concern_ref: str | None = Field(default=None, min_length=1, max_length=500, pattern=r"^[^\x00-\x1f\x7f]+$")
    object_types: list[Literal["invocation", "context-block", "artifact"]] = Field(default_factory=lambda: ["invocation"], min_length=1)

    @field_validator("object_types")
    @classmethod
    def object_types_are_unique(cls, value: list[str]) -> list[str]:
        if len(value) != len(set(value)):
            raise ValueError("slice object types must be unique")
        return value


class SliceCreate(StrictModel):
    project_id: str
    scope: Literal["project", "global"] = "project"
    name: str = Field(min_length=1, max_length=300)
    query: SliceQuery
    external_ref: str | None = Field(default=None, min_length=1, max_length=500, pattern=r"^[^\x00-\x1f\x7f]+$")

    @model_validator(mode="after")
    def external_identities_are_global(self) -> "SliceCreate":
        if self.external_ref is not None and self.scope != "global":
            raise ValueError("externally addressable Lattice slices must be global")
        if self.external_ref is not None and self.query.concern_ref != self.external_ref:
            raise ValueError("external slice identity must equal its concern query")
        if self.scope == "global" and self.query.concern_ref is None:
            raise ValueError("global Lattice slices require an exact concern query")
        return self


class ImportConversationRequest(StrictModel):
    project_id: str
    conversation_id: str = Field(min_length=1)
    provider: str = Field(min_length=1)


class ContextModuleMode(StrEnum):
    manual = "manual"
    project_default = "project_default"
    # Read compatibility for workflow packs and databases authored before
    # project-scoped defaults became available.
    role_default = "role_default"
    workflow_required = "workflow_required"


class ContextModuleDefinition(StrictModel):
    module_id: str = Field(pattern=r"^[a-z][a-z0-9.-]*$")
    version: int = Field(ge=1)
    mode: ContextModuleMode
    capabilities: list[str] = Field(default_factory=list)
    source_kind: Literal["file", "octopus", "surface", "http_readonly"]
    configuration: dict[str, Any]


class WorkflowRoleDefinition(StrictModel):
    role_id: str = Field(pattern=r"^[a-z][a-z0-9-]*$")
    name: str = Field(min_length=1, max_length=120)
    provider: Literal["anthropic", "openai", "google", "xai", "meta", "local", "operator"]
    harness: Literal["claude", "codex", "antigravity", "grok", "muse"] | None = None
    allowed_models: list[str] = Field(default_factory=list)
    authority: str = Field(min_length=1)
    instructions: str | None = Field(default=None, min_length=1, max_length=100_000)

    @model_validator(mode="after")
    def execution_boundary_is_explicit(self) -> "WorkflowRoleDefinition":
        expected = {"anthropic": "claude", "openai": "codex", "google": "antigravity", "xai": "grok", "meta": "muse"}
        if self.provider in expected and self.harness != expected[self.provider]:
            raise ValueError(f"{self.provider} workflow roles require the {expected[self.provider]} harness")
        if self.provider in {"local", "operator"} and self.harness is not None:
            raise ValueError("local and operator workflow roles cannot declare a model harness")
        return self


class FreezePayloadFieldAction(StrictModel):
    type: Literal["freeze_payload_field"]
    field: str = Field(min_length=1)


class InvokeRoleAction(StrictModel):
    type: Literal["invoke_role"]
    role_id: str = Field(pattern=r"^[a-z][a-z0-9-]*$")
    prompt: str = Field(min_length=1, max_length=100_000)
    exclude_payload_block_field: str | None = None


class WorkflowTriggerDefinition(StrictModel):
    trigger: str = Field(pattern=r"^[a-z][a-z0-9-]*$")
    required_action: str = Field(min_length=1)
    automatic: bool
    action: FreezePayloadFieldAction | InvokeRoleAction = Field(discriminator="type")


class WorkflowEvidenceRequirement(StrictModel):
    issuer_kind: Literal["workflow-engine", "workflow-adapter", "invocation", "context-module", "importer", "system"]
    semantic_type: str | None = Field(default=None, min_length=1, max_length=120)
    authority: str | None = Field(default=None, min_length=1, max_length=200)
    evidence_level: str | None = Field(default=None, min_length=1, max_length=200)
    status: BlockStatus | None = None
    provenance: Literal["current_workflow_blackboard"] | None = None
    minimum_count: int = Field(default=1, ge=1, le=1000)
    after_current_state_entry: bool = False

    @model_validator(mode="after")
    def requirement_has_a_truth_predicate(self) -> "WorkflowEvidenceRequirement":
        if self.semantic_type is None and self.authority is None and self.evidence_level is None and self.status is None and self.provenance is None and not self.after_current_state_entry:
            raise ValueError("workflow evidence requirements must constrain observable block truth")
        return self


class WorkflowTerminalOutputRequirement(StrictModel):
    workflow_role_key: str = Field(pattern=r"^[a-z][a-z0-9-]*$")
    invocation_states: list[Literal["succeeded", "imported"]] = Field(default_factory=lambda: ["succeeded"], min_length=1)
    minimum_count: int = Field(default=1, ge=1, le=1000)
    after_current_state_entry: bool = True

    @field_validator("invocation_states")
    @classmethod
    def states_are_unique(cls, value: list[str]) -> list[str]:
        if len(value) != len(set(value)):
            raise ValueError("workflow terminal output states must be unique")
        return value


class WorkflowTransitionDefinition(StrictModel):
    from_state: str = Field(alias="from", min_length=1)
    to_state: str = Field(alias="to", min_length=1)
    trigger: str | None = None
    requires_completed_trigger: str | None = None
    minimum_evidence_blocks: int = Field(default=0, ge=0, le=1000)
    maximum_evidence_blocks: int | None = Field(default=None, ge=0, le=1000)
    minimum_terminal_invocation_outputs: int = Field(default=0, ge=0, le=1000)
    terminal_outputs_after_current_state_entry: bool = False
    terminal_output_requirements: list[WorkflowTerminalOutputRequirement] = Field(default_factory=list)
    evidence_requirements: list[WorkflowEvidenceRequirement] = Field(default_factory=list)

    @model_validator(mode="after")
    def terminal_outputs_are_part_of_evidence(self) -> "WorkflowTransitionDefinition":
        if self.maximum_evidence_blocks is not None and self.maximum_evidence_blocks < self.minimum_evidence_blocks:
            raise ValueError("maximum workflow evidence cannot be below minimum evidence")
        if self.minimum_terminal_invocation_outputs > self.minimum_evidence_blocks:
            raise ValueError("terminal invocation evidence cannot exceed total evidence")
        if self.evidence_requirements and self.minimum_evidence_blocks < max(item.minimum_count for item in self.evidence_requirements):
            raise ValueError("typed evidence requirements cannot exceed total evidence")
        if self.terminal_output_requirements and self.minimum_evidence_blocks < max(item.minimum_count for item in self.terminal_output_requirements):
            raise ValueError("typed terminal output requirements cannot exceed total evidence")
        return self


class WorkflowCommandArgument(StrictModel):
    key: str = Field(pattern=r"^[a-z][a-z0-9_]*$")
    label: str = Field(min_length=1, max_length=120)
    value_type: Literal["string", "integer", "json", "file"] = "string"
    required: bool = True
    default: Any | None = None
    minimum: int | None = None
    maximum: int | None = None
    max_bytes: int | None = Field(default=None, ge=1, le=64 * 1024 * 1024)

    @model_validator(mode="after")
    def default_and_bounds_match_declared_type(self) -> "WorkflowCommandArgument":
        if self.value_type != "integer" and (self.minimum is not None or self.maximum is not None):
            raise ValueError("workflow argument bounds apply only to integers")
        if self.value_type != "file" and self.max_bytes is not None:
            raise ValueError("workflow argument max_bytes applies only to files")
        if self.minimum is not None and self.maximum is not None and self.minimum > self.maximum:
            raise ValueError("workflow argument minimum exceeds maximum")
        if self.default is not None:
            if self.value_type in {"string", "file"} and not isinstance(self.default, str):
                raise ValueError("workflow string argument has a non-string default")
            if self.value_type == "integer" and (not isinstance(self.default, int) or isinstance(self.default, bool)):
                raise ValueError("workflow integer argument has a non-integer default")
            if self.value_type == "integer" and self.minimum is not None and self.default < self.minimum:
                raise ValueError("workflow integer default is below minimum")
            if self.value_type == "integer" and self.maximum is not None and self.default > self.maximum:
                raise ValueError("workflow integer default exceeds maximum")
        return self


class WorkflowCommandDefinition(StrictModel):
    operation: str = Field(pattern=r"^[a-z][a-z0-9-]*$")
    label: str = Field(min_length=1, max_length=120)
    description: str = Field(min_length=1, max_length=1000)
    authority: Literal["read", "write", "provider_transmission"]
    arguments: list[WorkflowCommandArgument] = Field(default_factory=list)

    @model_validator(mode="after")
    def argument_keys_are_unique(self) -> "WorkflowCommandDefinition":
        keys = [item.key for item in self.arguments]
        if len(keys) != len(set(keys)):
            raise ValueError("workflow command argument keys must be unique")
        return self


class WorkflowSelectorField(StrictModel):
    key: str = Field(pattern=r"^[a-z][a-z0-9_]*$")
    label: str = Field(min_length=1, max_length=120)
    value_type: Literal["string", "integer"] = "string"
    required: bool = True
    default: str | int | None = None

    @model_validator(mode="after")
    def default_matches_declared_type(self) -> "WorkflowSelectorField":
        if self.default is not None and self.value_type == "string" and not isinstance(self.default, str):
            raise ValueError("workflow string selector has a non-string default")
        if self.default is not None and self.value_type == "integer" and (not isinstance(self.default, int) or isinstance(self.default, bool)):
            raise ValueError("workflow integer selector has a non-integer default")
        return self


class WorkflowPackDefinition(StrictModel):
    pack_id: str = Field(pattern=r"^[a-z][a-z0-9.-]*$")
    version: int = Field(ge=1)
    title: str
    initial_state: str = Field(min_length=1)
    roles: list[WorkflowRoleDefinition]
    context_modules: list[ContextModuleDefinition] = Field(default_factory=list)
    project_selector: list[WorkflowSelectorField] = Field(default_factory=list)
    allowed_transitions: list[WorkflowTransitionDefinition] = Field(default_factory=list)
    triggers: list[WorkflowTriggerDefinition] = Field(default_factory=list)
    commands: list[WorkflowCommandDefinition] = Field(default_factory=list)
    closure_contract: dict[str, Any]

    @model_validator(mode="after")
    def workflow_graph_is_unambiguous(self) -> "WorkflowPackDefinition":
        pairs: set[tuple[str, str]] = set()
        for transition in self.allowed_transitions:
            pair = (transition.from_state, transition.to_state)
            if pair in pairs:
                raise ValueError("workflow transitions must be unique")
            pairs.add(pair)
        role_ids = [role.role_id for role in self.roles]
        if len(role_ids) != len(set(role_ids)):
            raise ValueError("workflow role IDs must be unique")
        trigger_names = [trigger.trigger for trigger in self.triggers]
        if len(trigger_names) != len(set(trigger_names)):
            raise ValueError("workflow trigger names must be unique")
        command_names = [command.operation for command in self.commands]
        if len(command_names) != len(set(command_names)):
            raise ValueError("workflow command operations must be unique")
        selector_keys = [field.key for field in self.project_selector]
        if len(selector_keys) != len(set(selector_keys)):
            raise ValueError("workflow project selector keys must be unique")
        known_triggers = set(trigger_names)
        bound_triggers = [transition.trigger for transition in self.allowed_transitions if transition.trigger]
        if set(bound_triggers) != known_triggers or len(bound_triggers) != len(set(bound_triggers)):
            raise ValueError("every workflow trigger must be bound to exactly one transition")
        trigger_sources = {transition.trigger: transition for transition in self.allowed_transitions if transition.trigger}
        for transition in self.allowed_transitions:
            if transition.requires_completed_trigger and transition.requires_completed_trigger not in known_triggers:
                raise ValueError("required workflow trigger is not declared")
            if transition.requires_completed_trigger and trigger_sources[transition.requires_completed_trigger].to_state != transition.from_state:
                raise ValueError("required workflow triggers must be produced by the transition that enters the gated state")
        for trigger in self.triggers:
            if isinstance(trigger.action, InvokeRoleAction) and trigger.action.role_id not in set(role_ids):
                raise ValueError("workflow trigger references an undeclared role")
        adjacency: dict[str, set[str]] = {}
        states = {self.initial_state}
        for transition in self.allowed_transitions:
            adjacency.setdefault(transition.from_state, set()).add(transition.to_state)
            states.update((transition.from_state, transition.to_state))
        reachable = {self.initial_state}
        frontier = [self.initial_state]
        while frontier:
            current = frontier.pop()
            for target in adjacency.get(current, set()) - reachable:
                reachable.add(target)
                frontier.append(target)
        if reachable != states:
            raise ValueError("every workflow state must be reachable from initial_state")
        return self


class WorkflowTransitionRequest(StrictModel):
    project_id: str
    expected_revision: int = Field(ge=1)
    from_state: str = Field(min_length=1)
    to_state: str = Field(min_length=1)
    evidence_block_ids: list[str] = Field(default_factory=list)
    payload: dict[str, Any] = Field(default_factory=dict)


class WorkflowAdapterEvidenceV1(StrictModel):
    """Exact evidence projection produced by a registered workflow adapter."""

    contract_version: Literal["WorkflowAdapterEvidence/1.0"] = "WorkflowAdapterEvidence/1.0"
    semantic_type: str = Field(min_length=1, max_length=120)
    authority: str = Field(min_length=1, max_length=300)
    evidence_level: str = Field(min_length=1, max_length=300)
    content: dict[str, Any]
    source_ref: str = Field(min_length=1, max_length=4000, pattern=r"^[^\x00-\x1f\x7f]+$")
    source_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    issuer_ref: str = Field(min_length=1, max_length=500, pattern=r"^[^\x00-\x1f\x7f]+$")


class WorkflowAutomationGrantRequest(StrictModel):
    expected_revision: int = Field(ge=1)
    enabled: bool
    pack_canonical_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")


class MaintenanceTransitionV1(StrictModel):
    contract_version: Literal["MaintenanceTransition/1.0"] = "MaintenanceTransition/1.0"
    action: Literal["drain", "freeze", "release", "adopt-restore"]
    maintenance_id: str = Field(min_length=1, max_length=200)
    owner: str = Field(min_length=1, max_length=200)
    reason: str = Field(min_length=1, max_length=2000)
    expected_event_id: str | None
    identity: dict[str, str | int]
    deadline_epoch: int | None = Field(default=None, ge=0)

    restore_receipt: dict[str, str | int] | None = None
    source_identity: dict[str, str | int] | None = None

    @model_validator(mode="after")
    def restore_adoption_binding(self) -> "MaintenanceTransitionV1":
        if self.action == 'adopt-restore':
            if self.restore_receipt is None or self.source_identity is None:
                raise ValueError('restore adoption requires exact receipt and source identity')
        elif self.restore_receipt is not None or self.source_identity is not None:
            raise ValueError('restore binding is only valid for adopt-restore')
        return self


# These contracts are separate from immutable durable-run declaration versions.
# A budget binding/quote can be renewed without changing admitted unit identity.
def _run_budget_integer(value):
    if isinstance(value, str):
        if (not value or len(value) > 19 or any(c < "0" or c > "9" for c in value)
                or len(value) > 1 and value[0] == "0"):
            raise ValueError("money units require canonical nonnegative decimal digits")
        return int(value)
    return value


# RFC8785 Appendix D/E: full int64 precision cannot use an ECMAScript JSON
# number. Public/persisted JSON uses decimal strings; arithmetic remains int.
RunBudgetUnits = Annotated[
    int,
    Field(strict=True, ge=0, le=9223372036854775807),
    BeforeValidator(_run_budget_integer),
    # WithJsonSchema preserves the project's supported Pydantic 2.8 constructor.
    # The equivalent json_schema_input_type argument was introduced in 2.9.
    WithJsonSchema({"anyOf": [
        {"type": "integer", "minimum": 0, "maximum": 9223372036854775807},
        {"type": "string", "pattern": r"^(0|[1-9][0-9]{0,18})$"},
    ]}, mode="validation"),
    PlainSerializer(str, return_type=str, when_used="json"),
]


class RunBudgetAccountV1(StrictModel):
    contract_version: Literal["RunBudgetAccount/1.0"] = "RunBudgetAccount/1.0"
    account_key: str = Field(pattern=r"^[a-zA-Z0-9][a-zA-Z0-9._:-]{0,199}$")
    currency: str = Field(pattern=r"^[A-Z]{3}$")
    decimal_places: int = Field(strict=True, ge=0, le=12)
    limit_units: RunBudgetUnits
    authority_ref: str = Field(min_length=1, max_length=2000)


class RunBudgetLiabilitiesV1(StrictModel):
    compute: RunBudgetUnits | None
    storage: RunBudgetUnits | None
    controller: RunBudgetUnits | None
    egress: RunBudgetUnits | None
    other: RunBudgetUnits | None


class RunBudgetLiabilityStateV1(StrictModel):
    maximum_units: RunBudgetUnits
    charged_units: RunBudgetUnits | None
    settlement_sha256: str | None = Field(pattern=r"^[0-9a-f]{64}$")

    @model_validator(mode="after")
    def billing_state_is_explicit(self) -> "RunBudgetLiabilityStateV1":
        if (self.charged_units is None) != (self.settlement_sha256 is None):
            raise ValueError("liability requires both final charge and settlement identity, or neither")
        return self


class RunBudgetQuoteV1(StrictModel):
    contract_version: Literal["RunBudgetQuote/1.0"] = "RunBudgetQuote/1.0"
    executor_identity: str = Field(min_length=1, max_length=500)
    currency: str = Field(pattern=r"^[A-Z]{3}$")
    decimal_places: int = Field(strict=True, ge=0, le=12)
    observed_at_unix: int = Field(strict=True, ge=0, le=9007199254740991)
    valid_until_unix: int = Field(strict=True, ge=0, le=9007199254740991)
    source_ref: str = Field(pattern=r"^lattice:blob/[0-9a-f]{64}$")
    source_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    liabilities: RunBudgetLiabilitiesV1

    @model_validator(mode="after")
    def quote_has_a_finite_window(self) -> "RunBudgetQuoteV1":
        if self.valid_until_unix <= self.observed_at_unix:
            raise ValueError("budget quote requires a positive observation window")
        if self.source_ref.removeprefix("lattice:blob/") != self.source_sha256:
            raise ValueError("budget quote source reference and digest disagree")
        return self


class RunBudgetBindingV1(StrictModel):
    contract_version: Literal["RunBudgetBinding/1.0"] = "RunBudgetBinding/1.0"
    account_key: str = Field(pattern=r"^[a-zA-Z0-9][a-zA-Z0-9._:-]{0,199}$")
    job_limit_units: RunBudgetUnits
    quote: RunBudgetQuoteV1
    expected_previous_sha256: str | None = Field(pattern=r"^[0-9a-f]{64}$")
    authority_ref: str = Field(min_length=1, max_length=2000)


class RunBudgetSettlementV1(StrictModel):
    contract_version: Literal["RunBudgetSettlement/1.0"] = "RunBudgetSettlement/1.0"
    idempotency_key: str = Field(min_length=8, max_length=300, pattern=r"^[^\x00-\x1f\x7f]+$")
    component: Literal["compute", "storage", "controller", "egress", "other"]
    charged_units: RunBudgetUnits
    expected_previous_sha256: str | None = Field(pattern=r"^[0-9a-f]{64}$")
    observed_at_unix: int = Field(strict=True, ge=0, le=9007199254740991)
    source_ref: str = Field(pattern=r"^lattice:blob/[0-9a-f]{64}$")
    source_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")

    @model_validator(mode="after")
    def billing_source_identity_matches(self) -> "RunBudgetSettlementV1":
        if self.source_ref.removeprefix("lattice:blob/") != self.source_sha256:
            raise ValueError("budget settlement source reference and digest disagree")
        return self
