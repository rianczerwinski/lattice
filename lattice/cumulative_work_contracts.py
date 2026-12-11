"""Strict public contracts for cumulative, utility-deduplicated work."""

from __future__ import annotations

from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_serializer, model_validator

from .canonical import sha256_bytes


MAX_WORK_QUERIES = 20
MAX_WORK_CORPUS_SOURCES = 4
MAX_WORK_DISPOSITIONS = 1000
WORK_CORPUS_QUERY_TIMEOUT_SECONDS = 120.0
# Octopus can wait 210 seconds for a cold material query encoder, with a
# three-second catalogue read on either side. Leave room for local transport.
WORK_MATERIAL_QUERY_TIMEOUT_SECONDS = 225.0
WORK_MATERIAL_LEXICAL_TIMEOUT_SECONDS = 15.0
WORK_MATERIAL_QUERY_PROCESS_GRACE_SECONDS = 5.0
WORK_MATERIAL_COLLECTION_STEP_TIMEOUT_SECONDS = (
    WORK_MATERIAL_QUERY_TIMEOUT_SECONDS + WORK_MATERIAL_LEXICAL_TIMEOUT_SECONDS + 2 * WORK_MATERIAL_QUERY_PROCESS_GRACE_SECONDS
)
WORK_CORPUS_SEMANTIC_TOP = 200
WORK_CORPUS_DELIVERY_LIMIT = 1000
MATERIAL_VERSION_PATTERN = r"^mver_[0-9a-f]{64}$"
WORK_EVIDENCE_PAGE_SIZE = 8
WORK_EVIDENCE_PAGE_MAX = 16


def cumulative_work_id(idempotency_key: str) -> str:
    """The inspection identity is available even when a proposal response is lost."""
    return "work_" + sha256_bytes(idempotency_key.encode("utf-8"))[:40]


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


def _validate_unique_printable(values: list[str], label: str) -> list[str]:
    if len(values) != len(set(values)):
        raise ValueError(f"{label} must be unique")
    for value in values:
        if not value or len(value) > 1000 or any(ord(character) < 32 or ord(character) == 127 for character in value):
            raise ValueError(f"{label} must be non-empty printable strings")
    return values


class WorkUtilityV1(StrictModel):
    """The observable utility of the work, independent of its implementation."""

    domain: str = Field(min_length=1, max_length=300)
    operation: str = Field(min_length=1, max_length=300)
    subjects: list[str] = Field(min_length=1, max_length=100)
    deliverables: list[str] = Field(min_length=1, max_length=100)
    scope: list[str] = Field(default_factory=list, max_length=200)
    constraints: list[str] = Field(default_factory=list, max_length=200)
    acceptance_criteria: list[str] = Field(default_factory=list, max_length=200)
    freshness: str | None = Field(default=None, min_length=1, max_length=1000)
    stable_key: str | None = Field(default=None, min_length=1, max_length=500)

    @field_validator("subjects", "deliverables", "scope", "constraints", "acceptance_criteria")
    @classmethod
    def entries_are_unique_and_printable(cls, value: list[str], info) -> list[str]:
        return _validate_unique_printable(value, info.field_name.replace("_", " "))


class WorkMaterialRepresentationSelection(StrictModel):
    producer: str = Field(pattern=r"^[a-z][a-z0-9._-]{0,63}$")
    kind: str = Field(min_length=1, max_length=128)


class WorkMaterialSourceV1(StrictModel):
    source: Literal["octopus-materials"]
    scopes: list[str] = Field(min_length=1, max_length=128)
    producer: str | None = Field(default=None, min_length=1, max_length=64)
    kind: str | None = Field(default=None, min_length=1, max_length=128)

    representation: WorkMaterialRepresentationSelection | None = None

    @model_validator(mode="after")
    def exclusive_source_selector(self):
        if self.representation is not None and (self.producer is not None or self.kind is not None):
            raise ValueError("choose a representation selector or a resource producer and kind")
        return self

    @model_serializer(mode="wrap")
    def serialize(self, handler):
        result = handler(self)
        if self.representation is None:
            # Historical descriptors remain valid request and coverage identities.
            result.pop("representation", None)
        return result

    @field_validator('scopes')
    @classmethod
    def declared_scopes(cls, value: list[str]) -> list[str]:
        _validate_unique_printable(value, 'material scopes')
        if any(len(item) > 128 for item in value):
            raise ValueError('material scopes exceed their native length bound')
        return sorted(value)


class WorkCorpusPolicyV1(StrictModel):
    # Preserve the legacy string and default serialization: old proposals keep
    # their retry identity. Material authority is an explicit source descriptor.
    sources: list[Literal["octopus"] | WorkMaterialSourceV1] = Field(
        default_factory=lambda: ["octopus"], min_length=1, max_length=MAX_WORK_CORPUS_SOURCES)
    required: Literal[True] = True
    max_results_per_query: int = Field(default=200, ge=1, le=1000)
    max_coverage_age_seconds: int = Field(default=3600, ge=60, le=604_800)

    @field_validator("sources")
    @classmethod
    def sources_are_unique(cls, value):
        keys = [item if isinstance(item, str) else item.model_dump_json() for item in value]
        if len(keys) != len(set(keys)):
            raise ValueError("corpus sources must be unique")
        return value


class OctopusSearchIssueV2(BaseModel):
    model_config = ConfigDict(extra="allow")

    code: str = Field(min_length=1)
    affectsCompleteness: bool
    reason: str = ""


class OctopusSearchLegV2(BaseModel):
    model_config = ConfigDict(extra="allow")

    path: str
    op: str
    matches: int = Field(ge=0)
    complete: bool
    backend: str


class OctopusSearchCoverageV2(BaseModel):
    model_config = ConfigDict(extra="allow")

    eligibleConversations: int = Field(ge=0)
    matchedConversations: int = Field(ge=0)
    returnedConversations: int = Field(ge=0)
    legs: list[OctopusSearchLegV2]


class OctopusQueryEvaluationV1(BaseModel):
    """Evaluation, bounded selection and delivery are independent assurances."""

    model_config = ConfigDict(extra="allow", strict=True)

    contractVersion: Literal[1]
    complete: bool
    selectionBounded: bool
    pageComplete: bool

    @field_validator("contractVersion", mode="before")
    @classmethod
    def version_is_integer(cls, value: Any) -> Any:
        if type(value) is not int:
            raise ValueError("evaluation contractVersion must be integer 1")
        return value


class OctopusSearchResponseV2(BaseModel):
    """The Octopus facts needed to distinguish complete coverage from one result page."""

    model_config = ConfigDict(extra="allow")

    schemaVersion: Literal[2]
    outcome: Literal["success", "degraded", "failed"]
    complete: bool
    issues: list[OctopusSearchIssueV2]
    results: list[dict[str, Any]]
    matched: int = Field(ge=0)
    offset: int = Field(ge=0)
    limit: int = Field(ge=1)
    coverage: OctopusSearchCoverageV2
    evaluation: OctopusQueryEvaluationV1

    @model_validator(mode="after")
    def counters_and_completeness_agree(self) -> "OctopusSearchResponseV2":
        if self.matched != self.coverage.matchedConversations:
            raise ValueError("Octopus matched count disagrees with coverage")
        if len(self.results) != self.coverage.returnedConversations:
            raise ValueError("Octopus results length disagrees with coverage")
        if self.coverage.returnedConversations > self.matched:
            raise ValueError("Octopus returned count exceeds matched count")
        if len(self.results) > self.limit:
            raise ValueError("Octopus results length exceeds page limit")
        if self.evaluation.pageComplete and (self.offset != 0 or len(self.results) != self.matched):
            raise ValueError("Octopus pageComplete disagrees with delivery counters")
        if self.complete and any(not leg.complete for leg in self.coverage.legs):
            raise ValueError("Octopus complete response contains an incomplete leg")
        if self.outcome == "failed" and self.complete:
            raise ValueError("Octopus failed response cannot be complete")
        return self


class WorkCoverageSourceV1(StrictModel):
    work_id: str = Field(pattern=r"^work_[0-9a-f]{40}$")
    coverage_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")


class WorkProposalV1(StrictModel):
    contract_version: Literal["CumulativeWorkProposal/1.0"] = "CumulativeWorkProposal/1.0"
    idempotency_key: str = Field(min_length=8, max_length=300, pattern=r"^[^\x00-\x1f\x7f]+$")
    title: str = Field(min_length=1, max_length=300)
    objective: str = Field(min_length=1, max_length=20_000)
    utility: WorkUtilityV1
    search_queries: list[str] = Field(min_length=1, max_length=MAX_WORK_QUERIES)
    scope_refs: list[str] = Field(default_factory=list, max_length=200)
    owning_task_ref: str = Field(min_length=1, max_length=500, pattern=r"^[^\x00-\x1f\x7f]+$")
    proposed_by: str = Field(min_length=1, max_length=500, pattern=r"^[^\x00-\x1f\x7f]+$")
    corpus: WorkCorpusPolicyV1 = Field(default_factory=WorkCorpusPolicyV1)
    metadata: dict[str, Any] = Field(default_factory=dict)
    reuse_coverage: WorkCoverageSourceV1 | None = None

    @model_serializer(mode="wrap")
    def serialize(self, handler):
        result = handler(self)
        if self.reuse_coverage is None:
            result.pop("reuse_coverage", None)
        return result

    @field_validator("search_queries", "scope_refs")
    @classmethod
    def lists_are_unique_and_printable(cls, value: list[str], info) -> list[str]:
        return _validate_unique_printable(value, info.field_name.replace("_", " "))


class WorkRelation(StrEnum):
    satisfies = "satisfies"
    extends = "extends"
    overlaps = "overlaps"
    contradicts = "contradicts"
    distinct = "distinct"
    irrelevant = "irrelevant"


class WorkCandidateDispositionV1(StrictModel):
    candidate_ref: str = Field(min_length=1, max_length=1000, pattern=r"^[^\x00-\x1f\x7f]+$")
    relation: WorkRelation
    basis: str = Field(min_length=1, max_length=20_000)
    remaining_utility: str | None = Field(default=None, min_length=1, max_length=20_000)

    @model_validator(mode="after")
    def extensions_name_remaining_utility(self) -> "WorkCandidateDispositionV1":
        if self.relation == WorkRelation.extends and self.remaining_utility is None:
            raise ValueError("an extension must state the remaining utility")
        if self.relation != WorkRelation.extends and self.remaining_utility is not None:
            raise ValueError("remaining utility belongs only to an extension")
        return self


class WorkReserveV1(StrictModel):
    contract_version: Literal["CumulativeWorkReservation/1.0"] = "CumulativeWorkReservation/1.0"
    expected_revision: int = Field(ge=1)
    expected_coverage_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    owner_ref: str = Field(min_length=1, max_length=500, pattern=r"^[^\x00-\x1f\x7f]+$")
    lease_seconds: int = Field(default=900, ge=60, le=86_400)
    dispositions: list[WorkCandidateDispositionV1] = Field(default_factory=list, max_length=MAX_WORK_DISPOSITIONS)

    @field_validator("dispositions")
    @classmethod
    def candidates_are_unique(cls, value: list[WorkCandidateDispositionV1]) -> list[WorkCandidateDispositionV1]:
        refs = [item.candidate_ref for item in value]
        if len(refs) != len(set(refs)):
            raise ValueError("candidate dispositions must be unique")
        return value


class WorkRefreshV1(StrictModel):
    expected_revision: int = Field(ge=1)
    reuse_completed: bool = Field(default=False, strict=True)


class WorkDisputeCoverageV1(StrictModel):
    expected_revision: int = Field(ge=1)
    expected_coverage_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    block_id: str = Field(pattern=r"^block_[a-zA-Z0-9_-]{1,200}$")
    block_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    reason: str = Field(min_length=1, max_length=4000, pattern=r"\S")


class WorkClaimV1(StrictModel):
    expected_revision: int = Field(ge=1)
    owner_ref: str = Field(min_length=1, max_length=500, pattern=r"^[^\x00-\x1f\x7f]+$")
    reason: str = Field(min_length=1, max_length=4000)
    lease_seconds: int = Field(default=900, ge=60, le=86_400)


class WorkRenewV1(StrictModel):
    expected_revision: int = Field(ge=1)
    lease_id: str = Field(min_length=1, max_length=200)
    lease_seconds: int = Field(default=900, ge=60, le=86_400)


class WorkCheckpointV1(StrictModel):
    expected_revision: int = Field(ge=1)
    lease_id: str = Field(min_length=1, max_length=200)
    summary: str = Field(min_length=1, max_length=20_000)
    content: str = Field(min_length=1, max_length=2_000_000)
    completed: list[str] = Field(default_factory=list, max_length=10_000)
    remaining: list[str] = Field(default_factory=list, max_length=10_000)
    failed: list[str] = Field(default_factory=list, max_length=10_000)
    renew_lease_seconds: int | None = Field(default=None, ge=60, le=86_400)

    @field_validator("completed", "remaining", "failed")
    @classmethod
    def progress_entries_are_unique(cls, value: list[str], info) -> list[str]:
        return _validate_unique_printable(value, info.field_name)


class WorkWaitV1(StrictModel):
    expected_revision: int = Field(ge=1)
    lease_id: str = Field(min_length=1, max_length=200)
    reason: str = Field(min_length=1, max_length=4000)


class WorkFinishV1(StrictModel):
    expected_revision: int = Field(ge=1)
    lease_id: str = Field(min_length=1, max_length=200)
    outcome: Literal["completed", "failed", "abandoned"]
    result_kind: Literal["result", "negative-result", "failure"]
    summary: str = Field(min_length=1, max_length=20_000)
    content: str = Field(min_length=1, max_length=2_000_000)
    evidence_refs: list[str] = Field(default_factory=list, max_length=10_000)
    reusable_queries: list[str] = Field(default_factory=list, max_length=1000)

    @field_validator("evidence_refs", "reusable_queries")
    @classmethod
    def result_entries_are_unique(cls, value: list[str], info) -> list[str]:
        return _validate_unique_printable(value, info.field_name.replace("_", " "))

    @model_validator(mode="after")
    def outcome_and_result_kind_agree(self) -> "WorkFinishV1":
        if self.outcome == "completed" and self.result_kind == "failure":
            raise ValueError("completed work cannot publish a failure record")
        if self.outcome == "failed" and self.result_kind != "failure":
            raise ValueError("failed work requires a failure record")
        return self

