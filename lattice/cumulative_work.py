"""Cumulative work registry over Lattice's existing durable primitives.

The registry does not equate similar bytes with equivalent work. It creates a
high-recall candidate set, retains the exact search coverage, and makes an
explicit utility relation a precondition of reservation.
"""

from __future__ import annotations

import json
import fcntl
import http.client
import logging
import re
import time
import urllib.error
import urllib.request
from collections import Counter
from copy import deepcopy
from typing import Any, Callable

from .canonical import canonical_bytes, generated_object, opaque_id, sha256_bytes, stamp, strict_json_loads
from .contracts import BlockStatus, ContextBlockCreate, EdgeRelation
from .cumulative_work_contracts import (
    MATERIAL_VERSION_PATTERN,
    MAX_WORK_CORPUS_SOURCES,
    MAX_WORK_DISPOSITIONS,
    MAX_WORK_QUERIES,
    WORK_CORPUS_QUERY_TIMEOUT_SECONDS,
    WORK_CORPUS_SEMANTIC_TOP,
    WORK_CORPUS_DELIVERY_LIMIT,
    WORK_EVIDENCE_PAGE_MAX,
    WORK_EVIDENCE_PAGE_SIZE,
    cumulative_work_id,
    OctopusSearchResponseV2,
    WorkCandidateDispositionV1,
    WorkCheckpointV1,
    WorkClaimV1,
    WorkDisputeCoverageV1,
    WorkFinishV1,
    WorkProposalV1,
    WorkRelation,
    WorkRenewV1,
    WorkReserveV1,
    WorkWaitV1,
)
from .cumulative_work_result import material_evidence, read_result_block
from .store import LatticeConflict, LatticeNotFound, LatticeStore
from . import material_corpus


LOGGER = logging.getLogger(__name__)
PROJECT_ID = "project_cumulative_work"
PROJECT_TITLE = "Cumulative work registry"
PROJECT_PURPOSE = "Utility-level prior-work resolution, atomic reservations, and durable reusable results."
ARTIFACT_KIND = "cumulative-work"
SUBJECT_TYPE = "cumulative-work"
GENERATION_EVENT = "work.generation-published"
TERMINAL_STATES = {"completed", "failed", "abandoned", "superseded"}
ACTIVE_STATES = {"active", "waiting"}


def _tokens(*values: Any) -> set[str]:
    result: set[str] = set()
    stack = list(values)
    while stack:
        value = stack.pop()
        if isinstance(value, str):
            result.update(token for token in re.findall(r"[^\W_]{3,}", value.casefold()) if token not in {
                "and", "the", "for", "from", "with", "that", "this", "into", "using", "work", "result",
            })
        elif isinstance(value, dict):
            stack.extend(value.values())
        elif isinstance(value, list):
            stack.extend(value)
    return result


def _jaccard(left: set[str], right: set[str]) -> float:
    return len(left & right) / len(left | right) if left or right else 0.0


def _logical_intent(proposal: WorkProposalV1) -> dict[str, Any]:
    return {
        "objective": proposal.objective,
        "utility": proposal.utility.model_dump(mode="json"),
    }


def _octopus_ref(result: dict[str, Any]) -> str:
    for key in ("conversation_id", "conversationId", "id", "uuid", "source_id", "sourceId"):
        value = result.get(key)
        if isinstance(value, str) and value:
            return f"octopus:conversation:{value}"
    return "octopus:result:" + sha256_bytes(canonical_bytes(result))


def _octopus_issue_blocks_evaluation(issue: dict[str, Any]) -> bool:
    # Older source responses omit this flag. An explicit value must be boolean false to clear it.
    return issue.get("affectsEvaluationCompleteness", False) is not False


class OctopusCorpusSearch:
    """One human-paced localhost request per declared query, without retries."""

    def __init__(self, base_url: str, *, timeout: float = WORK_CORPUS_QUERY_TIMEOUT_SECONDS) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    @staticmethod
    def request_for(query: str, top: int) -> dict[str, Any]:
        return {
            "object": "conversation",
            "query": {
                "op": "bool",
                "should": [
                    {"op": "text", "query": query},
                    {"op": "semantic", "query": query, "level": "conversation", "top": WORK_CORPUS_SEMANTIC_TOP},
                ],
                "minimum_should_match": 1,
            },
            "sort": [{"field": "score", "direction": "desc"}],
            "limit": WORK_CORPUS_DELIVERY_LIMIT,
            "offset": 0,
            "include_deleted": False,
            "include_reviews": False,
            "assurance": "verified",
        }

    def __call__(self, query: str, top: int) -> dict[str, Any]:
        request_body = self.request_for(query, top)
        raw_request = canonical_bytes(request_body)
        request = urllib.request.Request(
            self.base_url + "/api/search/query",
            data=raw_request,
            method="POST",
            headers={"Content-Type": "application/json", "Accept": "application/json"},
        )
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                raw = response.read()
                payload = strict_json_loads(raw)
                if not isinstance(payload, dict):
                    raise ValueError("Octopus search response is not an object")
                return {
                    "query": query,
                    "proposal_max_results_per_query": top,
                    "request": request_body,
                    "request_sha256": sha256_bytes(raw_request),
                    "http_status": response.status,
                    "response": payload,
                }
        except urllib.error.HTTPError as error:
            try:
                with error:
                    # Preserve the diagnostic character limit without reading an unbounded error body.
                    detail = error.read(4 * 20_000).decode("utf-8", errors="replace")[:20_000]
            except (OSError, http.client.IncompleteRead) as body_error:
                detail = f"HTTP error detail unavailable: {body_error}"
            LOGGER.warning("Octopus cumulative-work search returned HTTP %s: %s", error.code, detail)
            return {
                "query": query,
                "proposal_max_results_per_query": top,
                "request": request_body,
                "request_sha256": sha256_bytes(raw_request),
                "http_status": error.code,
                "response": {
                    "schemaVersion": 2,
                    "outcome": "failed",
                    "complete": False,
                    "results": [],
                    "issues": [{"code": "HTTP_ERROR", "affectsCompleteness": True, "reason": detail}],
                    "matched": 0,
                    "offset": 0,
                    "limit": WORK_CORPUS_DELIVERY_LIMIT,
                    "evaluation": {"contractVersion": 1, "complete": False, "selectionBounded": True, "pageComplete": False},
                    "coverage": {"eligibleConversations": 0, "matchedConversations": 0, "returnedConversations": 0, "legs": []},
                },
            }
        except (urllib.error.URLError, TimeoutError, OSError, http.client.IncompleteRead, ValueError, json.JSONDecodeError) as error:
            LOGGER.warning("Octopus cumulative-work search is unavailable: %s", error)
            return {
                "query": query,
                "proposal_max_results_per_query": top,
                "request": request_body,
                "request_sha256": sha256_bytes(raw_request),
                "http_status": None,
                "response": {
                    "schemaVersion": 2,
                    "outcome": "failed",
                    "complete": False,
                    "results": [],
                    "issues": [{"code": "LEG_UNAVAILABLE", "affectsCompleteness": True, "reason": str(error)}],
                    "matched": 0,
                    "offset": 0,
                    "limit": WORK_CORPUS_DELIVERY_LIMIT,
                    "evaluation": {"contractVersion": 1, "complete": False, "selectionBounded": True, "pageComplete": False},
                    "coverage": {"eligibleConversations": 0, "matchedConversations": 0, "returnedConversations": 0, "legs": []},
                },
            }


class CumulativeWorkRegistry:
    def __init__(self, store: LatticeStore, corpus_search: Callable[[str, int], dict[str, Any]] | None = None, material_search=None) -> None:
        self.store = store
        self.corpus_search = corpus_search or OctopusCorpusSearch(store.config.octopus_base_url)
        self.material_search = material_search or material_corpus.OctopusMaterialSearch(store.config.octopus_base_url)

    def _ensure_project(self, conn) -> None:
        row = conn.execute("SELECT title,purpose,workflow_pack FROM projects WHERE project_id=?", (PROJECT_ID,)).fetchone()
        if row is not None:
            if row["workflow_pack"] is not None:
                raise LatticeConflict("the cumulative-work project identity is owned by a workflow project")
            return
        now = stamp()
        conn.execute(
            "INSERT INTO projects(project_id,title,purpose,workflow_pack,created_at) VALUES(?,?,?,NULL,?)",
            (PROJECT_ID, PROJECT_TITLE, PROJECT_PURPOSE, now),
        )
        self.store._event(
            conn,
            project_id=PROJECT_ID,
            event_type="project.created",
            subject_type="project",
            subject_id=PROJECT_ID,
            payload={"title": PROJECT_TITLE, "purpose": PROJECT_PURPOSE, "workflow_pack": None},
        )

    @staticmethod
    def _decode_current(row) -> dict[str, Any]:
        if row["artifact_id"] is None:
            raise LatticeConflict("latest cumulative-work generation is missing its artifact")
        payload = strict_json_loads(row["payload_json"])
        document = strict_json_loads(row["generated_json"])
        if not isinstance(payload, dict) or not isinstance(document, dict):
            raise LatticeConflict("cumulative-work history contains a malformed generation")
        envelope = document.get("generated_object")
        if not isinstance(envelope, dict) or envelope.get("artifact_id") != row["artifact_id"] or envelope.get("subject") != row["work_id"]:
            raise LatticeConflict("cumulative-work generation identity disagrees with its ledger event")
        if payload.get("content_sha256") != row["content_sha256"] or sha256_bytes(canonical_bytes(document)) != row["content_sha256"]:
            raise LatticeConflict("cumulative-work generation bytes disagree with their ledger event")
        return {
            "work_id": row["work_id"],
            "event_seq": row["seq"],
            "artifact_id": row["artifact_id"],
            "content_sha256": row["content_sha256"],
            "document": document,
        }

    @classmethod
    def _current_rows(cls, conn) -> list[dict[str, Any]]:
        rows = conn.execute(
            """SELECT e.subject_id AS work_id,e.seq,e.payload_json,a.artifact_id,a.content_sha256,a.generated_json
               FROM events e
               JOIN (
                   SELECT subject_id,MAX(seq) AS seq
                   FROM events
                   WHERE subject_type=? AND event_type=?
                   GROUP BY subject_id
               ) latest ON latest.seq=e.seq
               LEFT JOIN artifacts a ON a.artifact_id=json_extract(e.payload_json,'$.artifact_id')
               ORDER BY e.seq""",
            (SUBJECT_TYPE, GENERATION_EVENT),
        )
        return [cls._decode_current(row) for row in rows]

    @classmethod
    def _current_in_transaction(cls, conn, work_id: str) -> dict[str, Any]:
        # Seek the last event for this work before validating its artifact. A
        # missing latest artifact must fail instead of exposing an older head.
        row = conn.execute(
            """SELECT e.subject_id AS work_id,e.seq,e.payload_json,a.artifact_id,a.content_sha256,a.generated_json
               FROM events e INDEXED BY events_subject_seq
               LEFT JOIN artifacts a ON a.artifact_id=json_extract(e.payload_json,'$.artifact_id')
               WHERE e.subject_type=? AND e.subject_id=? AND e.event_type=?
               ORDER BY e.seq DESC LIMIT 1""",
            (SUBJECT_TYPE, work_id, GENERATION_EVENT),
        ).fetchone()
        if row is None:
            raise LatticeNotFound(work_id)
        return cls._decode_current(row)

    def _block(
        self,
        conn,
        *,
        semantic_type: str,
        content: bytes,
        evidence_level: str,
        source_ref: str | None = None,
        source_sha256: str | None = None,
        transformation: dict[str, Any] | None = None,
        lookup_key: str | None = None,
    ) -> dict[str, str]:
        # Opaque UUID generations share a safe hash prefix only for indexed
        # observation lookup. The existing primary key supplies the index;
        # neither a new schema object nor mutable generation is required.
        block_id = opaque_id("block" if lookup_key is None else "block_search_" + lookup_key)
        digest = self.store.blobs.put(content)
        value = ContextBlockCreate(
            project_id=PROJECT_ID,
            semantic_type=semantic_type,
            content=content.decode("utf-8"),
            status=BlockStatus.active,
            source_ref=source_ref,
            source_sha256=source_sha256,
            authority="cumulative-work-registry",
            evidence_level=evidence_level,
            sensitivity="private",
            transformation=transformation,
        )
        self.store._insert_context_block(
            conn,
            value,
            block_id=block_id,
            content=content,
            digest=digest,
            now=stamp(),
            issuer_kind="cumulative-work-registry",
            issuer_ref="CumulativeWork/1.0",
        )
        return {"block_id": block_id, "sha256": digest}

    @staticmethod
    def _block_source(block: dict[str, str]) -> dict[str, str | None]:
        return {"ref": f"lattice:block/{block['block_id']}", "revision": None, "sha256": block["sha256"]}

    def _publish(
        self,
        conn,
        *,
        body: dict[str, Any],
        action: str,
        sources: list[dict[str, str | None]],
        predecessor: dict[str, Any] | None = None,
        event_payload: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        work_id = body["work_id"]
        parent_artifact_id = predecessor["artifact_id"] if predecessor else None
        if predecessor is not None:
            sources = [
                {"ref": f"lattice:artifact/{predecessor['artifact_id']}", "revision": None, "sha256": predecessor["content_sha256"]},
                *sources,
            ]
        body = deepcopy(body)
        body["generated_object"] = generated_object(
            kind="lattice.cumulative-work",
            schema_name="cumulative-work",
            schema_version=1,
            subject=work_id,
            sources=sources,
            parent_artifact_id=parent_artifact_id,
            commitment={
                "fields": ["intent", "intent_sha256"],
                "sealed_at": body["created_at"],
                "supersedes": None,
                "change_reason": None,
            },
        )
        raw = canonical_bytes(body)
        digest = self.store.blobs.put(raw)
        artifact_id = body["generated_object"]["artifact_id"]
        conn.execute(
            "INSERT INTO artifacts(artifact_id,project_id,artifact_kind,generated_json,content_sha256,created_at) VALUES(?,?,?,?,?,?)",
            (artifact_id, PROJECT_ID, ARTIFACT_KIND, raw.decode("utf-8"), digest, stamp()),
        )
        self.store._event(
            conn,
            project_id=PROJECT_ID,
            event_type="artifact.created",
            subject_type="artifact",
            subject_id=artifact_id,
            payload={"artifact_kind": ARTIFACT_KIND, "content_sha256": digest, "work_id": work_id, "revision": body["revision"]},
        )
        self.store._event(
            conn,
            project_id=PROJECT_ID,
            event_type=GENERATION_EVENT,
            subject_type=SUBJECT_TYPE,
            subject_id=work_id,
            payload={
                "artifact_id": artifact_id,
                "content_sha256": digest,
                "revision": body["revision"],
                "state": body["state"],
                "action": action,
                **(event_payload or {}),
            },
        )
        if predecessor is not None:
            self.store._insert_edge(
                conn,
                project_id=PROJECT_ID,
                relation=EdgeRelation.supersedes,
                source_type="artifact",
                source_id=artifact_id,
                source_revision=digest,
                target_type="artifact",
                target_id=predecessor["artifact_id"],
                target_revision=predecessor["content_sha256"],
                metadata={"work_id": work_id, "revision": body["revision"]},
            )
        return {"work_id": work_id, "artifact_id": artifact_id, "content_sha256": digest, "document": body}

    @staticmethod
    def _score_candidate(proposal: dict[str, Any], candidate: dict[str, Any]) -> tuple[float, str | None]:
        if proposal["intent_sha256"] == candidate.get("intent_sha256"):
            return 1.0, "exact-intent"
        left = proposal["intent"]["utility"]
        right = candidate["intent"]["utility"]
        left_key = left.get("stable_key")
        if left_key is not None and left_key == right.get("stable_key"):
            return 0.99, "stable-key"
        score = 0.0
        if left["domain"].casefold() == right["domain"].casefold():
            score += 0.22
        if left["operation"].casefold() == right["operation"].casefold():
            score += 0.22
        score += 0.22 * _jaccard(_tokens(left["subjects"]), _tokens(right["subjects"]))
        score += 0.14 * _jaccard(_tokens(left["deliverables"]), _tokens(right["deliverables"]))
        score += 0.08 * _jaccard(_tokens(left["scope"]), _tokens(right["scope"]))
        score += 0.12 * _jaccard(
            _tokens(proposal["title"], proposal["objective"], proposal["intent"]["search_queries"]),
            _tokens(candidate["title"], candidate["objective"], candidate["intent"]["search_queries"]),
        )
        return round(score, 6), None

    def _registry_candidates(self, conn, proposal: dict[str, Any], *, exclude_work_id: str | None) -> dict[str, Any]:
        candidates: list[dict[str, Any]] = []
        for stored in self._current_rows(conn):
            if stored["work_id"] == exclude_work_id:
                continue
            candidate = stored["document"]
            score, identity_match = self._score_candidate(proposal, candidate)
            live_candidate = candidate["state"] not in TERMINAL_STATES
            if score < 0.12 and not live_candidate:
                continue
            candidates.append({
                "candidate_ref": f"work:{stored['work_id']}",
                "source": "work-registry",
                "work_id": stored["work_id"],
                "title": candidate["title"],
                "objective": candidate["objective"],
                "state": candidate["state"],
                "revision": candidate["revision"],
                "artifact_id": stored["artifact_id"],
                "candidate_sha256": stored["content_sha256"],
                "score": score,
                "identity_match": identity_match,
                "selection_reason": identity_match or ("live-work" if live_candidate else "similarity"),
                "utility": candidate["intent"]["utility"],
                "latest_checkpoint_block_id": candidate.get("latest_checkpoint_block_id"),
                "result_block_id": candidate.get("result_block_id"),
            })
        candidates.sort(key=lambda item: (-item["score"], item["candidate_ref"]))
        return {
            "source": "work-registry",
            "complete": True,
            "matched": len(candidates),
            "returned": len(candidates),
            "candidates": candidates,
            "fingerprint": sha256_bytes(canonical_bytes(candidates)),
            "issues": [],
        }

    @staticmethod
    def _corpus_candidates(searches: list[dict[str, Any]], *, max_results: int) -> tuple[list[dict[str, Any]], list[dict[str, Any]], bool]:
        by_ref: dict[str, dict[str, Any]] = {}
        issues: list[dict[str, Any]] = []
        complete = True
        for search in searches:
            response = search["response"]
            try:
                parsed = OctopusSearchResponseV2.model_validate(response)
            except ValueError as error:
                complete = False
                issues.append({
                    "query": search["query"],
                    "code": "MALFORMED_RESPONSE",
                    "affectsCompleteness": True,
                    "reason": str(error),
                })
                continue
            # Legacy complete means exhaustive membership, which explicit top-k
            # intentionally cannot promise. Only this evidenced selection issue
            # is exempt; unknown or source/operator failures remain blockers.
            bounded_paths = {
                leg.path for leg in parsed.coverage.legs
                if leg.op == "semantic"
                and leg.model_extra.get("reason") == "semantic_top_truncated"
                and leg.model_extra.get("evaluationComplete") is True
                and leg.model_extra.get("selectionBounded") is True
                and leg.model_extra.get("truncated") is True
                and leg.model_extra.get("top") == WORK_CORPUS_SEMANTIC_TOP
                and leg.model_extra.get("coveredConversations") == parsed.coverage.eligibleConversations
                and leg.model_extra.get("eligibleConversations") == parsed.coverage.eligibleConversations
            }
            def intentional_selection(issue) -> bool:
                extra = issue.model_extra
                evidence = extra.get("evidence", {})
                return (
                    issue.code == "QUERY_PARTIAL"
                    and issue.reason == "semantic_top_truncated"
                    and extra.get("legPath") in bounded_paths
                    and isinstance(evidence, dict)
                    and evidence.get("evaluationComplete") is True
                    and evidence.get("truncated") is True
                    and evidence.get("top") == WORK_CORPUS_SEMANTIC_TOP
                )

            completeness_issues = [
                issue for issue in parsed.issues
                if _octopus_issue_blocks_evaluation(issue.model_extra)
                or (issue.affectsCompleteness and not intentional_selection(issue))
            ]
            response_complete = (
                parsed.evaluation.complete and parsed.evaluation.pageComplete
                and parsed.evaluation.selectionBounded
                and parsed.outcome in {"success", "degraded"}
                and search.get("http_status") == 200
                and not completeness_issues
            )
            required_legs = {"text", "semantic"}
            if not required_legs.issubset({leg.op for leg in parsed.coverage.legs}):
                response_complete = False
                issues.append({"query": search["query"], "code": "REQUIRED_LEG_MISSING", "affectsCompleteness": True, "reason": "both lexical and conversation-semantic retrieval legs are required"})
            if any(not leg.complete and leg.path not in bounded_paths for leg in parsed.coverage.legs):
                response_complete = False
            if not response_complete:
                issues.append({"query": search["query"], "code": "QUERY_EVALUATION_INCOMPLETE", "affectsCompleteness": True, "reason": "explicit complete bounded evaluation and full single-response delivery are required; inspect retained contract, legs and issues"})
            if parsed.coverage.returnedConversations < parsed.coverage.matchedConversations:
                response_complete = False
                issues.append({
                    "query": search["query"],
                    "code": "RESULT_WINDOW_TRUNCATED",
                    "affectsCompleteness": True,
                    "reason": (
                        f"Octopus returned {parsed.coverage.returnedConversations} of "
                        f"{parsed.coverage.matchedConversations} matched conversations; refine the query "
                        "to fit a single response; cross-request paging is not snapshot-consistent"
                    ),
                })
            if parsed.offset != 0 or parsed.limit != WORK_CORPUS_DELIVERY_LIMIT:
                response_complete = False
                issues.append({"query": search["query"], "code": "DELIVERY_CONTRACT_MISMATCH", "affectsCompleteness": True, "reason": "expected offset 0 and limit 1000; do not join pages from separate requests"})
            if len(parsed.results) > max_results:
                response_complete = False
                issues.append({"query": search["query"], "code": "QUERY_CANDIDATE_CAPACITY_EXCEEDED", "affectsCompleteness": True, "reason": f"{len(parsed.results)} delivered candidates exceed proposal max_results_per_query {max_results}; refine the query or raise the proposal cap. All delivered candidates are retained."})
            result_refs = [_octopus_ref(result) for result in parsed.results]
            distinct_count = len(set(result_refs))
            if distinct_count != len(result_refs):
                response_complete = False
                issues.append({
                    "query": search["query"],
                    "code": "DUPLICATE_CONVERSATION_RESULT",
                    "affectsCompleteness": True,
                    "reason": f"{len(result_refs)} Octopus rows identify {distinct_count} distinct conversations; inspect the retained response.",
                })
            complete = complete and response_complete
            for issue in parsed.issues:
                issues.append({"query": search["query"], **issue.model_dump(mode="json")})
            for ref, result in zip(result_refs, parsed.results, strict=True):
                candidate = by_ref.setdefault(ref, {
                    "candidate_ref": ref,
                    "source": "octopus",
                    "candidate_sha256": sha256_bytes(canonical_bytes(result)),
                    "queries": [],
                    "result": result,
                })
                if search["query"] not in candidate["queries"]:
                    candidate["queries"].append(search["query"])
        candidates = sorted(by_ref.values(), key=lambda item: item["candidate_ref"])
        return candidates, issues, complete

    def preflight(self, value: WorkProposalV1, *, limit: int = 100) -> dict[str, Any]:
        """Rank saved work before collecting a corpus or recording an intent."""
        if not 1 <= limit <= 1000:
            raise ValueError("cumulative-work preflight limit must be between 1 and 1000")
        proposal = {
            "title": value.title,
            "objective": value.objective,
            "intent": value.model_dump(mode="json"),
            "intent_sha256": sha256_bytes(canonical_bytes(_logical_intent(value))),
        }
        with self.store._connect(set_journal_mode=False) as conn:
            conn.execute("PRAGMA query_only=ON")
            # Include an already-recorded exact request so a replacement can
            # open that work rather than creating another proposal.
            registry = self._registry_candidates(conn, proposal, exclude_work_id=None)
        # Prioritize identity matches before truncating the operator's view.
        # Keep the existing order within each group and the coverage fingerprint unchanged.
        identity_priority = {"exact-intent": 0, "stable-key": 1}
        ranked = sorted(registry["candidates"], key=lambda item: identity_priority.get(item["identity_match"], 2))
        items = ranked[:limit]
        return {
            "contract_version": "CumulativeWorkRegistryPreflight/1.0",
            "items": items,
            "matched": registry["matched"],
            "returned": len(items),
            "truncated": registry["matched"] > len(items),
            "corpus_checked": False,
            "reservation_authorized": False,
        }

    def propose(self, value: WorkProposalV1) -> dict[str, Any]:
        proposal = value.model_dump(mode="json")
        raw_request = canonical_bytes(proposal)
        request_sha = sha256_bytes(raw_request)
        work_id = cumulative_work_id(value.idempotency_key)
        if value.reuse_coverage is not None and value.reuse_coverage.work_id == work_id:
            raise LatticeConflict('a follow-up proposal must name a different coverage source')
        created = False
        with self.store.transaction() as conn:
            self._ensure_project(conn)
            try:
                existing = self._current_in_transaction(conn, work_id)
            except LatticeNotFound:
                existing = None
            if existing is not None:
                if existing["document"]["request_sha256"] != request_sha:
                    raise LatticeConflict("cumulative-work idempotency key was reused for another proposal")
            else:
                now = stamp()
                intent_document = {
                    "generated_object": generated_object(
                        kind="lattice.cumulative-work-intent",
                        schema_name="cumulative-work-proposal",
                        role="snapshot",
                        subject=work_id,
                        sources=[{"ref": f"operator-request:{value.proposed_by}", "revision": None, "sha256": request_sha}],
                    ),
                    "proposal": proposal,
                    "request_sha256": request_sha,
                }
                intent_block = self._block(
                    conn,
                    semantic_type="cumulative-work-intent",
                    content=canonical_bytes(intent_document),
                    evidence_level="operator-declared-intent",
                )
                intent = {**proposal, "utility": proposal["utility"]}
                intent_sha = sha256_bytes(canonical_bytes(_logical_intent(value)))
                body = {
                    "contract_version": "CumulativeWork/1.0",
                    "work_id": work_id,
                    "revision": 1,
                    "state": "proposed",
                    "title": value.title,
                    "objective": value.objective,
                    "intent": intent,
                    "intent_sha256": intent_sha,
                    "request_sha256": request_sha,
                    "intent_block_id": intent_block["block_id"],
                    "coverage": None,
                    "review_block_id": None,
                    "resolution": None,
                    "lease": None,
                    "latest_checkpoint_block_id": None,
                    "result_block_id": None,
                    "record_counts": {"checkpoints": 0, "results": 0},
                    "created_at": now,
                    "updated_at": now,
                    "terminal_at": None,
                }
                self._publish(conn, body=body, action="proposed", sources=[self._block_source(intent_block)], event_payload={"intent_block_id": intent_block["block_id"]})
                created = True
        if created:
            return self.refresh(work_id, expected_revision=1)
        current = self.get(work_id)
        if current["coverage"] is None:
            return self.refresh(work_id, expected_revision=current["revision"])
        return current

    def refresh(self, work_id: str, *, expected_revision: int, reuse_completed: bool = False) -> dict[str, Any]:
        locks = self.store.config.data_root / 'work-coverage-locks'
        locks.mkdir(exist_ok=True, mode=0o700)
        with (locks / sha256_bytes(work_id.encode())).open('a') as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as error:
                raise LatticeConflict('this work already has an active coverage collector; inspect its retained observations') from error
            return self._refresh(work_id, expected_revision=expected_revision, reuse_completed=reuse_completed)

    def dispute_coverage(self, work_id: str, value: WorkDisputeCoverageV1) -> dict[str, Any]:
        """Withdraw one observed search fact from admission while preserving its source bytes."""
        request = value.model_dump(mode="json")
        with self.store._connect(set_journal_mode=False) as conn:
            conn.execute("PRAGMA query_only=ON")
            before = self._current_in_transaction(conn, work_id)
        document = before["document"]
        previous = document.get("coverage_dispute")
        if (previous is not None and document["revision"] == value.expected_revision + 1
                and previous["request"] == request):
            return self.get(work_id)
        if document["state"] != "proposed" or document["revision"] != value.expected_revision:
            raise LatticeConflict("coverage dispute requires the current proposed work revision")
        coverage = self._read_coverage(document)
        if document["coverage"]["sha256"] != value.expected_coverage_sha256:
            raise LatticeConflict("coverage dispute names a stale receipt")
        target = {"block_id": value.block_id, "sha256": value.block_sha256}
        if target not in self._reservation_evidence(document, coverage):
            raise LatticeConflict("coverage dispute must name evidence in the exact current receipt")

        with self.store.transaction() as conn:
            current = self._current_in_transaction(conn, work_id)
            if current["artifact_id"] != before["artifact_id"]:
                raise LatticeConflict("cumulative-work revision changed before dispute publication")
            self._require_active_coverage_evidence(conn, [target])
            kind, = conn.execute("SELECT semantic_type FROM context_blocks WHERE block_id=?",
                                 (value.block_id,)).fetchone()
            if kind not in {"cumulative-work-search-intent", "cumulative-work-corpus-search"}:
                raise LatticeConflict("only a cited corpus search request or response can be disputed")
            status_event = self.store._set_block_status(conn, value.block_id, BlockStatus.disputed, reason=value.reason)
            dispute = {"request": request, "status_event_id": status_event}
            successor = deepcopy(document)
            successor["revision"] += 1
            successor["updated_at"] = stamp()
            successor["coverage_dispute"] = dispute
            successor["coverage"]["complete"] = False
            successor["coverage"]["issues"].append({
                "code": "CORPUS_EVIDENCE_DISPUTED", "affectsCompleteness": True,
                "reason": value.reason, "block_id": value.block_id,
            })
            self._publish(conn, body=successor, action="coverage-disputed", sources=[self._block_source(target)],
                          predecessor=current, event_payload={"coverage_dispute": dispute})
        return self.get(work_id)

    def _prior_completed_observations(self, document, coverage, *, direct_only=False):
        if coverage is None or coverage['contract_version'] != 'CumulativeWorkCoverage/3.0':
            return {}
        sources = self._collection_sources(coverage)
        if len(sources) > 1 + 2 * MAX_WORK_CORPUS_SOURCES * MAX_WORK_QUERIES:
            raise LatticeConflict('retained coverage exceeds the declared observation limit')
        prefix = 'lattice:cumulative-work-observation/' + document['work_id'] + '/'
        borrowed = coverage.get('borrowed_from')
        imported = {row['block_id']: row['sha256'] for row in borrowed['observations']} if borrowed else {}
        matches = {}
        with self.store._connect() as conn:
            source_active = True
            if borrowed and not direct_only:
                try:
                    self._require_active_coverage_evidence(conn, [borrowed['coverage']])
                except LatticeConflict:
                    source_active = False
            for reference in sources:
                kind, _, block_id = reference['ref'].partition('/')
                if kind != 'lattice:block':
                    continue
                row = conn.execute('''SELECT b.block_id,b.content_sha256,b.source_ref,b.transformation_json
                    FROM context_blocks b JOIN block_status s ON s.block_id=b.block_id
                    WHERE b.block_id=? AND b.project_id=? AND b.semantic_type='cumulative-work-corpus-search'
                    AND b.issuer_kind='cumulative-work-registry' AND b.issuer_ref='CumulativeWork/1.0'
                    AND s.status='active' ''', (block_id, PROJECT_ID)).fetchone()
                if row is None:
                    continue
                direct = row['source_ref'].startswith(prefix)
                if (row['content_sha256'] != reference['sha256']
                        or not direct and imported.get(block_id) != reference['sha256']):
                    raise LatticeConflict('retained corpus observation differs from the prior coverage binding')
                if not direct and (direct_only or not source_active):
                    continue
                hints = strict_json_loads(row['transformation_json'])
                if hints.get('http_status') == 200:
                    matches.setdefault((hints['query'], hints['request_sha256']), []).append(dict(row))
        return matches

    def _borrow_observation(self, conn, rows, intent, proposal, validate, *, lexical, source_work):
        refreshed_intent = {key: value for key, value in intent.items() if key not in ('revision', 'work_id')}
        for row in rows:
            status = conn.execute('SELECT status FROM block_status WHERE block_id=?', (row['block_id'],)).fetchone()
            if status is None or status['status'] != 'active':
                continue
            saved = strict_json_loads(self.store.blobs.get(row['content_sha256']))
            observation = saved.get('observation', {})
            epoch = observation.get('collection_started_epoch')
            if type(epoch) is not int or not 0 <= int(time.time()) - epoch <= proposal.corpus.max_coverage_age_seconds:
                continue
            fact = self._search_request_block(saved)
            if not self._active_search_request(conn, fact, row['source_ref']):
                continue
            captured = strict_json_loads(self.store.blobs.get(fact['sha256']))
            captured_revision = captured.pop('revision', None)
            captured_work = captured.pop('work_id', None)
            if (type(captured_revision) is not int or captured_revision < 1
                    or canonical_bytes(captured) != canonical_bytes(refreshed_intent)):
                continue
            if captured_work == intent['work_id']:
                if captured_revision >= intent['revision']:
                    continue
            elif (source_work is None or captured_work != source_work or intent['source'] != 'octopus'
                  or not row['source_ref'].startswith('lattice:cumulative-work-observation/' + source_work + '/')):
                continue
            if (saved.get('query') != intent['query'] or saved.get('http_status') != 200
                    or canonical_bytes(saved.get('request')) != canonical_bytes(intent['request'])
                    or saved.get('request_sha256') != sha256_bytes(canonical_bytes(intent['request']))
                    or isinstance(intent['source'], dict) and saved.get('descriptor') != intent['source']):
                raise LatticeConflict('retained corpus reply does not match its retained request')
            complete = (material_corpus.lexical_complete(saved, max_results=proposal.corpus.max_results_per_query)
                        if lexical else validate([saved], max_results=proposal.corpus.max_results_per_query)[2])
            if complete:
                return saved, {'block_id': row['block_id'], 'sha256': row['content_sha256']}, epoch
        return None

    def _coverage_source(self, work_id, digest):
        """Resolve the named immutable receipt even if its owner has refreshed."""
        with self.store._connect(set_journal_mode=False) as conn:
            conn.execute('PRAGMA query_only=ON')
            row = conn.execute("""SELECT e.subject_id AS work_id,e.seq,e.payload_json,
                                         a.artifact_id,a.content_sha256,a.generated_json
                FROM events e INDEXED BY events_subject_seq
                LEFT JOIN artifacts a ON a.artifact_id=json_extract(e.payload_json,'$.artifact_id')
                WHERE e.subject_type=? AND e.subject_id=? AND e.event_type=? AND e.project_id=?
                  AND json_extract(e.payload_json,'$.action')='coverage-refreshed'
                  AND json_extract(e.payload_json,'$.coverage_sha256')=?
                ORDER BY e.seq DESC LIMIT 1""", (SUBJECT_TYPE, work_id, GENERATION_EVENT, PROJECT_ID, digest)).fetchone()
            if row is None:
                raise LatticeConflict('follow-up names an unavailable coverage source')
            document = self._decode_current(row)['document']
            if not document['coverage'] or document['coverage']['sha256'] != digest:
                raise LatticeConflict('follow-up coverage source disagrees with its publication')
            self._require_active_coverage_evidence(conn, [{
                'block_id': document['coverage']['block_id'], 'sha256': digest,
            }])
            return document

    def _observe_search(self, work_id, expected_revision, proposal, source, query, blocked_by=None, *, lexical=False,
                        retained_rows=None, source_work=None):
        material = not isinstance(source, str)
        searcher = self.material_search if material else self.corpus_search
        top = proposal.corpus.max_results_per_query
        args = (query, top, source) if material else (query, top)
        if lexical:
            request_for = searcher.lexical_request_for
            searcher = searcher.lexical
        else:
            request_for = getattr(searcher, 'request_for', None)
        request = request_for(*args) if request_for is not None else {'query': query, 'proposal_max_results_per_query': top}
        intent = {'work_id': work_id, 'revision': expected_revision, 'source': source.model_dump(mode='json') if material else source,
                  'query': query, 'request': request, 'endpoint': self.store.config.octopus_base_url}
        lookup_key = sha256_bytes(canonical_bytes(intent))
        key = 'lattice:cumulative-work-observation/' + work_id + '/' + lookup_key
        validate = material_corpus.candidates if material else self._corpus_candidates
        with self.store.transaction() as conn:
            row = conn.execute('SELECT b.block_id,b.content_sha256,s.status FROM context_blocks b JOIN block_status s ON s.block_id=b.block_id '
                               "WHERE b.block_id GLOB ? AND b.project_id=? AND b.source_ref=? AND b.semantic_type=? AND b.issuer_kind='cumulative-work-registry' "
                               "AND b.issuer_ref='CumulativeWork/1.0' ORDER BY b.rowid DESC LIMIT 1",
                               ('block_search_' + lookup_key + '_*', PROJECT_ID, key, 'cumulative-work-corpus-search')).fetchone()
            if row is not None and row['status'] == 'active':
                saved = strict_json_loads(self.store.blobs.get(row['content_sha256']))
                if not isinstance(saved, dict):
                    raise LatticeConflict('retained corpus observation is not an inspectable object')
                active_request = ('observation' in saved
                                  and self._active_search_request(conn, self._search_request_block(saved), key))
                epoch = saved.get('observation', {}).get('collection_started_epoch')
                now = int(time.time())
                if active_request and type(epoch) is int and 0 <= now - epoch <= proposal.corpus.max_coverage_age_seconds:
                    if lexical:
                        retained = material_corpus.lexical_complete(saved, max_results=top)
                    else:
                        _, issues, complete = validate([saved], max_results=top)
                        retained = complete or material and (material_corpus.vector_gap(saved) or any(
                            issue['code'] == material_corpus.RENDITION_GAP for issue in issues))
                    # An interrupted collection can retain the known reason a
                    # semantic request failed and continue its independent text
                    # read. An ordinary refresh uses a new registry revision
                    # and observes both legs again.
                    if retained:
                        return saved, {'block_id': row['block_id'], 'sha256': row['content_sha256']}, epoch
            if retained_rows:
                key_for_reuse = (query, sha256_bytes(canonical_bytes(request)))
                carried = self._borrow_observation(conn, retained_rows.get(key_for_reuse, ()), intent, proposal,
                                                   validate, lexical=lexical, source_work=source_work)
                if carried is not None:
                    return carried
            started = int(time.time())
            intent_block = self._block(conn, semantic_type='cumulative-work-search-intent', content=canonical_bytes(intent),
                                       evidence_level='request-before-dispatch', source_ref=key + '/intent',
                                       source_sha256=sha256_bytes(canonical_bytes(intent)))
        if blocked_by is None:
            search = searcher(*args)
        else:
            search = {'query': query, 'request': request, 'request_sha256': sha256_bytes(canonical_bytes(request)),
                      'http_status': None, 'attempted': False, 'response': {
                          'contract': 'CumulativeWorkSearchDeferred/1.0', 'dependency_query': blocked_by,
                          'reason': 'This required source was unavailable earlier in the same collection; no additional request was dispatched.'}}
        if material:
            # Source authority comes from the owner's proposal, never a reply.
            search = {**search, 'source': 'octopus-materials', 'descriptor': source.model_dump(mode='json')}
        if lexical:
            search = {**search, 'coverage_mode': material_corpus.LEXICAL_MODE}
        search = {**search, 'observation': {'collection_started_epoch': started, 'intent_block': intent_block}}
        raw = canonical_bytes(search)
        with self.store.transaction() as conn:
            block = self._block(conn, semantic_type='cumulative-work-corpus-search', content=raw,
                                evidence_level='octopus-query-response', source_ref=key, source_sha256=sha256_bytes(raw),
                                transformation={'query': query, 'request_sha256': search['request_sha256'], 'http_status': search['http_status']},
                                lookup_key=lookup_key)
        return search, block, started

    def _refresh(self, work_id: str, *, expected_revision: int, reuse_completed: bool = False) -> dict[str, Any]:
        before = self.get(work_id, include_timeline=False, include_coverage=False)
        if before["revision"] != expected_revision:
            raise LatticeConflict("cumulative-work revision changed before coverage refresh")
        if before["state"] in TERMINAL_STATES:
            raise LatticeConflict("terminal cumulative work cannot refresh its admission coverage")
        proposal = WorkProposalV1.model_validate(before["intent"])
        prior_coverage = self._read_coverage(before) if reuse_completed and before['coverage'] else None
        retained_rows = self._prior_completed_observations(before, prior_coverage)
        source_work = None
        source_coverage = None
        source_ids = set()
        if proposal.reuse_coverage is not None:
            source_work = proposal.reuse_coverage.work_id
            if before['coverage'] is None:
                donor = self._coverage_source(source_work, proposal.reuse_coverage.coverage_sha256)
                source_coverage = {key: donor['coverage'][key] for key in ('block_id', 'sha256')}
                imports = self._prior_completed_observations(donor, self._read_coverage(donor), direct_only=True)
                for key, group in imports.items():
                    retained_rows.setdefault(key, []).extend(group)
            elif prior_coverage is not None:
                borrowed_from = prior_coverage.get('borrowed_from')
                if borrowed_from is not None:
                    source_coverage = borrowed_from['coverage']
            source_prefix = 'lattice:cumulative-work-observation/' + source_work + '/'
            source_ids = {row['block_id'] for group in retained_rows.values() for row in group
                          if row['source_ref'].startswith(source_prefix)}
        # This boundary precedes every contributing observation, including slow
        # earlier queries. Publication cannot make the recovery evidence younger.
        collection_started_epoch = int(time.time())
        observations = []
        for source in proposal.corpus.sources:
            blocked_by = None
            lexical_fallback = False
            lexical_blocked_by = None
            for query in proposal.search_queries:
                observation = self._observe_search(work_id, expected_revision, proposal, source, query, blocked_by,
                                                   retained_rows=retained_rows, source_work=source_work)
                observations.append(observation)
                status = observation[0].get('http_status')
                if blocked_by is None and (status is None or status >= 500):
                    blocked_by = query
                if (not isinstance(source, str) and callable(getattr(self.material_search, 'lexical', None))
                        and material_corpus.vector_gap(observation[0])):
                    lexical_fallback = True
                if lexical_fallback and status != 200:
                    partial = self._observe_search(work_id, expected_revision, proposal, source, query,
                                                   lexical_blocked_by, lexical=True, retained_rows=retained_rows,
                                                   source_work=source_work)
                    observations.append(partial)
                    partial_status = partial[0].get('http_status')
                    if lexical_blocked_by is None and (partial_status is None or partial_status >= 500):
                        lexical_blocked_by = query
        searches = [item[0] for item in observations]
        collection_started_epoch = min([collection_started_epoch, *(item[2] for item in observations)])
        conversations = [item for item in searches if item.get('source') != 'octopus-materials']
        materials = [item for item in searches if item.get('source') == 'octopus-materials']
        conversation_candidates, conversation_issues, conversation_complete = self._corpus_candidates(conversations, max_results=proposal.corpus.max_results_per_query)
        material_candidates, material_issues, material_complete = material_corpus.candidates(materials, max_results=proposal.corpus.max_results_per_query)
        corpus_candidates = [*conversation_candidates, *material_candidates]
        corpus_issues = [*conversation_issues, *material_issues]
        corpus_complete = conversation_complete and material_complete
        with self.store.transaction() as conn:
            current = self._current_in_transaction(conn, work_id)
            document = current["document"]
            if document["revision"] != expected_revision:
                raise LatticeConflict("cumulative-work revision changed while corpus coverage was being gathered")
            response_blocks = [item[1] for item in observations]
            request_blocks = [self._search_request_block(item[0]) for item in observations]
            borrowed = [block for block in response_blocks if block['block_id'] in source_ids]
            if borrowed and source_coverage is None:
                raise LatticeConflict('borrowed coverage observation has no source receipt')
            self._require_active_coverage_evidence(conn, [*response_blocks, *request_blocks,
                                                          *([source_coverage] if borrowed else [])])
            registry = self._registry_candidates(conn, document, exclude_work_id=work_id)
            registry_snapshot = {
                "contract_version": "CumulativeWorkRegistrySnapshot/1.0",
                "work_id": work_id,
                **registry,
            }
            registry_block = self._block(
                conn,
                semantic_type="cumulative-work-registry-snapshot",
                content=canonical_bytes(registry_snapshot),
                evidence_level="transactional-registry-snapshot",
            )
            required_complete = registry["complete"] and (corpus_complete or not proposal.corpus.required)
            candidates = [*registry["candidates"], *corpus_candidates]
            candidate_refs = [item["candidate_ref"] for item in candidates]
            if len(candidate_refs) != len(set(candidate_refs)):
                raise LatticeConflict("coverage candidate identities collide across registry and corpus")
            admission_issues = []
            if len(candidates) > MAX_WORK_DISPOSITIONS:
                required_complete = False
                admission_issues.append({
                    "code": "ADJUDICATION_CAPACITY_EXCEEDED",
                    "affectsCompleteness": True,
                    "reason": f"{len(candidates)} aggregate candidates exceed the {MAX_WORK_DISPOSITIONS} disposition limit; refine the proposal queries before reservation. All candidates are retained.",
                })
            now = stamp()
            coverage_body = {
                "contract_version": "CumulativeWorkCoverage/3.0",
                "work_id": work_id,
                "intent_sha256": document["intent_sha256"],
                "generated_epoch": int(time.time()),
                "collection_started_epoch": collection_started_epoch,
                "complete": required_complete,
                "registry_complete": registry["complete"],
                "corpus_required": proposal.corpus.required,
                "corpus_complete": corpus_complete,
                "corpus_policy": {
                    **proposal.corpus.model_dump(mode="json"),
                    "semantic_top": WORK_CORPUS_SEMANTIC_TOP,
                    "delivery_limit": WORK_CORPUS_DELIVERY_LIMIT,
                    "evaluation_contract_version": material_corpus.TEXT_COVERAGE_VERSION if materials else 1,
                    "selection_bounded": True,
                },
                "registry_fingerprint": registry["fingerprint"],
                "candidates": candidates,
                "issues": [*registry["issues"], *corpus_issues, *admission_issues],
                "search_request_blocks": request_blocks,
            }
            if reuse_completed:
                prior_ids = {row['block_id'] for group in retained_rows.values() for row in group}
                coverage_body['reused_observations'] = [block for block in response_blocks if block['block_id'] in prior_ids]
            if borrowed:
                coverage_body['borrowed_from'] = {'work_id': source_work, 'coverage': source_coverage,
                                                 'observations': borrowed}
            sources = [self._block_source(registry_block), *(self._block_source(block) for block in response_blocks)]
            if borrowed:
                sources.append(self._block_source(source_coverage))
            coverage_document = {
                "generated_object": generated_object(
                    kind="lattice.cumulative-work-coverage",
                    schema_name="cumulative-work-coverage",
                    schema_version=3,
                    role="snapshot",
                    subject=f"{work_id}:coverage:{document['revision'] + 1}",
                    sources=sources,
                ),
                **coverage_body,
            }
            coverage_block = self._block(
                conn,
                semantic_type="cumulative-work-coverage",
                content=canonical_bytes(coverage_document),
                evidence_level="candidate-coverage-receipt",
            )
            next_body = deepcopy(document)
            next_body.pop("generated_object", None)
            next_body.pop("coverage_dispute", None)
            next_body["revision"] += 1
            next_body["updated_at"] = now
            next_body["coverage"] = {
                "block_id": coverage_block["block_id"],
                "sha256": coverage_block["sha256"],
                "complete": required_complete,
                "candidate_count": len(candidates),
                "generated_at": now,
                "generated_epoch": coverage_body["generated_epoch"],
                "collection_started_epoch": collection_started_epoch,
                "issues": coverage_body["issues"],
            }
            self._publish(
                conn,
                body=next_body,
                action="coverage-refreshed",
                sources=[self._block_source(coverage_block)],
                predecessor=current,
                event_payload={"coverage_block_id": coverage_block["block_id"], "coverage_sha256": coverage_block["sha256"], "complete": required_complete},
            )
        return self.get(work_id)

    def _read_coverage(self, document: dict[str, Any]) -> dict[str, Any]:
        coverage = document.get("coverage")
        if not isinstance(coverage, dict):
            raise LatticeConflict("cumulative work has no prior-work coverage receipt")
        raw = self.store.blobs.get(coverage["sha256"])
        value = strict_json_loads(raw)
        if not isinstance(value, dict) or value.get("contract_version") not in {"CumulativeWorkCoverage/1.0", "CumulativeWorkCoverage/2.0", "CumulativeWorkCoverage/3.0"}:
            raise LatticeConflict("cumulative-work coverage receipt is malformed")
        if value.get("work_id") != document["work_id"] or sha256_bytes(raw) != coverage["sha256"]:
            raise LatticeConflict("cumulative-work coverage receipt does not bind this work item")
        if value.get('borrowed_from'):
            self._collection_sources(value)
        return value

    @staticmethod
    def _search_request_block(observation):
        try:
            block = observation['observation']['intent_block']
            return {"block_id": block['block_id'], "sha256": block['sha256']}
        except (KeyError, TypeError) as error:
            raise LatticeConflict("cumulative-work coverage evidence lacks its original search request; refresh coverage") from error

    @staticmethod
    def _active_search_request(conn, fact, source_ref):
        original = conn.execute("""SELECT b.content_sha256
            FROM context_blocks b JOIN block_status s ON s.block_id=b.block_id
            WHERE b.block_id=? AND b.project_id=? AND b.semantic_type='cumulative-work-search-intent'
              AND b.source_ref=? AND b.issuer_kind='cumulative-work-registry' AND b.issuer_ref='CumulativeWork/1.0'
              AND s.status='active'
            """, (fact['block_id'], PROJECT_ID, source_ref + '/intent')).fetchone()
        if original is None:
            return False
        if original['content_sha256'] != fact['sha256']:
            raise LatticeConflict('retained search request digest does not match its original evidence')
        return True

    def _collection_sources(self, coverage):
        sources = coverage['generated_object']['sources']
        borrowed = coverage.get('borrowed_from')
        if not borrowed:
            return sources
        observation_refs = {(row['ref'], row['sha256']) for row in sources[1:-1]}
        if (len(sources) < 3 or sources[-1] != self._block_source(borrowed['coverage'])
                or not borrowed['observations']
                or any((f"lattice:block/{row['block_id']}", row['sha256']) not in observation_refs
                       for row in borrowed['observations'])):
            raise LatticeConflict('borrowed search observations do not bind their source receipt')
        return sources[:-1]

    def _reservation_evidence(self, document, coverage):
        sources = self._collection_sources(coverage)
        if not 1 <= len(sources) <= 1 + 2 * MAX_WORK_CORPUS_SOURCES * MAX_WORK_QUERIES:
            raise LatticeConflict("cumulative-work coverage evidence has an invalid observation count; refresh coverage")
        request_blocks = coverage.get('search_request_blocks')
        if request_blocks is None:
            # Older receipts only name the replies. Their immutable bytes
            # bind the original request, so resolve it before the writer fence.
            request_blocks = []
            try:
                for source in sources[1:]:
                    saved = strict_json_loads(self.store.blobs.get(source['sha256']))
                    if not isinstance(saved, dict):
                        raise ValueError('original corpus observation is not an object')
                    # Releases before the request journal embedded the request
                    # directly in the response block, covered by its own status.
                    if 'observation' in saved:
                        request_blocks.append(self._search_request_block(saved))
            except (OSError, ValueError, KeyError) as error:
                raise LatticeConflict("cumulative-work coverage evidence could not be opened; refresh coverage") from error
        elif not isinstance(request_blocks, list) or len(request_blocks) != len(sources) - 1:
            raise LatticeConflict("cumulative-work coverage evidence has an invalid request roster; refresh coverage")
        return [
            {"block_id": document["coverage"]["block_id"], "sha256": document["coverage"]["sha256"]},
            *({"block_id": source["ref"].removeprefix("lattice:block/"), "sha256": source["sha256"]}
              for source in coverage['generated_object']['sources']),
            *request_blocks,
        ]

    @staticmethod
    def _require_active_coverage_evidence(conn, blocks):
        # The same writer transaction orders evidence status changes against
        # coverage publication or lease admission. It only seeks block metadata.
        matched = conn.execute("""SELECT count(*)
            FROM json_each(?) AS refs
            JOIN context_blocks b ON b.block_id=json_extract(refs.value,'$.block_id')
            JOIN block_status s ON s.block_id=b.block_id
            WHERE b.content_sha256=json_extract(refs.value,'$.sha256')
              AND b.project_id=? AND b.issuer_kind='cumulative-work-registry'
              AND b.issuer_ref='CumulativeWork/1.0' AND s.status='active'
            """, (canonical_bytes(blocks).decode(), PROJECT_ID)).fetchone()[0]
        if matched != len(blocks):
            raise LatticeConflict("cumulative-work coverage evidence changed or is unavailable; refresh coverage before proceeding")

    def _check_material_text_coverage(self, document, coverage):
        intent = document['intent']
        sources = [source for source in intent['corpus']['sources'] if isinstance(source, dict)]
        if not sources or coverage['corpus_policy'].get('evaluation_contract_version') == material_corpus.TEXT_COVERAGE_VERSION:
            return
        # Older receipts did not distinguish a complete search of available
        # renditions from coverage of the selection. Reuse their sealed local
        # observations, with no search, model dispatch or freshness change.
        remaining = {(canonical_bytes(source), query) for source in sources for query in intent['search_queries']}
        limit = intent['corpus']['max_results_per_query']
        try:
            for ref in self._collection_sources(coverage):
                observation = strict_json_loads(self.store.blobs.get(ref['sha256']))
                if observation.get('source') != 'octopus-materials':
                    continue
                key = (canonical_bytes(observation['descriptor']), observation['query'])
                if key not in remaining or not material_corpus.candidates([observation], max_results=limit)[2]:
                    break
                remaining.remove(key)
            else:
                if not remaining:
                    return
        except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
            raise LatticeConflict('retained material coverage evidence is unavailable; refresh before reservation') from error
        raise LatticeConflict('retained material coverage does not establish complete renditions; refresh before reservation')

    @staticmethod
    def _assert_lease(document: dict[str, Any], lease_id: str, *, allow_expired: bool = False) -> dict[str, Any]:
        lease = document.get("lease")
        if not isinstance(lease, dict) or lease.get("lease_id") != lease_id:
            raise LatticeConflict("cumulative-work lease does not match the active generation")
        if not allow_expired and int(lease["expires_epoch"]) <= int(time.time()):
            raise LatticeConflict("cumulative-work lease expired; claim the retained work instead of writing through it")
        return lease

    def reserve(self, work_id: str, value: WorkReserveV1) -> dict[str, Any]:
        with self.store._connect(set_journal_mode=False) as conn:
            conn.execute("PRAGMA query_only=ON")
            preflight = self._current_in_transaction(conn, work_id)
        prepared = preflight["document"]
        if prepared["state"] != "proposed":
            raise LatticeConflict("only proposed cumulative work can be resolved and reserved")
        if prepared["revision"] != value.expected_revision:
            raise LatticeConflict("cumulative-work revision changed before reservation")
        coverage = self._read_coverage(prepared)
        if prepared["coverage"]["sha256"] != value.expected_coverage_sha256:
            raise LatticeConflict("reservation names stale cumulative-work coverage")
        if coverage["contract_version"] != "CumulativeWorkCoverage/3.0":
            raise LatticeConflict("legacy coverage lacks declared query evaluation assurance; refresh coverage before reservation")
        if not coverage["complete"] or any(
            _octopus_issue_blocks_evaluation(issue) for issue in coverage["issues"]
        ):
            raise LatticeConflict("prior-work coverage is incomplete; inspect issues, refine over-capacity queries or refresh after failed retrieval legs recover")
        max_age = int(prepared["intent"]["corpus"]["max_coverage_age_seconds"])
        deadline = int(coverage["collection_started_epoch"]) + max_age
        if int(time.time()) > deadline:
            raise LatticeConflict("prior-work coverage is stale; refresh it before reservation")
        evidence = self._reservation_evidence(prepared, coverage)
        self._check_material_text_coverage(prepared, coverage)
        with self.store.transaction() as conn:
            current = self._current_in_transaction(conn, work_id)
            document = current["document"]
            if current["artifact_id"] != preflight["artifact_id"]:
                raise LatticeConflict("cumulative-work revision changed before reservation")
            if int(time.time()) > deadline:
                raise LatticeConflict("prior-work coverage is stale; refresh it before reservation")
            self._require_active_coverage_evidence(conn, evidence)
            registry = self._registry_candidates(conn, document, exclude_work_id=work_id)
            if registry["fingerprint"] != coverage["registry_fingerprint"] or not registry["complete"]:
                raise LatticeConflict("the shared work registry changed after review; refresh coverage before reservation")
            candidates = coverage["candidates"]
            expected_refs = {item["candidate_ref"] for item in candidates}
            dispositions = {item.candidate_ref: item for item in value.dispositions}
            if set(dispositions) != expected_refs:
                missing = sorted(expected_refs - set(dispositions))
                extra = sorted(set(dispositions) - expected_refs)
                raise LatticeConflict(f"candidate review must cover the exact receipt: missing={missing[:10]}, extra={extra[:10]}")
            by_ref = {item["candidate_ref"]: item for item in candidates}
            for candidate_ref, disposition in dispositions.items():
                candidate = by_ref[candidate_ref]
                identity_match = candidate.get("identity_match")
                if identity_match in {"exact-intent", "stable-key"}:
                    allowed_relations = {WorkRelation.satisfies, WorkRelation.overlaps}
                    if candidate["state"] == "failed":
                        allowed_relations.add(WorkRelation.extends)
                    if disposition.relation not in allowed_relations:
                        raise LatticeConflict(
                            f"{candidate_ref} has an explicit utility identity match. Review it as satisfying or overlapping work, "
                            "extend a failed attempt with explicitly remaining utility, or revise the declared utility."
                        )
                if (
                    disposition.relation == WorkRelation.satisfies
                    and candidate["source"] == "work-registry"
                    and candidate["state"] not in {"active", "waiting", "completed"}
                ):
                    raise LatticeConflict(f"{candidate_ref} is {candidate['state']} and cannot satisfy the proposed utility")
            review_payload = {
                "contract_version": "CumulativeWorkReview/1.0",
                "work_id": work_id,
                "expected_revision": value.expected_revision,
                "coverage_sha256": value.expected_coverage_sha256,
                "reviewer_ref": value.owner_ref,
                "dispositions": [item.model_dump(mode="json") for item in value.dispositions],
            }
            review_document = {
                "generated_object": generated_object(
                    kind="lattice.cumulative-work-review",
                    schema_name="cumulative-work-review",
                    role="snapshot",
                    subject=f"{work_id}:review:{document['revision'] + 1}",
                    sources=[{"ref": f"lattice:block/{document['coverage']['block_id']}", "revision": None, "sha256": document["coverage"]["sha256"]}],
                ),
                **review_payload,
            }
            review_block = self._block(
                conn,
                semantic_type="cumulative-work-review",
                content=canonical_bytes(review_document),
                evidence_level="explicit-utility-adjudication",
            )
            next_body = deepcopy(document)
            next_body.pop("generated_object", None)
            next_body["revision"] += 1
            next_body["updated_at"] = stamp()
            next_body["review_block_id"] = review_block["block_id"]
            satisfying = [item for item in value.dispositions if item.relation == WorkRelation.satisfies]
            # Exact proposed intents are contenders, not reusable results. The
            # serialized transaction and checked registry fingerprint let one
            # acquire a lease; the next caller must refresh and join that winner.
            contenders = [item.candidate_ref for item in value.dispositions
                          if item.relation == WorkRelation.overlaps
                          and by_ref[item.candidate_ref]["source"] == "work-registry"
                          and by_ref[item.candidate_ref].get("identity_match") == "exact-intent"
                          and by_ref[item.candidate_ref]["state"] == "proposed"]
            overlapping = [item for item in value.dispositions if item.relation == WorkRelation.overlaps and item.candidate_ref not in contenders]
            if satisfying:
                local_targets = [by_ref[item.candidate_ref] for item in satisfying if by_ref[item.candidate_ref]["source"] == "work-registry"]
                joins_unfinished = any(item["state"] not in TERMINAL_STATES for item in local_targets)
                next_body["state"] = "superseded" if joins_unfinished else "completed"
                next_body["resolution"] = {"mode": "reuse", "candidate_refs": [item.candidate_ref for item in satisfying]}
                next_body["lease"] = None
                next_body["terminal_at"] = stamp()
                action = "reused"
                outcome = "joined" if joins_unfinished else "reused"
            elif overlapping:
                next_body["state"] = "proposed"
                next_body["resolution"] = {"mode": "blocked-overlap", "candidate_refs": [item.candidate_ref for item in overlapping]}
                next_body["lease"] = None
                action = "overlap-blocked"
                outcome = "blocked"
            else:
                lease_id = opaque_id("worklease")
                next_body["state"] = "active"
                next_body["resolution"] = {"mode": "new-work", "reviewed_candidate_refs": sorted(expected_refs), "contender_refs": contenders}
                next_body["lease"] = {
                    "lease_id": lease_id,
                    "owner_ref": value.owner_ref,
                    "acquired_at": stamp(),
                    "expires_epoch": int(time.time()) + value.lease_seconds,
                }
                action = "reserved"
                outcome = "reserved"
            published = self._publish(
                conn,
                body=next_body,
                action=action,
                sources=[self._block_source(review_block)],
                predecessor=current,
                event_payload={"review_block_id": review_block["block_id"], "outcome": outcome},
            )
            relation_map = {
                WorkRelation.satisfies: EdgeRelation.satisfied_by,
                WorkRelation.extends: EdgeRelation.extends,
                WorkRelation.overlaps: EdgeRelation.overlaps,
                WorkRelation.contradicts: EdgeRelation.contradicts,
                WorkRelation.distinct: EdgeRelation.distinct_from,
            }
            for disposition in value.dispositions:
                relation = relation_map.get(disposition.relation)
                if relation is None:
                    continue
                candidate = by_ref[disposition.candidate_ref]
                target_type = {"work-registry": "cumulative-work", "octopus": "octopus-conversation",
                               "octopus-materials": "octopus-material"}[candidate["source"]]
                self.store._insert_edge(
                    conn,
                    project_id=PROJECT_ID,
                    relation=relation,
                    source_type="cumulative-work",
                    source_id=work_id,
                    source_revision=published["content_sha256"],
                    target_type=target_type,
                    target_id=disposition.candidate_ref,
                    target_revision=candidate["candidate_sha256"],
                    metadata={"basis": disposition.basis, "remaining_utility": disposition.remaining_utility, "coverage_sha256": value.expected_coverage_sha256},
                )
        result = self.get(work_id)
        result["reservation_outcome"] = outcome
        return result

    def claim(self, work_id: str, value: WorkClaimV1) -> dict[str, Any]:
        with self.store.transaction() as conn:
            current = self._current_in_transaction(conn, work_id)
            document = current["document"]
            if document["revision"] != value.expected_revision:
                raise LatticeConflict("cumulative-work revision changed before claim")
            if document["state"] == "active":
                lease = document.get("lease")
                if isinstance(lease, dict) and int(lease["expires_epoch"]) > int(time.time()):
                    raise LatticeConflict("cumulative work still has a live lease")
            elif document["state"] != "waiting":
                raise LatticeConflict("only waiting or lease-expired cumulative work can be claimed")
            next_body = deepcopy(document)
            next_body.pop("generated_object", None)
            next_body["revision"] += 1
            next_body["state"] = "active"
            next_body["updated_at"] = stamp()
            next_body["lease"] = {
                "lease_id": opaque_id("worklease"),
                "owner_ref": value.owner_ref,
                "acquired_at": stamp(),
                "expires_epoch": int(time.time()) + value.lease_seconds,
                "claim_reason": value.reason,
            }
            self._publish(conn, body=next_body, action="claimed", sources=[], predecessor=current, event_payload={"owner_ref": value.owner_ref, "reason": value.reason})
        return self.get(work_id)

    def renew(self, work_id: str, value: WorkRenewV1) -> dict[str, Any]:
        with self.store.transaction() as conn:
            current = self._current_in_transaction(conn, work_id)
            document = current["document"]
            if document["revision"] != value.expected_revision or document["state"] != "active":
                raise LatticeConflict("cumulative work changed or is not active")
            lease = self._assert_lease(document, value.lease_id)
            next_body = deepcopy(document)
            next_body.pop("generated_object", None)
            next_body["revision"] += 1
            next_body["updated_at"] = stamp()
            next_body["lease"] = {**lease, "expires_epoch": int(time.time()) + value.lease_seconds, "renewed_at": stamp()}
            self._publish(conn, body=next_body, action="lease-renewed", sources=[], predecessor=current)
        return self.get(work_id)

    def checkpoint(self, work_id: str, value: WorkCheckpointV1) -> dict[str, Any]:
        with self.store.transaction() as conn:
            current = self._current_in_transaction(conn, work_id)
            document = current["document"]
            if document["revision"] != value.expected_revision or document["state"] != "active":
                raise LatticeConflict("cumulative work changed or is not active")
            lease = self._assert_lease(document, value.lease_id)
            checkpoint_body = {
                "contract_version": "CumulativeWorkCheckpoint/1.0",
                "work_id": work_id,
                "work_revision": document["revision"],
                "summary": value.summary,
                "content": value.content,
                "completed": value.completed,
                "remaining": value.remaining,
                "failed": value.failed,
            }
            checkpoint_document = {
                "generated_object": generated_object(
                    kind="lattice.cumulative-work-checkpoint",
                    schema_name="cumulative-work-checkpoint",
                    role="snapshot",
                    subject=f"{work_id}:checkpoint:{document['record_counts']['checkpoints'] + 1}",
                    sources=[{"ref": f"lattice:artifact/{current['artifact_id']}", "revision": None, "sha256": current["content_sha256"]}],
                ),
                **checkpoint_body,
            }
            checkpoint_block = self._block(conn, semantic_type="cumulative-work-checkpoint", content=canonical_bytes(checkpoint_document), evidence_level="durable-work-checkpoint")
            next_body = deepcopy(document)
            next_body.pop("generated_object", None)
            next_body["revision"] += 1
            next_body["updated_at"] = stamp()
            next_body["latest_checkpoint_block_id"] = checkpoint_block["block_id"]
            next_body["record_counts"]["checkpoints"] += 1
            if value.renew_lease_seconds is not None:
                next_body["lease"] = {**lease, "expires_epoch": int(time.time()) + value.renew_lease_seconds, "renewed_at": stamp()}
            published = self._publish(conn, body=next_body, action="checkpointed", sources=[self._block_source(checkpoint_block)], predecessor=current, event_payload={"record_block_id": checkpoint_block["block_id"], "summary": value.summary})
            self.store._insert_edge(conn, project_id=PROJECT_ID, relation=EdgeRelation.produced, source_type="cumulative-work", source_id=work_id, source_revision=published["content_sha256"], target_type="context-block", target_id=checkpoint_block["block_id"], target_revision=checkpoint_block["sha256"], metadata={"kind": "checkpoint"})
        return self.get(work_id)

    def wait(self, work_id: str, value: WorkWaitV1) -> dict[str, Any]:
        with self.store.transaction() as conn:
            current = self._current_in_transaction(conn, work_id)
            document = current["document"]
            if document["revision"] != value.expected_revision or document["state"] != "active":
                raise LatticeConflict("cumulative work changed or is not active")
            self._assert_lease(document, value.lease_id)
            next_body = deepcopy(document)
            next_body.pop("generated_object", None)
            next_body["revision"] += 1
            next_body["state"] = "waiting"
            next_body["updated_at"] = stamp()
            next_body["lease"] = None
            next_body["waiting_reason"] = value.reason
            self._publish(conn, body=next_body, action="waiting", sources=[], predecessor=current, event_payload={"reason": value.reason})
        return self.get(work_id)

    def finish(self, work_id: str, value: WorkFinishV1) -> dict[str, Any]:
        with self.store.transaction() as conn:
            current = self._current_in_transaction(conn, work_id)
            document = current["document"]
            if document["revision"] != value.expected_revision or document["state"] != "active":
                raise LatticeConflict("cumulative work changed or is not active")
            self._assert_lease(document, value.lease_id)
            result_body = {
                "contract_version": "CumulativeWorkResult/1.0",
                "work_id": work_id,
                "work_revision": document["revision"],
                "outcome": value.outcome,
                "result_kind": value.result_kind,
                "summary": value.summary,
                "content": value.content,
                "evidence_refs": value.evidence_refs,
                "reusable_queries": value.reusable_queries,
            }
            result_document = {
                "generated_object": generated_object(
                    kind="lattice.cumulative-work-result",
                    schema_name="cumulative-work-result",
                    role="snapshot",
                    subject=f"{work_id}:result:{document['record_counts']['results'] + 1}",
                    sources=[{"ref": f"lattice:artifact/{current['artifact_id']}", "revision": None, "sha256": current["content_sha256"]}],
                ),
                **result_body,
            }
            result_block = self._block(conn, semantic_type=f"cumulative-work-{value.result_kind}", content=canonical_bytes(result_document), evidence_level="durable-work-result")
            next_body = deepcopy(document)
            next_body.pop("generated_object", None)
            next_body["revision"] += 1
            next_body["state"] = value.outcome
            next_body["updated_at"] = stamp()
            next_body["terminal_at"] = stamp()
            next_body["lease"] = None
            next_body["result_block_id"] = result_block["block_id"]
            next_body["record_counts"]["results"] += 1
            published = self._publish(conn, body=next_body, action=value.outcome, sources=[self._block_source(result_block)], predecessor=current, event_payload={"record_block_id": result_block["block_id"], "result_kind": value.result_kind, "summary": value.summary})
            self.store._insert_edge(conn, project_id=PROJECT_ID, relation=EdgeRelation.produced, source_type="cumulative-work", source_id=work_id, source_revision=published["content_sha256"], target_type="context-block", target_id=result_block["block_id"], target_revision=result_block["sha256"], metadata={"kind": value.result_kind, "outcome": value.outcome})
        return self.get(work_id)

    def _timeline(self, work_id: str, head_seq: int) -> list[dict[str, Any]]:
        with self.store._connect() as conn:
            rows = conn.execute(
                "SELECT seq,payload_json,occurred_at FROM events INDEXED BY events_subject_seq "
                "WHERE subject_type=? AND subject_id=? AND event_type=? AND seq<=? ORDER BY seq",
                (SUBJECT_TYPE, work_id, GENERATION_EVENT, head_seq),
            )
            return [{"seq": row["seq"], "occurred_at": row["occurred_at"], **strict_json_loads(row["payload_json"])} for row in rows]

    def get(self, work_id: str, *, include_timeline: bool = True, include_coverage: bool = True) -> dict[str, Any]:
        with self.store._connect() as conn:
            current = self._current_in_transaction(conn, work_id)
        result = deepcopy(current["document"])
        result["current_artifact_id"] = current["artifact_id"]
        result["current_content_sha256"] = current["content_sha256"]
        result["event_seq"] = current["event_seq"]
        lease = result.get("lease")
        result["lease_status"] = "expired" if isinstance(lease, dict) and int(lease["expires_epoch"]) <= int(time.time()) else "active" if isinstance(lease, dict) else "none"
        if include_coverage and result.get("coverage") is not None:
            result["coverage_receipt"] = self._read_coverage(result)
        if include_timeline:
            result["timeline"] = self._timeline(work_id, current["event_seq"])
        return result

    def list(self, *, state: str | None = None, scope_ref: str | None = None, query: str | None = None, limit: int = 100) -> dict[str, Any]:
        if not 1 <= limit <= 1000:
            raise ValueError("cumulative-work list limit must be between 1 and 1000")
        with self.store._connect() as conn:
            rows = self._current_rows(conn)
        query_tokens = _tokens(query) if query else set()
        items = []
        for row in reversed(rows):
            document = row["document"]
            if state is not None and document["state"] != state:
                continue
            if scope_ref is not None and scope_ref not in document["intent"]["scope_refs"]:
                continue
            if query_tokens and not query_tokens <= _tokens(document["title"], document["objective"], document["intent"]):
                continue
            items.append({
                "work_id": row["work_id"],
                "title": document["title"],
                "state": document["state"],
                "revision": document["revision"],
                "scope_refs": document["intent"]["scope_refs"],
                "owner_ref": document["lease"]["owner_ref"] if document.get("lease") else None,
                "lease_status": "expired" if document.get("lease") and int(document["lease"]["expires_epoch"]) <= int(time.time()) else "active" if document.get("lease") else "none",
                "latest_checkpoint_block_id": document.get("latest_checkpoint_block_id"),
                "result_block_id": document.get("result_block_id"),
                "updated_at": document["updated_at"],
            })
        return {"items": items[:limit], "matched": len(items), "returned": min(len(items), limit), "truncated": len(items) > limit}

    def find_material_evidence(
        self, version_id: str, *, after: str | None = None, limit: int = WORK_EVIDENCE_PAGE_SIZE,
    ) -> dict[str, Any]:
        if not re.fullmatch(MATERIAL_VERSION_PATTERN, version_id):
            raise ValueError("expected an exact Octopus material version")
        if not 1 <= limit <= WORK_EVIDENCE_PAGE_MAX:
            raise ValueError(f"result evidence page limit must be between 1 and {WORK_EVIDENCE_PAGE_MAX}")
        cutoff = None
        if after is not None:
            source, _, sequence = after.partition(":")
            if source != version_id or not re.fullmatch(r"[1-9][0-9]{0,18}", sequence) or int(sequence) >= 2**63:
                raise ValueError("result evidence cursor must belong to this exact material version")
            cutoff = int(sequence)
        # Completed result publications are immutable. Reuse resolutions have
        # no publication of their own. Seek backward on the existing project
        # event index, and bound the number of opened result blobs per call.
        before = "AND e.seq < ?" if cutoff is not None else ""
        params = (PROJECT_ID, SUBJECT_TYPE, GENERATION_EVENT)
        with self.store._connect(set_journal_mode=False) as conn:
            conn.execute("PRAGMA query_only=ON")
            rows = conn.execute(
                f"""SELECT e.subject_id AS work_id,e.seq,e.payload_json,a.artifact_id,a.content_sha256,a.generated_json
                    FROM events e INDEXED BY events_project_seq
                    LEFT JOIN artifacts a ON a.artifact_id=json_extract(e.payload_json,'$.artifact_id')
                    WHERE e.project_id=? AND e.subject_type=? AND e.event_type=?
                      AND json_extract(e.payload_json,'$.action')='completed' {before}
                    ORDER BY e.seq DESC LIMIT ?""",
                (*params, limit + 1) if cutoff is None else (*params, cutoff, limit + 1),
            ).fetchall()
        ref = f"octopus:material:{version_id}"
        items = []
        for row in rows[:limit]:
            try:
                current = self._decode_current(row)
                document = current["document"]
                if document["work_id"] != row["work_id"] or document["state"] != "completed":
                    raise ValueError("completed publication has a different work identity or state")
                source, result = read_result_block(document, self.store.blobs.get)
                if ref not in result["evidence_refs"]:
                    continue
                work = document | {"coverage_receipt": self._read_coverage(document)}
                items.append({
                    "work_id": row["work_id"], "revision": document["revision"],
                    "artifact_id": current["artifact_id"], "title": document["title"],
                    "result_kind": result["result_kind"], "result_source": source,
                    "evidence": material_evidence(work, [ref])[0],
                })
            except (LatticeConflict, KeyError, OSError, TypeError, ValueError) as error:
                raise LatticeConflict(f"cannot verify completed result for {row['work_id']}: {error}") from error
        return {
            "contract_version": "CumulativeWorkMaterialEvidencePage/1.0",
            "version_id": version_id, "items": items, "examined": min(len(rows), limit),
            "next_after": f"{version_id}:{rows[limit - 1]['seq']}" if len(rows) > limit else None,
        }

    def status(self) -> dict[str, Any]:
        with self.store._connect() as conn:
            rows = self._current_rows(conn)
        now = int(time.time())
        counts = Counter(row["document"]["state"] for row in rows)
        expired = [
            row["work_id"]
            for row in rows
            if isinstance(row["document"].get("lease"), dict)
            and int(row["document"]["lease"]["expires_epoch"]) <= now
        ]
        return {
            "contract_version": "CumulativeWorkStatus/1.0",
            "project_id": PROJECT_ID,
            "counts": dict(sorted(counts.items())),
            "total": len(rows),
            "expired_lease_work_ids": expired,
            "supported_corpus_sources": ["octopus", "octopus-materials"],
            "material_source_qualification": "explicit declared scope; complete native text/vector coverage required per proposal",
            "material_source_selectors": ["resource", "representation"],
            "material_partial_discovery": {"mode": material_corpus.LEXICAL_MODE, "trigger": material_corpus.VECTOR_GAP},
            "coverage_reuse_complete": True,
            "coverage_reuse_from_work": {"sources": ["octopus"]},
            "coverage_requires_active_evidence": True,
            "coverage_requires_active_search_requests": True,
            "coverage_dispute": True,
            "registry_preflight": True,
            "material_result_evidence": True,
        }

