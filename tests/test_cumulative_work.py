from __future__ import annotations

import json
import time

import pytest
from fastapi.testclient import TestClient

from lattice.cumulative_work import CumulativeWorkRegistry
from lattice.cumulative_work_contracts import (
    WorkCandidateDispositionV1,
    WorkCheckpointV1,
    WorkClaimV1,
    WorkFinishV1,
    WorkProposalV1,
    WorkRelation,
    WorkReserveV1,
    WorkWaitV1,
)
from lattice.store import LatticeConflict, LatticeStore
from lattice.recovery_references import referenced_blob_digests
from lattice.security import ensure_cli_token
from lattice.server import create_app


def proposal(key: str, *, title: str = "Map cumulative agent research", subject: str = "agent research") -> WorkProposalV1:
    return WorkProposalV1(
        idempotency_key=key,
        title=title,
        objective="Find and retain prior work so a new agent extends it instead of repeating it.",
        utility={
            "domain": "research infrastructure",
            "operation": "prior-art synthesis",
            "subjects": [subject],
            "deliverables": ["auditable synthesis"],
            "scope": ["post-2022 agent systems"],
            "constraints": ["utility-level deduplication"],
            "acceptance_criteria": ["reusable retained result"],
            "freshness": "through 2026-10-27",
        },
        search_queries=["cumulative agent research shared corpus"],
        scope_refs=["test:research"],
        owning_task_ref="task:test",
        proposed_by="test-operator",
    )


def successful_search(results=None):
    def search(query: str, _top: int):
        rows = list(results or [])
        return {
            "query": query,
            "request": {"query": query},
            "request_sha256": "1" * 64,
            "http_status": 200,
            "response": {
                "schemaVersion": 2,
                "outcome": "success",
                "complete": True,
                "issues": [],
                "results": rows,
                "matched": len(rows),
                "offset": 0,
                "limit": 200,
                "coverage": {
                    "eligibleConversations": len(rows),
                    "matchedConversations": len(rows),
                    "returnedConversations": len(rows),
                    "legs": [{"path": "query", "op": "semantic", "matches": len(rows), "complete": True, "backend": "synthetic"}],
                },
            },
        }

    return search


def failed_search(query: str, _top: int):
    return {
        "query": query,
        "request": {"query": query},
        "request_sha256": "2" * 64,
        "http_status": 503,
        "response": {
            "schemaVersion": 2,
            "outcome": "failed",
            "complete": False,
            "issues": [{"code": "LEG_UNAVAILABLE", "affectsCompleteness": True, "reason": "synthetic outage"}],
            "results": [],
            "matched": 0,
            "offset": 0,
            "limit": 200,
            "coverage": {
                "eligibleConversations": 0,
                "matchedConversations": 0,
                "returnedConversations": 0,
                "legs": [{"path": "query", "op": "semantic", "matches": 0, "complete": False, "backend": "synthetic"}],
            },
        },
    }


def reserve_request(item: dict, *, relations: dict[str, WorkRelation] | None = None, owner: str = "agent:test") -> WorkReserveV1:
    relations = relations or {}
    dispositions = []
    for candidate in item["coverage_receipt"]["candidates"]:
        relation = relations.get(candidate["candidate_ref"], WorkRelation.distinct)
        dispositions.append(WorkCandidateDispositionV1(
            candidate_ref=candidate["candidate_ref"],
            relation=relation,
            basis="The observable deliverable or scope differs after inspecting the retained candidate.",
            remaining_utility="Produce the missing auditable synthesis." if relation == WorkRelation.extends else None,
        ))
    return WorkReserveV1(
        expected_revision=item["revision"],
        expected_coverage_sha256=item["coverage"]["sha256"],
        owner_ref=owner,
        dispositions=dispositions,
    )


def test_incomplete_corpus_is_failure_not_empty_success(lattice_env):
    registry = CumulativeWorkRegistry(lattice_env["store"], failed_search)
    item = registry.propose(proposal("incomplete-corpus"))

    assert item["coverage"]["complete"] is False
    assert item["coverage_receipt"]["corpus_complete"] is False
    assert item["coverage_receipt"]["candidates"] == []
    with pytest.raises(LatticeConflict, match="coverage is incomplete"):
        registry.reserve(item["work_id"], reserve_request(item))


def test_required_shared_corpus_cannot_be_disabled():
    value = proposal("required-corpus").model_dump(mode="json")
    value["corpus"]["required"] = False

    with pytest.raises(ValueError, match="Input should be True"):
        WorkProposalV1.model_validate(value)


def test_review_must_cover_every_corpus_candidate(lattice_env):
    registry = CumulativeWorkRegistry(lattice_env["store"], successful_search([{"id": "prior-1", "title": "Prior work"}]))
    item = registry.propose(proposal("candidate-coverage"))

    assert [candidate["candidate_ref"] for candidate in item["coverage_receipt"]["candidates"]] == ["octopus:conversation:prior-1"]
    request = reserve_request(item)
    request.dispositions.clear()  # deliberate false mutation: silently ignore a candidate
    with pytest.raises(LatticeConflict, match="exact receipt"):
        registry.reserve(item["work_id"], request)


def test_truncated_octopus_window_is_not_complete_coverage(lattice_env):
    def truncated(query: str, top: int):
        exchange = successful_search([{"id": "visible-prior"}])(query, top)
        exchange["response"]["matched"] = 2
        exchange["response"]["coverage"]["matchedConversations"] = 2
        exchange["response"]["coverage"]["eligibleConversations"] = 2
        return exchange

    registry = CumulativeWorkRegistry(lattice_env["store"], truncated)
    item = registry.propose(proposal("truncated-window"))

    assert item["coverage"]["complete"] is False
    assert any(issue["code"] == "RESULT_WINDOW_TRUNCATED" for issue in item["coverage"]["issues"])
    with pytest.raises(LatticeConflict, match="coverage is incomplete"):
        registry.reserve(item["work_id"], reserve_request(item))


def test_completeness_preserving_degradation_remains_admissible(lattice_env):
    def degraded(query: str, top: int):
        exchange = successful_search()(query, top)
        exchange["response"]["outcome"] = "degraded"
        exchange["response"]["issues"] = [{
            "code": "DATA_QUALITY",
            "affectsCompleteness": False,
            "reason": "an unrelated malformed field was decoded with replacement characters",
        }]
        return exchange

    registry = CumulativeWorkRegistry(lattice_env["store"], degraded)
    item = registry.propose(proposal("nonblocking-degradation"))

    assert item["coverage"]["complete"] is True
    assert registry.reserve(item["work_id"], reserve_request(item))["state"] == "active"


def test_malformed_octopus_success_cannot_masquerade_as_complete(lattice_env):
    def malformed(query: str, top: int):
        exchange = successful_search()(query, top)
        del exchange["response"]["coverage"]
        return exchange

    registry = CumulativeWorkRegistry(lattice_env["store"], malformed)
    item = registry.propose(proposal("malformed-success"))

    assert item["coverage"]["complete"] is False
    assert any(issue["code"] == "MALFORMED_RESPONSE" for issue in item["coverage"]["issues"])


def test_exact_intent_cannot_be_relabeled_distinct(lattice_env):
    registry = CumulativeWorkRegistry(lattice_env["store"], successful_search())
    first = registry.propose(proposal("same-intent-first"))
    first = registry.reserve(first["work_id"], reserve_request(first))
    second = registry.propose(proposal("same-intent-second"))
    exact = next(candidate for candidate in second["coverage_receipt"]["candidates"] if candidate.get("identity_match") == "exact-intent")

    with pytest.raises(LatticeConflict, match="explicit utility identity match"):
        registry.reserve(second["work_id"], reserve_request(second, relations={exact["candidate_ref"]: WorkRelation.distinct}))


def test_live_work_is_always_reviewed_even_when_words_do_not_overlap(lattice_env):
    registry = CumulativeWorkRegistry(lattice_env["store"], successful_search())
    first = registry.propose(proposal("live-candidate-first", title="Alpha", subject="one"))
    first = registry.reserve(first["work_id"], reserve_request(first))
    second_value = proposal("live-candidate-second", title="Zeta", subject="two")
    second_value.utility.domain = "unrelated vocabulary"
    second_value.utility.operation = "orthogonal phrasing"
    second_value.objective = "Use entirely disjoint terms while another work lease remains live."
    second_value.search_queries = ["unconnected phrase"]

    second = registry.propose(second_value)

    candidate = next(item for item in second["coverage_receipt"]["candidates"] if item["candidate_ref"] == f"work:{first['work_id']}")
    assert candidate["selection_reason"] == "live-work"


def test_unreserved_proposal_cannot_be_treated_as_satisfying_work(lattice_env):
    registry = CumulativeWorkRegistry(lattice_env["store"], successful_search())
    first = registry.propose(proposal("proposed-target-first"))
    second = registry.propose(proposal("proposed-target-second"))
    exact = next(candidate for candidate in second["coverage_receipt"]["candidates"] if candidate["candidate_ref"] == f"work:{first['work_id']}")

    with pytest.raises(LatticeConflict, match="is proposed and cannot satisfy"):
        registry.reserve(second["work_id"], reserve_request(second, relations={exact["candidate_ref"]: WorkRelation.satisfies}))


def test_satisfying_candidate_reuses_work_without_second_lease(lattice_env):
    registry = CumulativeWorkRegistry(lattice_env["store"], successful_search())
    first = registry.propose(proposal("reuse-first"))
    first = registry.reserve(first["work_id"], reserve_request(first))
    second = registry.propose(proposal("reuse-second"))
    exact = next(candidate for candidate in second["coverage_receipt"]["candidates"] if candidate.get("identity_match") == "exact-intent")

    second = registry.reserve(second["work_id"], reserve_request(second, relations={exact["candidate_ref"]: WorkRelation.satisfies}))

    assert second["reservation_outcome"] == "joined"
    assert second["state"] == "superseded"
    assert second["lease"] is None
    assert registry.get(first["work_id"])["lease_status"] == "active"


def test_new_prior_work_invalidates_a_reviewed_registry_snapshot(lattice_env):
    registry = CumulativeWorkRegistry(lattice_env["store"], successful_search())
    first = registry.propose(proposal("race-first", subject="shared study"))
    second = registry.propose(proposal("race-second", subject="unrelated seed"))
    second_before = registry.get(second["work_id"])
    # Deliberate race: another related proposal appears after the coverage receipt.
    registry.propose(proposal("race-third", subject="unrelated seed"))

    with pytest.raises(LatticeConflict, match="registry changed"):
        registry.reserve(second["work_id"], reserve_request(second_before))


def test_checkpoint_and_claim_survive_store_restart(lattice_env):
    registry = CumulativeWorkRegistry(lattice_env["store"], successful_search())
    item = registry.propose(proposal("restart-checkpoint"))
    item = registry.reserve(item["work_id"], reserve_request(item))
    item = registry.checkpoint(item["work_id"], WorkCheckpointV1(
        expected_revision=item["revision"],
        lease_id=item["lease"]["lease_id"],
        summary="First source family searched",
        content="Retained exact queries, results, exclusions, and the next source family.",
        completed=["source-family-1"],
        remaining=["source-family-2"],
        renew_lease_seconds=60,
    ))
    checkpoint_id = item["latest_checkpoint_block_id"]
    item = registry.wait(item["work_id"], WorkWaitV1(expected_revision=item["revision"], lease_id=item["lease"]["lease_id"], reason="operator pause"))

    reopened = CumulativeWorkRegistry(LatticeStore(lattice_env["config"]), successful_search())
    retained = reopened.get(item["work_id"])
    assert retained["state"] == "waiting"
    assert retained["latest_checkpoint_block_id"] == checkpoint_id
    claimed = reopened.claim(item["work_id"], WorkClaimV1(expected_revision=retained["revision"], owner_ref="replacement-agent", reason="resume from retained checkpoint"))
    assert claimed["state"] == "active"
    assert claimed["lease"]["owner_ref"] == "replacement-agent"


def test_expired_lease_cannot_write_but_can_be_claimed(lattice_env, monkeypatch):
    now = 1_000_000
    monkeypatch.setattr("lattice.cumulative_work.time.time", lambda: now)
    registry = CumulativeWorkRegistry(lattice_env["store"], successful_search())
    item = registry.propose(proposal("expired-lease"))
    item = registry.reserve(item["work_id"], reserve_request(item))
    monkeypatch.setattr("lattice.cumulative_work.time.time", lambda: now + 901)

    with pytest.raises(LatticeConflict, match="lease expired"):
        registry.checkpoint(item["work_id"], WorkCheckpointV1(
            expected_revision=item["revision"], lease_id=item["lease"]["lease_id"], summary="too late", content="must not land"
        ))
    claimed = registry.claim(item["work_id"], WorkClaimV1(expected_revision=item["revision"], owner_ref="replacement", reason="expired owner disappeared"))
    assert claimed["lease"]["lease_id"] != item["lease"]["lease_id"]


def test_negative_result_is_retained_and_found_as_prior_work(lattice_env):
    registry = CumulativeWorkRegistry(lattice_env["store"], successful_search())
    item = registry.propose(proposal("negative-result-first", subject="no viable agent framework"))
    item = registry.reserve(item["work_id"], reserve_request(item))
    item = registry.finish(item["work_id"], WorkFinishV1(
        expected_revision=item["revision"],
        lease_id=item["lease"]["lease_id"],
        outcome="completed",
        result_kind="negative-result",
        summary="No qualifying implementation exists under the declared constraints.",
        content="Queries and exclusion reasons establish a reusable negative result.",
        reusable_queries=["no viable agent framework"],
    ))
    assert item["state"] == "completed"
    assert item["result_block_id"]

    successor = registry.propose(proposal("negative-result-second", subject="no viable agent framework"))
    candidate = next(candidate for candidate in successor["coverage_receipt"]["candidates"] if candidate["candidate_ref"] == f"work:{item['work_id']}")
    assert candidate["state"] == "completed"
    assert candidate["result_block_id"] == item["result_block_id"]


def test_generations_are_immutable_and_supersession_is_explicit(lattice_env):
    registry = CumulativeWorkRegistry(lattice_env["store"], successful_search())
    item = registry.propose(proposal("immutable-generations"))
    work_id = item["work_id"]
    with lattice_env["store"]._connect() as conn:
        before = list(conn.execute("SELECT artifact_id,content_sha256 FROM artifacts WHERE artifact_kind='cumulative-work' ORDER BY created_at,artifact_id"))
    item = registry.reserve(work_id, reserve_request(item))
    with lattice_env["store"]._connect() as conn:
        after = list(conn.execute("SELECT artifact_id,content_sha256 FROM artifacts WHERE artifact_kind='cumulative-work' ORDER BY created_at,artifact_id"))
        supersedes = conn.execute("SELECT COUNT(*) FROM edges WHERE relation='supersedes' AND source_type='artifact' AND target_type='artifact'").fetchone()[0]

    assert len(after) == len(before) + 1
    assert {(row[0], row[1]) for row in before} <= {(row[0], row[1]) for row in after}
    assert supersedes >= 2  # proposal -> coverage -> reservation


def test_work_artifacts_and_receipts_enter_snapshot_blob_closure(lattice_env):
    registry = CumulativeWorkRegistry(lattice_env["store"], successful_search([{"id": "prior-corpus"}]))
    item = registry.propose(proposal("snapshot-closure"))
    with lattice_env["store"]._connect() as conn:
        refs = referenced_blob_digests(conn, lattice_env["config"].blobs)

    assert item["current_content_sha256"] in refs
    assert item["coverage"]["sha256"] in refs
    for event in item["timeline"]:
        assert event["content_sha256"] in refs


def test_authenticated_api_exposes_the_complete_lifecycle_surface(lattice_env, monkeypatch):
    monkeypatch.setattr("lattice.cumulative_work.OctopusCorpusSearch.__call__", lambda _self, query, _top: successful_search()(query, _top))
    token = ensure_cli_token(lattice_env["config"].operator_token)
    headers = {"Authorization": f"Bearer {token}", "Host": "127.0.0.1:9010"}
    app = create_app(lattice_env["config"])
    with TestClient(app, base_url="http://127.0.0.1:9010", headers=headers) as client:
        created = client.post("/api/v1/work/proposals", json=proposal("api-lifecycle").model_dump(mode="json"))
        assert created.status_code == 200, created.text
        item = created.json()
        assert item["coverage"]["complete"] is True
        assert client.get("/api/v1/work/status").status_code == 200
        listing = client.get("/api/v1/work", params={"scope_ref": "test:research"})
        assert listing.status_code == 200
        assert any(row["work_id"] == item["work_id"] for row in listing.json()["items"])
        reserved = client.post(
            f"/api/v1/work/{item['work_id']}/reserve",
            json=reserve_request(item).model_dump(mode="json"),
        )
        assert reserved.status_code == 200, reserved.text
        assert reserved.json()["state"] == "active"


@pytest.mark.parametrize("winner_index", [0, 1])
def test_identical_unreserved_contenders_elect_one_worker(lattice_env, winner_index):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    # Each registry owns its own Store and opens independent SQLite connections.
    registries = [CumulativeWorkRegistry(LatticeStore(lattice_env["config"]), successful_search()) for _ in range(2)]
    items = [registry.propose(proposal(f"contender-{index}")) for index, registry in enumerate(registries)]
    winner = registries[winner_index]
    items[winner_index] = winner.refresh(items[winner_index]["work_id"], expected_revision=items[winner_index]["revision"])
    gate = Barrier(2)

    def reserve(index):
        item = items[index]
        relations = {candidate["candidate_ref"]: WorkRelation.overlaps for candidate in item["coverage_receipt"]["candidates"]}
        gate.wait(timeout=5)
        try:
            return registries[index].reserve(item["work_id"], reserve_request(item, relations=relations))
        except LatticeConflict as error:
            return str(error)

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(executor.map(reserve, range(2)))
    elected = results[winner_index]
    assert isinstance(elected, dict), elected
    assert elected["reservation_outcome"] == "reserved"
    assert elected["result_block_id"] is None
    assert "registry changed" in results[1 - winner_index]
    assert sum(item["state"] == "active" for item in (registry.get(item["work_id"]) for registry, item in zip(registries, items))) == 1

    loser = registries[1 - winner_index]
    old = items[1 - winner_index]
    refreshed = loser.refresh(old["work_id"], expected_revision=old["revision"])
    joined = loser.reserve(refreshed["work_id"], reserve_request(refreshed, relations={f"work:{elected['work_id']}": WorkRelation.satisfies}))
    assert joined["reservation_outcome"] == "joined"
    assert joined["lease"] is None
    assert joined["result_block_id"] is None
    assert winner.get(elected["work_id"])["lease"]["lease_id"] == elected["lease"]["lease_id"]


@pytest.mark.parametrize("query_counts,expected_count", [([500, 499], 1000), ([600, 600], 1201)])
def test_aggregate_adjudication_capacity_retains_all_candidates(lattice_env, query_counts, expected_count):
    registry = CumulativeWorkRegistry(lattice_env["store"], successful_search())
    registry.propose(proposal("aggregate-local", subject="different local utility"))

    def search(query, top):
        index = int(query[-1])
        rows = [{"id": f"query-{index}-conversation-{number}"} for number in range(query_counts[index])]
        exchange = successful_search(rows)(query, top)
        exchange["response"]["limit"] = top
        return exchange

    registry.corpus_search = search
    value = proposal("aggregate-capacity")
    value.search_queries = ["query-0", "query-1"]
    value.corpus.max_results_per_query = 1000
    item = registry.propose(value)
    receipt = item["coverage_receipt"]
    assert receipt["registry_complete"] and receipt["corpus_complete"]
    assert len(receipt["candidates"]) == item["coverage"]["candidate_count"] == expected_count
    assert len({candidate["candidate_ref"] for candidate in receipt["candidates"]}) == expected_count
    if expected_count <= 1000:
        assert item["coverage"]["complete"]
        assert registry.reserve(item["work_id"], reserve_request(item))["state"] == "active"
    else:
        assert item["coverage"]["complete"] is False
        issue = next(issue for issue in item["coverage"]["issues"] if issue["code"] == "ADJUDICATION_CAPACITY_EXCEEDED")
        assert issue["affectsCompleteness"] is True
        assert "1201" in issue["reason"] and "1000" in issue["reason"] and "refine" in issue["reason"]
        # Even a request truncated to the supported bound must not be admitted.
        request = WorkReserveV1(expected_revision=item["revision"], expected_coverage_sha256=item["coverage"]["sha256"], owner_ref="capacity-test")
        with pytest.raises(LatticeConflict, match="coverage is incomplete.*refine"):
            registry.reserve(item["work_id"], request)


def test_collection_age_includes_later_query_delay(lattice_env, monkeypatch):
    clock = [1_000_000]
    monkeypatch.setattr("lattice.cumulative_work.time.time", lambda: clock[0])
    observations = []

    def search(query, top):
        observations.append(clock[0])
        if len(observations) == 2:
            clock[0] += 61
        return successful_search()(query, top)

    registry = CumulativeWorkRegistry(lattice_env["store"], search)
    value = proposal("slow-collection")
    value.search_queries = ["early evidence", "slow later evidence"]
    value.corpus.max_coverage_age_seconds = 60
    item = registry.propose(value)
    assert observations == [1_000_000, 1_000_000]
    with pytest.raises(LatticeConflict, match="coverage is stale"):
        registry.reserve(item["work_id"], reserve_request(item))
    assert item["coverage_receipt"]["collection_started_epoch"] == 1_000_000
    assert item["coverage_receipt"]["generated_epoch"] == 1_000_061
    assert item["coverage"]["collection_started_epoch"] == 1_000_000


def test_work_client_waits_for_sequential_queries(monkeypatch):
    from lattice.client import LatticeClient

    calls = []

    def request(_self, method, path, payload=None, *, timeout=35.0):
        calls.append((method, path, timeout))
        return {}

    monkeypatch.setattr(LatticeClient, "_request", request)
    client = LatticeClient("http://unused", "synthetic-token", "unused")
    value = proposal("client-query-budget")
    value.search_queries = ["first query", "second query"]
    client.work_propose(value)
    client.work_action("work_example", "refresh", {"expected_revision": 2})
    client.work_action("work_example", "reserve", {})
    assert calls[0][2] >= 2 * 120 + 35
    assert calls[1][2] >= 20 * 120 + 35
    assert calls[2][2] == 35.0


def test_lost_proposal_response_names_exact_inspection_and_retry(lattice_env, monkeypatch):
    from lattice.client import LatticeClient, LatticeClientError

    registry = CumulativeWorkRegistry(lattice_env["store"], successful_search())
    committed = []

    def request(_self, method, path, payload=None, **kwargs):
        committed.append(registry.propose(WorkProposalV1.model_validate(payload)))
        raise LatticeClientError("Lattice request failed: synthetic response lost after commit")

    monkeypatch.setattr(LatticeClient, "_request", request)
    client = LatticeClient("http://unused", "synthetic-token", "unused")
    value = proposal("lost-response-recovery")
    with pytest.raises(LatticeClientError) as error:
        client.work_propose(value)
    retained = committed[0]
    assert f"lattice work show {retained['work_id']} --json" in str(error.value)
    assert "same" in str(error.value) and "idempotency" in str(error.value)
    retry = registry.propose(value)
    assert retry["current_artifact_id"] == retained["current_artifact_id"]
    assert len(registry.list()["items"]) == 1


@pytest.mark.parametrize("kind", ["different-intent", "stable-key", "active-exact"])
def test_contender_exception_does_not_admit_other_overlaps(lattice_env, kind):
    registry = CumulativeWorkRegistry(lattice_env["store"], successful_search())
    first_value = proposal("overlap-boundary-first")
    second_value = proposal("overlap-boundary-second")
    if kind != "active-exact":
        second_value.objective = "Produce a different synthesis with a partially shared utility."
    if kind == "stable-key":
        first_value.utility.stable_key = second_value.utility.stable_key = "shared-stable-key"
    first = registry.propose(first_value)
    if kind == "active-exact":
        first = registry.reserve(first["work_id"], reserve_request(first))
    second = registry.propose(second_value)
    blocked = registry.reserve(second["work_id"], reserve_request(second, relations={f"work:{first['work_id']}": WorkRelation.overlaps}))
    assert blocked["reservation_outcome"] == "blocked"
    assert blocked["state"] == "proposed"
    assert blocked["lease"] is None


def test_legacy_coverage_is_readable_but_requires_refresh(lattice_env):
    from copy import deepcopy
    from lattice.canonical import canonical_bytes

    registry = CumulativeWorkRegistry(lattice_env["store"], successful_search())
    item = registry.propose(proposal("legacy-coverage-compatibility"))
    # Plant the predecessor's actual receipt shape, with valid CAS/ledger binding.
    legacy = deepcopy(item["coverage_receipt"])
    legacy["contract_version"] = "CumulativeWorkCoverage/1.0"
    legacy["generated_object"]["schema"]["version"] = 1
    del legacy["collection_started_epoch"]
    with lattice_env["store"].transaction() as conn:
        current = registry._current_in_transaction(conn, item["work_id"])
        block = registry._block(conn, semantic_type="cumulative-work-coverage", content=canonical_bytes(legacy), evidence_level="synthetic-predecessor-receipt")
        body = deepcopy(current["document"])
        body.pop("generated_object")
        body["revision"] += 1
        body["coverage"].update(block_id=block["block_id"], sha256=block["sha256"])
        del body["coverage"]["collection_started_epoch"]
        registry._publish(conn, body=body, action="coverage-refreshed", sources=[registry._block_source(block)], predecessor=current)
    retained = registry.get(item["work_id"])
    assert retained["coverage_receipt"]["contract_version"] == "CumulativeWorkCoverage/1.0"
    with pytest.raises(LatticeConflict, match="legacy coverage.*refresh"):
        registry.reserve(retained["work_id"], reserve_request(retained))
    refreshed = registry.refresh(retained["work_id"], expected_revision=retained["revision"])
    assert registry.reserve(refreshed["work_id"], reserve_request(refreshed))["state"] == "active"


def test_lost_reservation_response_requires_revision_inspection(lattice_env, monkeypatch):
    from lattice.client import LatticeClient, LatticeClientError

    registry = CumulativeWorkRegistry(lattice_env["store"], successful_search())
    item = registry.propose(proposal("lost-reservation-recovery"))
    request_value = reserve_request(item)

    def request(_self, method, path, payload=None, **kwargs):
        registry.reserve(item["work_id"], WorkReserveV1.model_validate(payload))
        raise LatticeClientError("synthetic reservation response lost after commit")

    monkeypatch.setattr(LatticeClient, "_request", request)
    client = LatticeClient("http://unused", "synthetic-token", "unused")
    with pytest.raises(LatticeClientError) as error:
        client.work_action(item["work_id"], "reserve", request_value)
    assert f"lattice work show {item['work_id']} --json" in str(error.value)
    assert "revision/timeline" in str(error.value)
    retained = registry.get(item["work_id"])
    assert retained["revision"] == item["revision"] + 1
    assert retained["state"] == "active"
    with pytest.raises(LatticeConflict, match="only proposed"):
        registry.reserve(item["work_id"], request_value)
    assert registry.get(item["work_id"])["lease"]["lease_id"] == retained["lease"]["lease_id"]


@pytest.mark.parametrize("action", ["propose", "reserve"])
def test_truncated_http_response_after_commit_preserves_recovery(lattice_env, monkeypatch, action):
    import http.client
    import io

    from lattice.client import LatticeClient, LatticeClientError

    registry = CumulativeWorkRegistry(lattice_env["store"], successful_search())
    value = proposal(f"truncated-http-{action}")
    initial = registry.propose(value) if action == "reserve" else None
    committed = []
    partial = b'{"work_id":'
    missing_bytes = 100

    class TruncatedSocket:
        def makefile(self, mode):
            assert mode == "rb"
            return io.BytesIO(
                b"HTTP/1.1 200 OK\r\nContent-Length: "
                + str(len(partial) + missing_bytes).encode("ascii")
                + b"\r\nContent-Type: application/json\r\n\r\n" + partial
            )

    def urlopen(request, *, timeout):
        assert request.get_method() == "POST"
        payload = json.loads(request.data)
        if action == "propose":
            assert request.full_url.endswith("/api/v1/work/proposals")
            committed.append(registry.propose(WorkProposalV1.model_validate(payload)))
        else:
            assert request.full_url.endswith(f"/api/v1/work/{initial['work_id']}/reserve")
            committed.append(registry.reserve(initial["work_id"], WorkReserveV1.model_validate(payload)))
        # Use the real HTTP reader so EOF raises IncompleteRead after the commit.
        response = http.client.HTTPResponse(TruncatedSocket())
        response.begin()
        return response

    monkeypatch.setattr("lattice.client.urllib.request.urlopen", urlopen)
    client = LatticeClient("http://unused", "synthetic-token", "unused")
    with pytest.raises(LatticeClientError) as error:
        if action == "propose":
            client.work_propose(value)
        else:
            client.work_action(initial["work_id"], "reserve", reserve_request(initial))

    assert len(committed) == 1  # An unknown outcome must never trigger automatic replay.
    transport_error = error.value.__cause__
    assert isinstance(transport_error, LatticeClientError)
    cause = transport_error.__cause__
    assert isinstance(cause, http.client.IncompleteRead)
    assert cause.partial == partial
    assert cause.expected == missing_bytes
    assert "IncompleteRead" in str(error.value)
    item = committed[0]
    assert f"lattice work show {item['work_id']} --json" in str(error.value)
    assert "outcome may be unknown" in str(error.value)
    if action == "propose":
        assert "same proposal and idempotency key" in str(error.value)
    else:
        assert "revision/timeline before any retry" in str(error.value)

    reopened = CumulativeWorkRegistry(LatticeStore(lattice_env["config"]), successful_search())
    retained = reopened.get(item["work_id"])
    assert retained["current_artifact_id"] == item["current_artifact_id"]
    assert retained["revision"] == item["revision"]
    assert retained["lease"] == item["lease"]
    assert retained["state"] == ("proposed" if action == "propose" else "active")
    assert len(reopened.list()["items"]) == 1
    if action == "reserve":
        assert retained["revision"] == initial["revision"] + 1

