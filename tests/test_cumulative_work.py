from __future__ import annotations

import json
import sqlite3
import time
from contextlib import closing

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
                "evaluation": {"contractVersion": 1, "complete": True, "selectionBounded": True, "pageComplete": True},
                "issues": [],
                "results": rows,
                "matched": len(rows),
                "offset": 0,
                "limit": 1000,
                "coverage": {
                    "eligibleConversations": len(rows),
                    "matchedConversations": len(rows),
                    "returnedConversations": len(rows),
                    "legs": [
                        {"path": "query.should[0]", "op": "text", "matches": len(rows), "complete": True, "backend": "synthetic"},
                        {"path": "query.should[1]", "op": "semantic", "matches": len(rows), "complete": True, "backend": "synthetic"},
                    ],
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


@pytest.mark.parametrize(("disputed_part", "legacy"), [("response", False), ("request", False), ("request", True)])
def test_disputed_search_cannot_authorize_reservation(lattice_env, monkeypatch, disputed_part, legacy):
    from lattice.canonical import canonical_bytes, sha256_bytes
    from lattice.contracts import BlockStatus

    requests = []

    def search(query, top):
        requests.append(query)
        request = {"query": query, "proposal_max_results_per_query": top}
        result = successful_search([{"id": query, "title": query}])(query, top)
        return {**result, "request": request, "request_sha256": sha256_bytes(canonical_bytes(request))}

    store = lattice_env["store"]
    registry = CumulativeWorkRegistry(store, search)
    value = proposal("disputed-reservation-evidence")
    value.search_queries = ["retained result", "challenged result"]
    with monkeypatch.context() as fixture:
        if legacy:
            publish_block = registry._block

            def legacy_receipt(connection, **options):
                if options["semantic_type"] == "cumulative-work-coverage":
                    content = json.loads(options["content"])
                    content.pop("search_request_blocks", None)
                    options["content"] = canonical_bytes(content)
                return publish_block(connection, **options)

            fixture.setattr(registry, "_block", legacy_receipt)
        item = registry.propose(value)
    assert ("search_request_blocks" in item["coverage_receipt"]) is not legacy
    _, accepted, disputed = item["coverage_receipt"]["generated_object"]["sources"]
    block_id = disputed["ref"].removeprefix("lattice:block/")
    if disputed_part == "request":
        reply = json.loads(store.blobs.get(disputed["sha256"]))
        block_id = reply["observation"]["intent_block"]["block_id"]
    with monkeypatch.context() as timing:
        if legacy:
            transaction = store.transaction

            def dispute_at_writer_boundary():
                timing.setattr(store, "transaction", transaction)
                store.set_block_status(block_id, BlockStatus.disputed)
                return transaction()

            timing.setattr(store, "transaction", dispute_at_writer_boundary)
        else:
            store.set_block_status(block_id, BlockStatus.disputed)
        with pytest.raises(LatticeConflict, match="coverage evidence.*refresh"):
            registry.reserve(item["work_id"], reserve_request(item))
    assert registry.get(item["work_id"])["revision"] == item["revision"]
    assert requests == value.search_queries

    successor = registry.refresh(item["work_id"], expected_revision=item["revision"], reuse_completed=True)
    assert successor["coverage_receipt"]["reused_observations"] == [
        {"block_id": accepted["ref"].removeprefix("lattice:block/"), "sha256": accepted["sha256"]},
    ]
    assert requests == [*value.search_queries, "challenged result"]
    assert registry.reserve(item["work_id"], reserve_request(successor))["state"] == "active"


@pytest.mark.parametrize("disputed_part", ["response", "request"])
def test_operator_disputes_exact_coverage_then_reuses_only_unaffected_search(
    lattice_env, tmp_path, monkeypatch, capsys, disputed_part,
):
    from argparse import ArgumentParser

    from lattice.canonical import canonical_bytes, sha256_bytes
    from lattice.client import LatticeClient
    from lattice.cumulative_work import OctopusCorpusSearch
    from lattice.cumulative_work_cli import add_parser

    dispatched = []

    def search(_self, query, top):
        request = OctopusCorpusSearch.request_for(query, top)
        dispatched.append(request)
        return {**successful_search([{"conversation_id": query}])(query, top),
                "request": request, "request_sha256": sha256_bytes(canonical_bytes(request))}

    monkeypatch.setattr(OctopusCorpusSearch, "__call__", search)
    token = ensure_cli_token(lattice_env["config"].operator_token)
    headers = {"Authorization": f"Bearer {token}", "Host": "127.0.0.1:9010"}
    app = create_app(lattice_env["config"])
    store = lattice_env["store"]
    value = proposal("operator-coverage-dispute")
    value.search_queries = ["still useful", "challenged provenance"]
    cli = ArgumentParser()
    add_parser(cli.add_subparsers(dest="command", required=True))

    with TestClient(app, base_url="http://127.0.0.1:9010", headers=headers) as http:
        assert http.get('/api/v1/work/status').json()['coverage_dispute'] is True
        created = http.post('/api/v1/work/proposals', json=value.model_dump(mode='json')).json()
        work_path = '/api/v1/work/' + created['work_id']
        result = created['coverage_receipt']
        _, good, challenged = result['generated_object']['sources']
        kept = {'block_id': good['ref'].split('/')[-1], 'sha256': good['sha256']}
        target = ({'block_id': challenged['ref'].split('/')[-1], 'sha256': challenged['sha256']}
                  if disputed_part == 'response' else result['search_request_blocks'][1])
        request = {'expected_revision': created['revision'], 'expected_coverage_sha256': created['coverage']['sha256'],
                   'block_id': target['block_id'], 'block_sha256': target['sha256'], 'reason': 'Check the claimed source again.'}
        foreign_registry_snapshot = result['generated_object']['sources'][0]
        other = proposal('other-operator-coverage-dispute')
        other.search_queries = ['unrelated search']
        other_result = http.post('/api/v1/work/proposals', json=other.model_dump(mode='json')).json()
        other_response = other_result['coverage_receipt']['generated_object']['sources'][1]
        before_dispatches = list(dispatched)
        route = work_path + '/dispute-coverage'
        for bad in ({'expected_revision': 1}, {'expected_coverage_sha256': 'a' * 64}, {'block_sha256': 'c' * 64},
                    {'block_id': foreign_registry_snapshot['ref'].split('/')[-1], 'block_sha256': foreign_registry_snapshot['sha256']},
                    {'block_id': other_response['ref'].split('/')[-1], 'block_sha256': other_response['sha256']}):
            assert http.post(route, json={**request, **bad}).status_code == 409
        assert store.get_block(target['block_id'], include_content=False)['status'] == 'active'
        assert dispatched == before_dispatches

        def local_request(_self, method, path, payload=None, **_kwargs):
            response = http.request(method, path, json=payload)
            assert response.status_code == 200, response.text
            return response.json()

        monkeypatch.setattr(LatticeClient, 'from_environment', lambda: LatticeClient('http://127.0.0.1:9010', token, '127.0.0.1:9010'))
        monkeypatch.setattr(LatticeClient, '_request', local_request)

        def run(action, payload):
            packet = tmp_path / f'{action}.json'
            packet.write_text(json.dumps(payload))
            parsed = cli.parse_args(['work', action, created['work_id'], '--request', str(packet), '--json'])
            assert parsed.handler(parsed) == 0
            return json.loads(capsys.readouterr().out)

        disputed = run('dispute-coverage', request)
        assert disputed['coverage_receipt'] == result and disputed['coverage']['complete'] is False
        assert disputed['revision'] == created['revision'] + 1 and disputed['lease'] is None
        assert run('dispute-coverage', request) == disputed
        assert dispatched == before_dispatches
        block = store.get_block(target['block_id'], include_content=False)
        assert (block['status'], block['status_revision'], block['content_sha256']) == ('disputed', 2, target['sha256'])
        database = lattice_env['config'].database.as_uri()
        with closing(sqlite3.connect(database + '?mode=ro', uri=True)) as native:
            event_type, payload = native.execute('SELECT event_type,payload_json FROM events WHERE event_id=?',
                (disputed['coverage_dispute']['status_event_id'],)).fetchone()
        assert event_type == 'context-block.status' and json.loads(payload)['reason'] == request['reason']
        assert http.post(work_path + '/reserve', json=reserve_request(disputed).model_dump(mode='json')).status_code == 409

        fresh = run('refresh', {'expected_revision': disputed['revision'], 'reuse_completed': True})
        assert dispatched == [*before_dispatches, before_dispatches[1]]
        assert fresh['coverage_receipt']['reused_observations'] == [kept]
        assert fresh['coverage']['complete'] is True
        assert 'coverage_dispute' not in fresh and fresh['timeline'][-2]['action'] == 'coverage-disputed'


def test_operator_dispute_rolls_back_native_status_if_work_publication_fails(lattice_env, monkeypatch):
    from lattice.cumulative_work_contracts import WorkDisputeCoverageV1

    store = lattice_env['store']
    registry = CumulativeWorkRegistry(store, successful_search())
    work = registry.propose(proposal('atomic-operator-dispute'))
    target = work['coverage_receipt']['search_request_blocks'][0]
    request = WorkDisputeCoverageV1(expected_revision=work['revision'], expected_coverage_sha256=work['coverage']['sha256'],
                                    block_id=target['block_id'], block_sha256=target['sha256'], reason='Review the saved request.')

    def fail_publication(*args, **kwargs):
        raise RuntimeError('planted work publication failure')

    monkeypatch.setattr(registry, '_publish', fail_publication)
    with pytest.raises(RuntimeError, match='planted work publication failure'):
        registry.dispute_coverage(work['work_id'], request)
    assert store.get_block(target['block_id'], include_content=False)['status'] == 'active'
    assert registry.get(work['work_id']) == work


@pytest.mark.parametrize("disputed_part", ["response", "request"])
def test_dispute_while_collecting_cannot_publish_complete_coverage(lattice_env, monkeypatch, disputed_part):
    from lattice.contracts import BlockStatus

    store = lattice_env["store"]
    registry = CumulativeWorkRegistry(store, successful_search())
    value = proposal("dispute-at-coverage-publication")
    accepted = registry.propose(value)
    observe = registry._observe_search

    def dispute_at_delivery(*args, **kwargs):
        response = observe(*args, **kwargs)
        block = response[1] if disputed_part == "response" else response[0]["observation"]["intent_block"]
        store.set_block_status(block["block_id"], BlockStatus.disputed)
        return response

    monkeypatch.setattr(registry, "_observe_search", dispute_at_delivery)
    with pytest.raises(LatticeConflict, match="coverage evidence.*refresh"):
        registry.refresh(accepted["work_id"], expected_revision=accepted["revision"])
    current = registry.get(accepted["work_id"])
    assert current["revision"] == accepted["revision"]
    assert current["coverage"] == accepted["coverage"]
    monkeypatch.setattr(registry, "_observe_search", observe)
    successor = registry.refresh(accepted["work_id"], expected_revision=accepted["revision"])
    assert successor["coverage_receipt"]["complete"] is True


def test_legacy_coverage_with_embedded_request_remains_reservable(lattice_env, monkeypatch):
    from lattice.canonical import canonical_bytes

    registry = CumulativeWorkRegistry(lattice_env["store"], successful_search())
    publish_block = registry._block

    def embedded_request_receipt(connection, **options):
        remove = {"cumulative-work-coverage": "search_request_blocks",
                  "cumulative-work-corpus-search": "observation"}
        name = remove.get(options["semantic_type"])
        if name:
            content = json.loads(options["content"])
            content.pop(name)
            options["content"] = canonical_bytes(content)
        return publish_block(connection, **options)

    monkeypatch.setattr(registry, "_block", embedded_request_receipt)
    item = registry.propose(proposal("legacy-embedded-request"))
    assert "search_request_blocks" not in item["coverage_receipt"]
    assert registry.reserve(item["work_id"], reserve_request(item))["state"] == "active"


def test_truncated_octopus_window_is_not_complete_coverage(lattice_env):
    def truncated(query: str, top: int):
        exchange = successful_search([{"id": "visible-prior"}])(query, top)
        exchange["response"]["matched"] = 2
        exchange["response"]["coverage"]["matchedConversations"] = 2
        exchange["response"]["coverage"]["eligibleConversations"] = 2
        exchange["response"]["evaluation"]["pageComplete"] = False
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


@pytest.mark.parametrize('match', ['exact-intent', 'stable-key'])
@pytest.mark.parametrize('relation', [WorkRelation.distinct, WorkRelation.contradicts, WorkRelation.extends])
def test_matching_utility_cannot_be_relabeled_to_get_another_lease(lattice_env, match, relation):
    registry = CumulativeWorkRegistry(lattice_env["store"], successful_search())
    first_value = proposal("same-intent-first")
    second_value = proposal("same-intent-second")
    second_value.title = "Rephrased request for cumulative research"
    second_value.search_queries = ["Reuse investigations across independent agents"]
    if match == 'stable-key':
        first_value.utility.stable_key = second_value.utility.stable_key = 'cumulative-research:shared-purpose'
        second_value.objective = "Retrieve reusable research material and finish the selected inquiry."
    first = registry.propose(first_value)
    first = registry.reserve(first["work_id"], reserve_request(first))
    second = registry.propose(second_value)
    prior = next(candidate for candidate in second["coverage_receipt"]["candidates"]
                 if candidate['candidate_ref'] == f"work:{first['work_id']}")
    assert prior['identity_match'] == match

    with pytest.raises(LatticeConflict, match="explicit utility identity match"):
        registry.reserve(second["work_id"], reserve_request(second, relations={prior['candidate_ref']: relation}))

    fresh = CumulativeWorkRegistry(LatticeStore(lattice_env['config']), successful_search())
    assert fresh.get(first['work_id'])['lease'] == first['lease']
    after = fresh.get(second['work_id'])
    assert after['state'] == 'proposed' and after['lease'] is None
    assert after['revision'] == second['revision']


def test_substantively_changed_utility_can_retain_contradiction(lattice_env):
    registry = CumulativeWorkRegistry(lattice_env['store'], successful_search())
    earlier = registry.propose(proposal('inventory-origin'))
    earlier = registry.reserve(earlier['work_id'], reserve_request(earlier))
    target = f"work:{earlier['work_id']}"
    follow_up = proposal('inventory-contradiction')
    follow_up.utility.acceptance_criteria.append('Falsify the earlier inventory using contrary archive evidence.')
    pending = registry.propose(follow_up)
    prior = next(row for row in pending['coverage_receipt']['candidates'] if row['candidate_ref'] == target)
    assert prior['identity_match'] is None
    reserved = registry.reserve(pending['work_id'], reserve_request(pending, relations={target: WorkRelation.contradicts}))
    assert reserved['reservation_outcome'] == 'reserved'

    database = lattice_env['config'].database.as_uri()
    with closing(sqlite3.connect(database + '?mode=ro', uri=True)) as conn:
        rows = conn.execute("SELECT target_id,target_revision FROM edges WHERE source_id=? AND relation='contradicts'",
                            (reserved['work_id'],)).fetchall()
    assert [tuple(row) for row in rows] == [(target, prior['candidate_sha256'])]


def test_failed_exact_work_can_continue_with_explicit_remaining_utility(lattice_env):
    registry = CumulativeWorkRegistry(lattice_env["store"], successful_search())
    first = registry.propose(proposal("failed-inventory"))
    first = registry.reserve(first["work_id"], reserve_request(first))
    first = registry.checkpoint(first["work_id"], WorkCheckpointV1(
        expected_revision=first["revision"], lease_id=first["lease"]["lease_id"],
        summary="The original source census is complete.", content="Reuse the sealed roster from the first source.",
        completed=["source census"], remaining=["review the one missing source"],
    ))
    failed = registry.finish(first["work_id"], WorkFinishV1(
        expected_revision=first["revision"], lease_id=first["lease"]["lease_id"], outcome="failed",
        result_kind="failure", summary="The second source read failed.", content="The original source census survives.",
    ))
    target = f"work:{failed['work_id']}"
    retry = registry.propose(proposal("continue-failed-inventory"))
    prior = next(row for row in retry["coverage_receipt"]["candidates"] if row["candidate_ref"] == target)
    assert prior["identity_match"] == "exact-intent"
    assert prior["latest_checkpoint_block_id"] == failed["latest_checkpoint_block_id"]

    with pytest.raises(LatticeConflict, match="is failed and cannot satisfy"):
        registry.reserve(retry["work_id"], reserve_request(retry, relations={target: WorkRelation.satisfies}))
    extension = reserve_request(retry, relations={target: WorkRelation.extends})
    extension.dispositions[0].remaining_utility = "Review the one missing source using the retained census."
    continued = registry.reserve(retry["work_id"], extension)
    assert continued["reservation_outcome"] == "reserved"

    fresh = CumulativeWorkRegistry(LatticeStore(lattice_env["config"]), successful_search())
    original = fresh.get(failed["work_id"])
    assert original["state"] == "failed" and original["lease"] is None
    assert original["current_artifact_id"] == failed["current_artifact_id"]
    assert original["result_block_id"] == failed["result_block_id"]
    with closing(sqlite3.connect(lattice_env["config"].database.as_uri() + "?mode=ro", uri=True)) as conn:
        edge = conn.execute("SELECT target_revision,metadata_json FROM edges WHERE source_id=? AND relation='extends'",
                            (continued["work_id"],)).fetchone()
    assert edge[0] == failed["current_content_sha256"]
    assert json.loads(edge[1])["remaining_utility"] == extension.dispositions[0].remaining_utility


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


def test_normal_result_command_follows_join_then_reuse_through_native_reads(lattice_env, monkeypatch, capsys):
    from lattice.cli import main
    from lattice.client import LatticeClient

    registry = CumulativeWorkRegistry(lattice_env["store"], successful_search())
    origin = registry.propose(proposal("result-origin"))
    origin = registry.reserve(origin["work_id"], reserve_request(origin))
    ref = f"work:{origin['work_id']}"
    joined = registry.propose(proposal("result-joined", subject="agent research evidence"))
    joined = registry.reserve(joined["work_id"], reserve_request(joined, relations={ref: WorkRelation.satisfies}))
    token = ensure_cli_token(lattice_env["config"].operator_token)
    headers = {"Authorization": f"Bearer {token}", "Host": "127.0.0.1:9010"}
    reads = []

    with TestClient(create_app(lattice_env["config"]), base_url="http://127.0.0.1:9010", headers=headers) as http:
        client = LatticeClient("http://127.0.0.1:9010", token, "127.0.0.1:9010")

        def only_existing_authority(*, provision_token):
            assert provision_token is False
            return client

        def request(_self, method, path, **_options):
            assert method == "GET"
            reads.append(path)
            response = http.get(path)
            assert response.status_code == 200, response.text
            return response.json()

        payload_fault = False

        def blob_bytes(_self, path, **_options):
            reads.append(path)
            response = http.get(path)
            assert response.status_code == 200, response.text
            return response.content + (b" " if payload_fault else b"")

        monkeypatch.setattr(LatticeClient, "from_environment", staticmethod(only_existing_authority))
        monkeypatch.setattr(LatticeClient, "_request", request)
        monkeypatch.setattr(LatticeClient, "_request_bytes", blob_bytes)

        def read(item):
            with pytest.raises(SystemExit) as exit_code:
                main(["work", "result", item["work_id"], "--json"])
            assert exit_code.value.code == 0
            observed = capsys.readouterr()
            assert not observed.err
            return json.loads(observed.out)

        pending = read(joined)
        assert pending["state"] == "no-retained-result" and pending["work_state"] == "active"
        assert [hop["work_id"] for hop in pending["path"]] == [joined["work_id"], origin["work_id"]]
        assert len(reads) == 2 and all(path.startswith("/api/v1/work/") for path in reads)

        finished = registry.finish(origin["work_id"], WorkFinishV1(expected_revision=origin["revision"],
            lease_id=origin["lease"]["lease_id"], outcome="completed", result_kind="negative-result",
            summary="No match within the scope.", content="These searched sources yielded no match.",
            evidence_refs=["octopus:material:later-source"]))
        reuse = registry.propose(proposal("result-reused"))
        reuse = registry.reserve(reuse["work_id"], reserve_request(reuse, relations={ref: WorkRelation.satisfies}))
        assert reuse["state"] == "completed"
        before = registry.list()
        joined_result = read(joined)
        reused_result = read(reuse)
        assert joined_result["result"] == reused_result["result"] == read(finished)["result"]
        assert reused_result["result"]["work_id"] == origin["work_id"]
        assert reused_result["result"]["result_kind"] == "negative-result"
        assert reused_result["material_evidence"] == [{"ref": "octopus:material:later-source",
            "version_id": "later-source", "binding": "not-in-original-coverage"}]
        assert reused_result["result_source"]["block_id"] == finished["result_block_id"]
        assert registry.list() == before

        payload_fault = True
        with pytest.raises(SystemExit) as exit_code:
            main(["work", "result", reuse["work_id"], "--json"])
        assert exit_code.value.code == 1
        assert "bytes disagree" in capsys.readouterr().err


def test_result_reader_refuses_generation_substitution_and_retains_multiple_choices(lattice_env):
    from lattice.cumulative_work_result import read_result

    registry = CumulativeWorkRegistry(lattice_env["store"], successful_search())

    def finished(key, subject):
        item = registry.propose(proposal(key, subject=subject))
        item = registry.reserve(item["work_id"], reserve_request(item))
        return registry.finish(item["work_id"], WorkFinishV1(expected_revision=item["revision"],
            lease_id=item["lease"]["lease_id"], outcome="completed", result_kind="result",
            summary="One result", content=subject))

    origin = finished("qualified-result-a", "agent research")
    ref = f"work:{origin['work_id']}"
    single = registry.propose(proposal("qualified-result-reuse"))
    single = registry.reserve(single["work_id"], reserve_request(single, relations={ref: WorkRelation.satisfies}))

    class SubstitutedTarget:
        def work_get(self, work_id):
            item = registry.get(work_id)
            if work_id == origin["work_id"]:
                item["current_content_sha256"] = "0" * 64
            return item

        def blob(self, _digest):
            pytest.fail("substituted generation reached blob read")

    with pytest.raises(ValueError, match="reviewed generation"):
        read_result(SubstitutedTarget(), single["work_id"])

    second = finished("qualified-result-b", "independent field survey")
    draft = registry.propose(proposal("qualified-result-two-candidates", subject="joint synthesis"))
    targets = {ref, f"work:{second['work_id']}"}
    observed = {row["candidate_ref"] for row in draft["coverage_receipt"]["candidates"]}
    assert targets <= observed
    both = registry.reserve(draft["work_id"], reserve_request(draft, relations={ref: WorkRelation.satisfies for ref in targets}))
    class MultipleCandidates:
        def work_get(self, work_id):
            assert work_id == both["work_id"], "reader selected among multiple reviewed candidates"
            return registry.get(work_id)

    report = read_result(MultipleCandidates(), both["work_id"])
    assert report["state"] == "retained-references"
    assert {row["candidate_ref"] for row in report["candidates"]} == targets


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


def test_exact_head_seeks_one_work_and_shares_native_generation_checks(lattice_env, monkeypatch):
    from lattice.store import LatticeNotFound

    store = lattice_env["store"]
    registry = CumulativeWorkRegistry(store, successful_search())
    sibling = registry.propose(proposal("seek-sibling", subject="other research"))
    chosen = registry.propose(proposal("seek-chosen"))
    chosen = registry.reserve(chosen["work_id"], reserve_request(chosen))
    chosen = registry.get(chosen["work_id"])
    seen = []
    decode = registry._decode_current

    def decode_selected(row):
        seen.append(row["work_id"])
        return decode(row)

    monkeypatch.setattr(CumulativeWorkRegistry, "_decode_current", staticmethod(decode_selected))
    statements = []
    with store._connect() as conn:
        conn.set_trace_callback(statements.append)
        current = registry._current_in_transaction(conn, chosen["work_id"])
        conn.set_trace_callback(None)
        assert current["event_seq"] == chosen["event_seq"]
        assert current["artifact_id"] == chosen["current_artifact_id"]
        assert seen == [chosen["work_id"]]
        [statement] = [sql for sql in statements if sql.lstrip().upper().startswith("SELECT")]
        plan = [row[3] for row in conn.execute("EXPLAIN QUERY PLAN " + statement)]
        assert any("events_subject_seq (subject_type=? AND subject_id=? AND event_type=?)" in step for step in plan)
        with pytest.raises(LatticeNotFound, match="work-not-registered"):
            registry._current_in_transaction(conn, "work-not-registered")

    with store.transaction() as conn:
        store._event(conn, project_id="project_cumulative_work", event_type="work.generation-published",
            subject_type="cumulative-work", subject_id=sibling["work_id"],
            payload={"artifact_id": "artifact:missing", "revision": sibling["revision"] + 1, "content_sha256": "0" * 64})

    assert registry.get(chosen["work_id"]) == chosen
    with pytest.raises(LatticeConflict, match="latest cumulative-work generation is missing"):
        registry.get(sibling["work_id"])
    with pytest.raises(LatticeConflict, match="latest cumulative-work generation is missing"):
        registry.list()


def test_exact_work_timeline_is_pinned_before_a_concurrent_completion(lattice_env, monkeypatch):
    registry = CumulativeWorkRegistry(lattice_env["store"], successful_search())
    item = registry.propose(proposal("timeline-through-head"))
    active = registry.reserve(item["work_id"], reserve_request(item))
    active = registry.get(active["work_id"])
    finish = WorkFinishV1(expected_revision=active["revision"], lease_id=active["lease"]["lease_id"],
        outcome="completed", result_kind="result", summary="Finished", content="Accepted by the native writer.")
    read_timeline = registry._timeline
    completed = []

    def complete_before_timeline(work_id, *head):
        monkeypatch.setattr(registry, "_timeline", read_timeline)
        completed.append(registry.finish(work_id, finish))
        return read_timeline(work_id, *head)

    monkeypatch.setattr(registry, "_timeline", complete_before_timeline)
    observation = registry.get(item["work_id"])
    assert completed[0]["revision"] > observation["revision"]
    assert observation == active
    assert observation["timeline"][-1]["seq"] == observation["event_seq"]
    assert registry.get(item["work_id"]) == completed[0]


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


def test_registry_preflight_returns_empty_without_creating_work_project(lattice_env):
    def forbid_search(*_args, **_kwargs):
        pytest.fail("preflight dispatched corpus search")

    store = lattice_env["store"]
    registry = CumulativeWorkRegistry(store, forbid_search, material_search=forbid_search)
    assert registry.preflight(proposal("unrecorded")) == {
        "contract_version": "CumulativeWorkRegistryPreflight/1.0",
        "items": [],
        "matched": 0,
        "returned": 0,
        "truncated": False,
        "corpus_checked": False,
        "reservation_authorized": False,
    }
    with store._connect() as connection:
        assert connection.execute(
            "SELECT 1 FROM projects WHERE project_id='project_cumulative_work'"
        ).fetchone() is None


def test_registry_preflight_uses_native_utility_without_search_or_writes(lattice_env, monkeypatch, tmp_path, capsys):
    from argparse import ArgumentParser

    from lattice.client import LatticeClient
    from lattice.cumulative_work import OctopusCorpusSearch
    from lattice.cumulative_work_cli import add_parser
    from lattice.material_corpus import OctopusMaterialSearch

    store = lattice_env["store"]
    registry = CumulativeWorkRegistry(store, successful_search())
    original = proposal("existing-prior-contract", title="Archived mechanism survey")
    original.utility.stable_key = "mechanism-survey"
    item = registry.propose(original)
    active = registry.reserve(item["work_id"], reserve_request(item))
    result = registry.finish(item["work_id"], WorkFinishV1(
        expected_revision=active["revision"], lease_id=active["lease"]["lease_id"],
        outcome="completed", result_kind="result", summary="Retained synthesis",
        content="Audited mechanism and source references",
    ))
    registry.propose(proposal("unrelated-contender", subject="different requirement"))
    next_request = original.model_copy(deep=True)
    next_request.idempotency_key = "new-parent-different-query"
    next_request.title = "Find corroborating earlier work"
    next_request.search_queries = ["different terminology"]
    next_request.owning_task_ref = "task:new-parent"
    similar = next_request.model_copy(deep=True)
    similar.idempotency_key = "same-score-contender"
    similar.utility.stable_key = None
    similar.utility.acceptance_criteria = ["unverified secondary summary"]
    similar_work = registry.propose(similar)
    assert similar_work["work_id"] < result["work_id"]
    path = tmp_path / "draft.json"
    path.write_text(next_request.model_dump_json())

    def forbid_search(*_args, **_kwargs):
        pytest.fail("preflight dispatched corpus search")

    monkeypatch.setattr(OctopusCorpusSearch, "__call__", forbid_search)
    monkeypatch.setattr(OctopusMaterialSearch, "__call__", forbid_search)
    token = ensure_cli_token(lattice_env["config"].operator_token)
    headers = {"Authorization": f"Bearer {token}", "Host": "127.0.0.1:9010"}
    app = create_app(lattice_env["config"])
    parser = ArgumentParser()
    add_parser(parser.add_subparsers(dest="command", required=True))

    def native_rows():
        with store._connect() as connection:
            return tuple(connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
                         for table in ("events", "artifacts", "context_blocks", "projects"))

    with TestClient(app, base_url="http://127.0.0.1:9010", headers=headers) as http:
        def local_request(_self, method, route, payload=None, **_kwargs):
            response = http.request(method, route, json=payload)
            assert response.status_code == 200, response.text
            return response.json()

        client = LatticeClient("http://127.0.0.1:9010", token, "127.0.0.1:9010")
        def no_provision(*, provision_token):
            assert provision_token is False
            return client

        monkeypatch.setattr(LatticeClient, "from_environment", no_provision)
        monkeypatch.setattr(LatticeClient, "_request", local_request)
        before = native_rows()
        blobs = set(lattice_env["config"].blobs.rglob("*"))
        assert http.get("/api/v1/work/status").json()["registry_preflight"] is True
        args = parser.parse_args(["work", "preflight", "--request", str(path), "--limit", "1", "--json"])
        assert args.handler(args) == 0
        preview = json.loads(capsys.readouterr().out)
        assert preview["matched"] == 3 and preview["returned"] == 1 and preview["truncated"] is True
        assert preview["corpus_checked"] is False and preview["reservation_authorized"] is False
        candidate, = preview["items"]
        assert candidate["identity_match"] == "exact-intent"
        assert candidate["work_id"] == result["work_id"]
        assert candidate["result_block_id"] == result["result_block_id"]
        assert client.work_preflight(original, limit=1)["items"][0] == candidate

        shifted = next_request.model_copy(deep=True)
        shifted.utility.acceptance_criteria.append("independently verify a later period")
        changed = client.work_preflight(shifted, limit=1)
        assert changed["items"][0]["identity_match"] == "stable-key"
        all_changed = client.work_preflight(shifted)["items"]
        assert all_changed[0]["work_id"] == result["work_id"]
        assert all_changed[1]["work_id"] == similar_work["work_id"]
        assert all_changed[1]["identity_match"] is None
        assert all_changed[1]["score"] == 1.0
        assert changed["corpus_checked"] is False
        assert changed["reservation_authorized"] is False
        assert native_rows() == before
        assert set(lattice_env["config"].blobs.rglob("*")) == blobs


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


@pytest.mark.parametrize('original_status', ['active', 'disputed', 'expired', 'disputed_receipt'])
def test_followup_reuses_fresh_conversation_search_in_original_receipt(lattice_env, monkeypatch, original_status):
    from lattice.canonical import canonical_bytes, sha256_bytes
    from lattice.contracts import BlockStatus

    clock = [1_000_000]
    requests = []
    monkeypatch.setattr('lattice.cumulative_work.time.time', lambda: clock[0])

    def search(query, top):
        requests.append(query)
        request = {'query': query, 'proposal_max_results_per_query': top}
        result = successful_search([{'conversation_id': query, 'title': query}])(query, top)
        return {**result, 'request': request, 'request_sha256': sha256_bytes(canonical_bytes(request))}

    store = lattice_env['store']
    registry = CumulativeWorkRegistry(store, search)
    earlier = proposal('followup-coverage-source')
    earlier.search_queries = ['original query', 'earlier only']
    first = registry.propose(earlier)
    original = first['coverage_receipt']['generated_object']['sources'][1]
    original_block = original['ref'].removeprefix('lattice:block/')
    clock[0] += 10
    replacement = registry.refresh(first['work_id'], expected_revision=first['revision'])
    assert first['coverage']['sha256'] != replacement['coverage']['sha256']
    if original_status == 'disputed':
        store.set_block_status(original_block, BlockStatus.disputed)
    if original_status == 'expired':
        clock[0] += 51
    next_task = proposal('followup-coverage-receiver', subject='later research')
    next_task.search_queries = ['original query', 'new question']
    next_task.corpus.max_coverage_age_seconds = 60
    next_task = WorkProposalV1.model_validate({**next_task.model_dump(), 'reuse_coverage': {
        'work_id': first['work_id'], 'coverage_sha256': first['coverage']['sha256'],
    }})
    requests.clear()
    second = registry.propose(next_task)
    receipt = second['coverage_receipt']
    assert second['state'] == 'proposed' and second['lease'] is None
    assert receipt['complete'] is True
    if original_status in ('disputed', 'expired'):
        assert requests == ['original query', 'new question']
        assert 'borrowed_from' not in receipt and receipt['collection_started_epoch'] == clock[0]
        return

    assert requests == ['new question']
    assert receipt['borrowed_from'] == {
        'work_id': first['work_id'],
        'coverage': {key: first['coverage'][key] for key in ('block_id', 'sha256')},
        'observations': [{'block_id': original_block, 'sha256': original['sha256']}],
    }
    assert receipt['generated_object']['sources'][-1] == {
        'ref': 'lattice:block/' + first['coverage']['block_id'],
        'sha256': first['coverage']['sha256'], 'revision': None,
    }
    assert receipt['search_request_blocks'][0] == first['coverage_receipt']['search_request_blocks'][0]
    assert receipt['collection_started_epoch'] == 1_000_000
    assert any(candidate['work_id'] == first['work_id'] and candidate['revision'] == replacement['revision']
               for candidate in receipt['candidates'] if candidate['source'] == 'work-registry')
    requests.clear()
    resumed = registry.refresh(second['work_id'], expected_revision=second['revision'], reuse_completed=True)
    assert requests == [] and resumed['coverage_receipt']['borrowed_from'] == receipt['borrowed_from']
    challenged = (first['coverage']['block_id'] if original_status == 'disputed_receipt'
                  else receipt['search_request_blocks'][0]['block_id'])
    store.set_block_status(challenged, BlockStatus.disputed)
    with pytest.raises(LatticeConflict, match='evidence changed'):
        registry.reserve(resumed['work_id'], reserve_request(resumed))
    updated = registry.refresh(resumed['work_id'], expected_revision=resumed['revision'], reuse_completed=True)
    assert requests == ['original query'] and 'borrowed_from' not in updated['coverage_receipt']


def test_followup_refuses_an_unbound_coverage_digest_before_search(lattice_env):
    requests = []

    def search(query, top):
        requests.append(query)
        return successful_search()(query, top)

    registry = CumulativeWorkRegistry(lattice_env['store'], search)
    first = registry.propose(proposal('followup-wrong-source'))
    other = registry.propose(proposal('followup-different-source'))
    request = proposal('followup-wrong-digest').model_dump()
    request['reuse_coverage'] = {'work_id': first['work_id'], 'coverage_sha256': other['coverage']['sha256']}
    requests.clear()
    with pytest.raises(LatticeConflict, match='unavailable coverage source'):
        registry.propose(WorkProposalV1.model_validate(request))
    assert requests == []


def test_authenticated_proposal_reuse_uses_normal_cli_without_searching_same_query(lattice_env, tmp_path, monkeypatch, capsys):
    from argparse import ArgumentParser
    from lattice.canonical import canonical_bytes, sha256_bytes
    from lattice.client import LatticeClient
    from lattice.cumulative_work import OctopusCorpusSearch
    from lattice.cumulative_work_cli import add_parser

    requests = []

    def search(self, query, top):
        requests.append(query)
        request = self.request_for(query, top)
        return {**successful_search()(query, top), 'request': request,
                'request_sha256': sha256_bytes(canonical_bytes(request))}

    monkeypatch.setattr(OctopusCorpusSearch, '__call__', search)
    token = ensure_cli_token(lattice_env['config'].operator_token)
    headers = {'Authorization': f'Bearer {token}', 'Host': '127.0.0.1:9010'}
    parser = ArgumentParser()
    add_parser(parser.add_subparsers(dest='operation', required=True))
    with TestClient(create_app(lattice_env['config']), base_url='http://127.0.0.1:9010', headers=headers) as http:
        def local_request(self, method, path, payload=None, **_kwargs):
            response = http.request(method, path, json=payload)
            assert response.status_code == 200, response.text
            return response.json()

        client = LatticeClient('http://127.0.0.1:9010', token, '127.0.0.1:9010')
        monkeypatch.setattr(LatticeClient, 'from_environment', lambda: client)
        monkeypatch.setattr(LatticeClient, '_request', local_request)
        first = client.work_propose(proposal('http-followup-source'))
        request = proposal('http-followup-receiver', subject='new purpose').model_dump(mode='json')
        request['reuse_coverage'] = {'work_id': first['work_id'], 'coverage_sha256': first['coverage']['sha256']}
        path = tmp_path / 'followup.json'
        path.write_text(json.dumps(request))
        args = parser.parse_args(['work', 'propose', '--request', str(path), '--json'])
        requests.clear()
        assert args.handler(args) == 0
        followup = json.loads(capsys.readouterr().out)
        assert followup['coverage_receipt']['borrowed_from']['coverage']['sha256'] == first['coverage']['sha256']
        assert followup['coverage_receipt']['complete'] is True and followup['lease'] is None
        assert requests == []


def test_cli_coverage_repair_retains_only_matching_complete_observations(lattice_env, monkeypatch, tmp_path, capsys):
    from argparse import ArgumentParser
    from lattice.canonical import canonical_bytes, sha256_bytes
    from lattice.client import LatticeClient
    from lattice.contracts import BlockStatus
    from lattice.cumulative_work import OctopusCorpusSearch
    from lattice.cumulative_work_cli import add_parser

    clock = [1_000_000]
    repaired = [False]
    dispatched = []
    original_request = OctopusCorpusSearch.request_for
    monkeypatch.setattr('lattice.cumulative_work.time.time', lambda: clock[0])

    def request_for(query, top):
        request = original_request(query, top)
        if query == 'changed wire request' and repaired[0]:
            request['query']['should'][0]['query'] = 'corrected scholarly phrase'
        return request

    def search(_self, query, top):
        request = request_for(query, top)
        dispatched.append((query, request['query']['should'][0]['query']))
        observed = (failed_search(query, top) if query == 'unfinished result' and not repaired[0]
                    else successful_search([{'conversation_id': query, 'title': query}])(query, top))
        return {**observed, 'http_status': 200, 'request': request,
                'request_sha256': sha256_bytes(canonical_bytes(request))}

    monkeypatch.setattr(OctopusCorpusSearch, 'request_for', staticmethod(request_for))
    monkeypatch.setattr(OctopusCorpusSearch, '__call__', search)
    token = ensure_cli_token(lattice_env['config'].operator_token)
    headers = {'Authorization': f'Bearer {token}', 'Host': '127.0.0.1:9010'}
    app = create_app(lattice_env['config'])
    parser = ArgumentParser()
    add_parser(parser.add_subparsers(dest='command', required=True))
    value = proposal('repair-native-coverage')
    value.search_queries = ['retained result', 'changed wire request', 'unfinished result']
    value.corpus.max_coverage_age_seconds = 60
    operator_requests = []

    with TestClient(app, base_url='http://127.0.0.1:9010', headers=headers) as http:
        def local_request(_self, method, path, payload=None, **_kwargs):
            operator_requests.append(payload)
            response = http.request(method, path, json=payload)
            assert response.status_code == 200, response.text
            return response.json()

        client = LatticeClient('http://127.0.0.1:9010', token, '127.0.0.1:9010')
        monkeypatch.setattr(LatticeClient, 'from_environment', lambda: client)
        monkeypatch.setattr(LatticeClient, '_request', local_request)
        status = http.get('/api/v1/work/status').json()
        assert status['coverage_reuse_complete'] is True
        assert status['coverage_requires_active_evidence'] is True
        assert status['coverage_requires_active_search_requests'] is True
        created = client.work_propose(value)
        assert created['coverage_receipt']['complete'] is False
        assert dispatched == [(query, query) for query in value.search_queries]
        historical = created['coverage_receipt']['generated_object']['sources'][1]
        request_path = tmp_path / 'repair.json'

        def refresh(item, reuse):
            control = {'expected_revision': item['revision']}
            if reuse:
                control['reuse_completed'] = True
            request_path.write_text(json.dumps(control))
            args = parser.parse_args(['work', 'refresh', item['work_id'], '--request', str(request_path), '--json'])
            assert args.handler(args) == 0
            assert operator_requests[-1] == control
            return json.loads(capsys.readouterr().out)

        repaired[0] = True
        clock[0] += 15
        dispatched.clear()
        successor = refresh(created, True)
        assert dispatched == [('changed wire request', 'corrected scholarly phrase'), ('unfinished result', 'unfinished result')]
        assert successor['coverage_receipt']['complete'] is True
        retained = successor['coverage_receipt']['reused_observations']
        assert retained == [{'block_id': historical['ref'].split('/')[1], 'sha256': historical['sha256']}]
        assert successor['coverage_receipt']['collection_started_epoch'] == 1_000_000
        assert len(successor['coverage_receipt']['candidates']) == 3
        dispatched.clear()
        repeated = refresh(successor, True)
        assert not dispatched and len(repeated['coverage_receipt']['reused_observations']) == 3
        assert repeated['coverage_receipt']['collection_started_epoch'] == 1_000_000

        # The inherited result expires at its original time, while the two
        # repaired replies remain fresh. No repair can reset that clock.
        clock[0] += 46
        renewed = refresh(repeated, True)
        assert dispatched == [('retained result', 'retained result')]
        assert len(renewed['coverage_receipt']['reused_observations']) == 2
        assert renewed['coverage_receipt']['collection_started_epoch'] == 1_000_015
        questioned = renewed['coverage_receipt']['generated_object']['sources'][2]['ref'].split('/')[1]
        lattice_env['store'].set_block_status(questioned, BlockStatus.disputed)
        dispatched.clear()
        checked = refresh(renewed, True)
        assert dispatched == [('changed wire request', 'corrected scholarly phrase')]
        assert len(checked['coverage_receipt']['reused_observations']) == 2
        assert questioned not in {member['block_id'] for member in checked['coverage_receipt']['reused_observations']}
        dispatched.clear()
        ordinary = refresh(checked, False)
        assert 'reused_observations' not in ordinary['coverage_receipt']
        assert dispatched == [('retained result', 'retained result'), ('changed wire request', 'corrected scholarly phrase'),
                              ('unfinished result', 'unfinished result')]


def test_work_client_waits_for_sequential_queries(monkeypatch):
    from lattice.client import LatticeClient
    from lattice.cumulative_work_contracts import WorkMaterialSourceV1

    calls = []

    def request(_self, method, path, payload=None, *, timeout=35.0):
        calls.append((method, path, timeout))
        return {}

    monkeypatch.setattr(LatticeClient, "_request", request)
    client = LatticeClient("http://unused", "synthetic-token", "unused")
    value = proposal("client-query-budget")
    value.search_queries = ["first query", "second query"]
    client.work_propose(value)
    value.corpus.sources += [WorkMaterialSourceV1(source="octopus-materials", scopes=["canon"]),
                             WorkMaterialSourceV1(source="octopus-materials", scopes=["private"])]
    client.work_propose(value)
    client.work_action("work_example", "refresh", {"expected_revision": 2})
    client.work_action("work_example", "reserve", {})
    assert [call[2] for call in calls] == [2 * 120 + 35, 2 * (120 + 250 + 250) + 35, 20 * 4 * 250 + 35, 35.0]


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


@pytest.mark.parametrize("legacy_version", [1, 2])
def test_legacy_coverage_is_readable_but_requires_refresh(lattice_env, legacy_version):
    from copy import deepcopy
    from lattice.canonical import canonical_bytes

    registry = CumulativeWorkRegistry(lattice_env["store"], successful_search())
    item = registry.propose(proposal("legacy-coverage-compatibility"))
    # Plant the predecessor's actual receipt shape, with valid CAS/ledger binding.
    legacy = deepcopy(item["coverage_receipt"])
    legacy["contract_version"] = f"CumulativeWorkCoverage/{legacy_version}.0"
    legacy["generated_object"]["schema"]["version"] = legacy_version
    del legacy["corpus_policy"]
    if legacy_version == 1:
        del legacy["collection_started_epoch"]
    with lattice_env["store"].transaction() as conn:
        current = registry._current_in_transaction(conn, item["work_id"])
        block = registry._block(conn, semantic_type="cumulative-work-coverage", content=canonical_bytes(legacy), evidence_level="synthetic-predecessor-receipt")
        body = deepcopy(current["document"])
        body.pop("generated_object")
        body["revision"] += 1
        body["coverage"].update(block_id=block["block_id"], sha256=block["sha256"])
        if legacy_version == 1:
            del body["coverage"]["collection_started_epoch"]
        registry._publish(conn, body=body, action="coverage-refreshed", sources=[registry._block_source(block)], predecessor=current)
    retained = registry.get(item["work_id"])
    assert retained["coverage_receipt"]["contract_version"] == f"CumulativeWorkCoverage/{legacy_version}.0"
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


def declared_octopus_payload(count=200):
    """Wire fixture from ADAPTER-CONTRACT v1 and the owner's semantic leg shape."""
    payload = successful_search([{"id": f"declared-{i}"} for i in range(count)])("query", 1000)["response"]
    eligible = max(301, count)
    payload["complete"] = False  # Legacy exhaustive-membership meaning remains.
    payload["outcome"] = "degraded"
    payload["coverage"]["eligibleConversations"] = eligible
    semantic = payload["coverage"]["legs"][1]
    semantic.update(
        complete=False, matches=200, backend="lazyembed", reason="semantic_top_truncated",
        evaluationComplete=True, selectionBounded=True, truncated=True,
        coveredConversations=eligible, eligibleConversations=eligible, levels=["conversation"], top=200,
    )
    payload["issues"] = [{
        "code": "QUERY_PARTIAL", "legPath": semantic["path"], "scope": {},
        "affectsCompleteness": True, "affectsEvaluationCompleteness": False, "reason": "semantic_top_truncated",
        "evidence": {k: v for k, v in semantic.items() if k != "reason"}, "recovery": "retry or use verified assurance",
    }, {
        "code": "CAPTURE_COVERAGE_UNKNOWN", "legPath": "source", "scope": {"source": "chatgpt"},
        "affectsCompleteness": False, "reason": "no completed provider sweep supports a current-absence claim",
        "evidence": {"observedAt": "20261001T000000", "currentAbsenceSupported": False},
    }]
    payload["provenance"] = {"assurance": "verified", "sourceAssurance": {
        "chatgpt": {"coverageObserved": False, "observedAt": "20261001T000000", "currentAbsenceSupported": False},
    }}
    return payload


def fake_octopus_http(monkeypatch, payload):
    import io

    calls = []

    def open_request(request, *, timeout):
        calls.append({"request": json.loads(request.data), "url": request.full_url, "timeout": timeout})
        response = io.BytesIO(json.dumps(payload).encode())
        response.status = 200
        return response

    monkeypatch.setattr("lattice.cumulative_work.urllib.request.urlopen", open_request)
    return calls


def retained_octopus_exchange(store, item):
    source = item["coverage_receipt"]["generated_object"]["sources"][1]
    return json.loads(store.blobs.get(source["sha256"]))


@pytest.mark.parametrize("status", [200, 503])
def test_truncated_octopus_wire_reply_retains_incomplete_coverage(lattice_env, monkeypatch, status):
    import http.client
    import io
    import urllib.error

    from lattice.cumulative_work import OctopusCorpusSearch

    calls = []
    if status == 200:
        # A valid-looking complete JSON document is still a partial HTTP body.
        body = json.dumps(declared_octopus_payload()).encode()
        wire = (b"HTTP/1.1 200 OK\r\nContent-Length: " + str(len(body) + 10).encode()
                + b"\r\nContent-Type: application/json\r\n\r\n" + body)
    else:
        wire = (b"HTTP/1.1 503 Service Unavailable\r\nTransfer-Encoding: chunked\r\n"
                b"Content-Type: application/json\r\n\r\n10\r\nshort")

    class Socket:
        def makefile(self, mode):
            assert mode == "rb"
            return io.BytesIO(wire)

    def open_request(request, *, timeout):
        calls.append((request.full_url, timeout))
        response = http.client.HTTPResponse(Socket())
        response.begin()
        if status == 503:
            raise urllib.error.HTTPError(request.full_url, status, response.reason, response.headers, response)
        return response

    monkeypatch.setattr("lattice.cumulative_work.urllib.request.urlopen", open_request)
    store = lattice_env["store"]
    registry = CumulativeWorkRegistry(store, OctopusCorpusSearch("http://fixture.invalid"))
    value = proposal(f"truncated-corpus-wire-{status}")
    value.search_queries.append("second query for this same source")
    item = registry.propose(value)
    assert len(calls) == 1
    assert item["coverage"]["complete"] is False
    exchange = retained_octopus_exchange(store, item)
    assert exchange["http_status"] == (None if status == 200 else 503)
    assert exchange["response"]["issues"][0]["code"] == ("LEG_UNAVAILABLE" if status == 200 else "HTTP_ERROR")
    assert "IncompleteRead" in exchange["response"]["issues"][0]["reason"]
    with pytest.raises(LatticeConflict, match="coverage is incomplete"):
        registry.reserve(item["work_id"], reserve_request(item))
    assert registry.get(item["work_id"])["lease"] is None


@pytest.mark.parametrize("count", [200, 275, 1000])
def test_declared_octopus_http_topk_and_full_union_admitted(lattice_env, monkeypatch, count):
    from lattice.cumulative_work import OctopusCorpusSearch

    payload = declared_octopus_payload(count)
    calls = fake_octopus_http(monkeypatch, payload)
    store = lattice_env["store"]
    registry = CumulativeWorkRegistry(store, OctopusCorpusSearch("http://fixture.invalid"))
    value = proposal(f"declared-union-{count}")
    value.corpus.max_results_per_query = 1000
    item = registry.propose(value)
    assert item["coverage"]["complete"] is True
    assert len(item["coverage_receipt"]["candidates"]) == count
    assert item["coverage_receipt"]["corpus_policy"]["max_results_per_query"] == 1000
    assert item["coverage_receipt"]["corpus_policy"]["semantic_top"] == 200
    assert item["coverage_receipt"]["corpus_policy"]["selection_bounded"] is True
    exchange = retained_octopus_exchange(store, item)
    assert exchange["response"] == payload  # Includes old dates, unknown coverage and legacy false.
    assert exchange["proposal_max_results_per_query"] == 1000
    assert len(calls) == 1
    sent = calls[0]["request"]
    assert sent["query"] == {"op": "bool", "should": [
        {"op": "text", "query": value.search_queries[0]},
        {"op": "semantic", "query": value.search_queries[0], "level": "conversation", "top": 200},
    ], "minimum_should_match": 1}
    assert (sent["limit"], sent["offset"], sent["assurance"]) == (1000, 0, "verified")
    assert calls[0]["timeout"] == 120.0
    assert registry.reserve(item["work_id"], reserve_request(item))["state"] == "active"


@pytest.mark.parametrize("fault", [
    "missing-contract", "null-contract", "missing-version", "wrong-version", "bool-version",
    "missing-complete", "string-complete", "missing-page", "missing-bounded", "string-page",
    "incomplete-evaluation", "unbounded", "incomplete-page", "missing-vectors", "missing-service",
    "lexical-cap", "dirty-projection", "generation-mismatch", "source-coverage", "unknown-issue",
    "missing-lexical", "missing-semantic", "incomplete-leg-without-issue", "forged-top-issue",
    "evaluation-only-issue", "top-issue-incomplete-evaluation", "malformed-evaluation-issue",
    "delivery-mismatch", "matched-mismatch", "offset", "wrong-limit", "oversized-union",
])
def test_declared_octopus_http_false_success_refused(lattice_env, monkeypatch, fault):
    from lattice.cumulative_work import OctopusCorpusSearch

    payload = declared_octopus_payload()
    evaluation = payload["evaluation"]
    if fault == "missing-contract":
        del payload["evaluation"]
    elif fault == "null-contract":
        payload["evaluation"] = None
    elif fault.startswith("missing-") and fault.split("missing-")[1] in {"version", "complete", "page", "bounded"}:
        del evaluation[{"version": "contractVersion", "complete": "complete", "page": "pageComplete", "bounded": "selectionBounded"}[fault[8:]]]
    elif fault in {"wrong-version", "bool-version", "string-complete", "string-page", "incomplete-evaluation", "unbounded", "incomplete-page"}:
        field, value = {"wrong-version": ("contractVersion", 2), "bool-version": ("contractVersion", True),
                        "string-complete": ("complete", "true"), "string-page": ("pageComplete", "true"),
                        "incomplete-evaluation": ("complete", False), "unbounded": ("selectionBounded", False),
                        "incomplete-page": ("pageComplete", False)}[fault]
        evaluation[field] = value
    elif fault in {"missing-vectors", "missing-service", "lexical-cap", "dirty-projection", "generation-mismatch", "source-coverage", "unknown-issue"}:
        # Even a stale/contradictory evaluation=true cannot hide other affecting issues.
        code = {"missing-vectors": "QUERY_PARTIAL", "missing-service": "LEG_UNAVAILABLE", "lexical-cap": "QUERY_PARTIAL",
                "dirty-projection": "PROJECTION_LAG", "generation-mismatch": "GENERATION_MISMATCH",
                "source-coverage": "SOURCE_UNAVAILABLE", "unknown-issue": "FUTURE_FAILURE"}[fault]
        payload["issues"].append({"code": code, "affectsCompleteness": True, "reason": fault, "legPath": "source" if fault == "source-coverage" else "query.should[0]"})
    elif fault in {"evaluation-only-issue", "malformed-evaluation-issue"}:
        payload["issues"].append({
            "code": "QUERY_PARTIAL",
            "affectsCompleteness": False,
            "affectsEvaluationCompleteness": True if fault == "evaluation-only-issue" else "false",
            "reason": "required conversation evaluation is incomplete",
        })
    elif fault == "top-issue-incomplete-evaluation":
        payload["issues"][0]["affectsEvaluationCompleteness"] = True
    elif fault == "missing-lexical":
        payload["coverage"]["legs"].pop(0)
    elif fault == "missing-semantic":
        payload["coverage"]["legs"].pop(1)
    elif fault == "incomplete-leg-without-issue":
        payload["coverage"]["legs"][0]["complete"] = False
    elif fault == "forged-top-issue":
        payload["coverage"]["legs"][1]["coveredConversations"] -= 1
    elif fault == "delivery-mismatch":
        payload["results"].pop()
    elif fault == "matched-mismatch":
        payload["matched"] += 1
    elif fault == "offset":
        payload["offset"] = 1
    elif fault == "wrong-limit":
        payload["limit"] = 200
    elif fault == "oversized-union":
        payload["matched"] = payload["coverage"]["matchedConversations"] = 1001
        payload["coverage"]["eligibleConversations"] = 1001
        evaluation["pageComplete"] = False
    calls = fake_octopus_http(monkeypatch, payload)
    store = lattice_env["store"]
    registry = CumulativeWorkRegistry(store, OctopusCorpusSearch("http://fixture.invalid"))
    item = registry.propose(proposal(f"false-success-{fault}"))
    assert item["coverage"]["complete"] is False, fault
    assert item["coverage"]["issues"], fault
    assert retained_octopus_exchange(store, item)["response"] == payload
    with pytest.raises(LatticeConflict, match="coverage is incomplete"):
        registry.reserve(item["work_id"], reserve_request(item))
    assert len(calls) == 1  # No cross-request page union or retry.
    assert registry.get(item["work_id"])["lease"] is None


@pytest.mark.parametrize("repeat_within_response", [False, True])
def test_octopus_conversation_identity_is_unique_per_response(lattice_env, monkeypatch, repeat_within_response):
    from lattice.cumulative_work import OctopusCorpusSearch

    payload = declared_octopus_payload()
    if repeat_within_response:
        payload["results"][-1] = {"conversation_id": payload["results"][0]["id"]}
    calls = fake_octopus_http(monkeypatch, payload)
    store = lattice_env["store"]
    registry = CumulativeWorkRegistry(store, OctopusCorpusSearch("http://fixture.invalid"))
    value = proposal(f"conversation-result-identity-{repeat_within_response}")
    if not repeat_within_response:
        value.search_queries.append("a distinct query for the same conversations")
    item = registry.propose(value)
    assert retained_octopus_exchange(store, item)["response"] == payload
    candidates = item["coverage_receipt"]["candidates"]
    if repeat_within_response:
        assert len(candidates) == 199
        assert item["coverage"]["complete"] is False
        assert any(issue["code"] == "DUPLICATE_CONVERSATION_RESULT" for issue in item["coverage"]["issues"])
        with pytest.raises(LatticeConflict, match="coverage is incomplete"):
            registry.reserve(item["work_id"], reserve_request(item))
        assert registry.get(item["work_id"])["lease"] is None
    else:
        assert len(candidates) == 200
        assert item["coverage"]["complete"] is True
        assert all(candidate["queries"] == value.search_queries for candidate in candidates)
        assert registry.reserve(item["work_id"], reserve_request(item))["state"] == "active"
    assert len(calls) == len(value.search_queries)


def test_retained_octopus_evaluation_issue_blocks_reservation(lattice_env, monkeypatch):
    from lattice.cumulative_work import OctopusCorpusSearch

    payload = declared_octopus_payload()
    payload["issues"][0]["affectsEvaluationCompleteness"] = True
    calls = fake_octopus_http(monkeypatch, payload)
    store = lattice_env["store"]
    registry = CumulativeWorkRegistry(store, OctopusCorpusSearch("http://fixture.invalid"))
    with monkeypatch.context() as previous:
        # Reproduce the previous collector when creating an immutable receipt.
        previous.setattr("lattice.cumulative_work._octopus_issue_blocks_evaluation", lambda issue: False)
        item = registry.propose(proposal("retained-evaluation-issue"))
    assert item["coverage"]["complete"] is True
    assert retained_octopus_exchange(store, item)["response"] == payload
    with pytest.raises(LatticeConflict, match="coverage is incomplete"):
        registry.reserve(item["work_id"], reserve_request(item))
    assert registry.get(item["work_id"])["lease"] is None
    assert len(calls) == 1


@pytest.mark.parametrize("cap", [50, 200, 274])
def test_declared_octopus_http_proposal_cap_is_visible_and_enforced(lattice_env, monkeypatch, cap):
    from lattice.cumulative_work import OctopusCorpusSearch

    payload = declared_octopus_payload(275)
    calls = fake_octopus_http(monkeypatch, payload)
    store = lattice_env["store"]
    registry = CumulativeWorkRegistry(store, OctopusCorpusSearch("http://fixture.invalid"))
    value = proposal(f"proposal-cap-{cap}")
    value.corpus.max_results_per_query = cap
    item = registry.propose(value)
    assert not item["coverage"]["complete"]
    assert len(item["coverage_receipt"]["candidates"]) == 275
    assert any(issue["code"] == "QUERY_CANDIDATE_CAPACITY_EXCEEDED" for issue in item["coverage"]["issues"])
    assert item["coverage_receipt"]["corpus_policy"]["max_results_per_query"] == cap
    assert retained_octopus_exchange(store, item)["proposal_max_results_per_query"] == cap
    assert calls[0]["request"]["limit"] == 1000
    assert calls[0]["request"]["query"]["should"][1]["top"] == 200
    with pytest.raises(LatticeConflict, match="coverage is incomplete"):
        registry.reserve(item["work_id"], reserve_request(item))

