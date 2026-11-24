"""Assurance contracts for Lattice's public model-execution boundary."""

from __future__ import annotations

import asyncio
from contextlib import contextmanager
from hashlib import sha256
import sqlite3
import threading

import pytest
from fastapi.testclient import TestClient

from lattice.canonical import sha256_json
from lattice.contracts import AttemptState, ExecuteRequest, ExecutionSubmissionV1, HistoricalExecutionImportV1, OutputContractV2, ProviderRoute
from lattice.security import ensure_cli_token
from lattice.server import create_app
from lattice.store import LatticeConflict
from lattice.execution import SubscriptionRouteUnavailable
from lattice.execution import adapters as adapter_module
from lattice.supervisor import ExecutionSupervisor


def _submission(lattice_env, *, operation: str = "one-call") -> ExecutionSubmissionV1:
    return ExecutionSubmissionV1(
        external_project_key="fixture.consumer",
        operation_key=operation,
        actor="fixture",
        workflow_role="fixture:worker",
        prompt="Return the exact fixture result.",
        route=lattice_env["route"],
        output_contract=OutputContractV2(mode="text"),
        idempotency_key=f"fixture:{operation}:stable",
    )


@pytest.mark.contract
def test_output_contract_modes_compile_to_lossless_provider_shapes() -> None:
    payload_schema = {"type": "object", "additionalProperties": False, "required": ["answer"], "properties": {"answer": {"type": "string"}}}

    assert OutputContractV2().provider_schema()["required"] == ["response", "artifacts"]
    assert OutputContractV2(mode="json", json_schema=payload_schema).provider_schema()["properties"]["payload"] == payload_schema
    assert OutputContractV2(mode="text").provider_schema()["required"] == ["content"]
    assert OutputContractV2(mode="markdown").media_type == "text/markdown"

    with pytest.raises(ValueError, match="JSON output requires"):
        OutputContractV2(mode="json")
    with pytest.raises(ValueError, match="cannot carry"):
        OutputContractV2(mode="text", json_schema=payload_schema)


@pytest.mark.property
def test_external_operation_is_exactly_once_and_terminalizes_with_attempt(lattice_env) -> None:
    request = _submission(lattice_env)
    first = lattice_env["lattice"].seal_execution_submission(request)
    repeated = lattice_env["lattice"].seal_execution_submission(request)
    assert first["invocation_id"] == repeated["invocation_id"]

    attempt = lattice_env["store"].create_attempt(first["invocation_id"], "fixture-external-attempt", "fixture-boot", 9_999_999_999)
    lattice_env["store"].mark_attempt_running(attempt["attempt_id"])
    lattice_env["store"].finish_successful_attempt(
        attempt["attempt_id"],
        response="exact output",
        artifacts=[{"name": "result.txt", "media_type": "text/plain", "content": "exact output"}],
        journal_path="fixture:journal",
        runtime_receipt={"observed": {"model": "gpt-5.6-sol"}},
    )
    assert lattice_env["store"].get_external_submission("fixture.consumer", "one-call")["state"] == "terminal"

    with sqlite3.connect(lattice_env["config"].database) as conn:
        changes_before = conn.execute("SELECT COUNT(*) FROM ledger_changes").fetchone()[0]
    assert lattice_env["store"].external_execution_result("fixture.consumer", "one-call")["invocation"]["state"] == "succeeded"
    with sqlite3.connect(lattice_env["config"].database) as conn:
        assert conn.execute("SELECT COUNT(*) FROM ledger_changes").fetchone()[0] == changes_before

    changed = request.model_copy(update={"prompt": "different bytes"})
    with pytest.raises(LatticeConflict, match="different bytes"):
        lattice_env["lattice"].seal_execution_submission(changed)


@pytest.mark.regression
def test_external_execution_result_reads_one_snapshot_during_settlement(lattice_env, monkeypatch):
    store = lattice_env["store"]
    request = _submission(lattice_env, operation="settle-during-read")
    operation = lattice_env["lattice"].seal_execution_submission(request)
    store.mark_external_submission_dispatched(request.external_project_key, request.operation_key)
    attempt = store.create_attempt(operation["invocation_id"], "fixture-snapshot-attempt", "fixture-boot", 9_999_999_999)
    store.mark_attempt_running(attempt["attempt_id"])

    connect = store._connect
    finishing = False
    settled = []

    def settle_before_invocation_read(statement):
        nonlocal finishing
        if finishing or not statement.startswith("SELECT * FROM invocations WHERE invocation_id="):
            return
        finishing = True
        settled.append(store.finish_successful_attempt(
            attempt["attempt_id"],
            response="settled output",
            artifacts=[{"name": "result.txt", "media_type": "text/plain", "content": "one artifact"}],
            journal_path="fixture:journal",
            runtime_receipt={"observed": {"model": "gpt-5.6-sol"}},
        ))

    @contextmanager
    def connect_with_writer(**options):
        with connect(**options) as conn:
            conn.set_trace_callback(settle_before_invocation_read)
            yield conn

    with monkeypatch.context() as context:
        context.setattr(store, "_connect", connect_with_writer)
        before = store.external_execution_result(request.external_project_key, request.operation_key)
    assert len(settled) == 1
    assert before["state"] == "dispatched"
    assert before["invocation"]["state"] == "running"
    assert before["attempt"]["state"] == "running"
    assert before["artifacts"] == []

    after = store.external_execution_result(request.external_project_key, request.operation_key)
    assert after["state"] == "terminal"
    assert after["invocation"]["state"] == "succeeded"
    assert after["invocation"]["output_block"]["content"] == "settled output"
    assert after["attempt"]["state"] == "succeeded"
    assert after["attempt"]["runtime_receipt"]["observed"]["model"] == "gpt-5.6-sol"
    assert len(after["artifacts"]) == 1
    assert after["artifacts"][0]["artifact_id"] == after["invocation"]["artifacts"][0]["artifact_id"]


@pytest.mark.regression
@pytest.mark.parametrize("claim", ["matching", "expired", "foreign-owner", "different-key"])
def test_public_execution_replay_schedules_only_its_unscheduled_owned_lease(lattice_env, monkeypatch, claim):
    config = lattice_env["config"]
    app = create_app(config)
    store = app.state.store
    supervisor = app.state.supervisor
    request = _submission(lattice_env, operation="recover-public-lease")
    body = request.model_dump(mode="json")
    headers = {"authorization": f"Bearer {ensure_cli_token(config.operator_token)}", "origin": "http://testserver"}
    lookup = {"external_project_key": request.external_project_key, "operation_key": request.operation_key}
    starts = []

    def stop_at_provider_setup(route):
        starts.append(route["provider_profile_id"])
        raise SubscriptionRouteUnavailable("synthetic setup boundary")

    monkeypatch.setattr(supervisor, "_adapter", stop_at_provider_setup)

    async def wait_for_dispatch(attempt_id):
        task = supervisor._tasks.get(attempt_id)
        if task is not None:
            await asyncio.wait_for(asyncio.shield(task), timeout=5)

    with TestClient(app) as client:
        operation = lattice_env["lattice"].seal_execution_submission(request)
        store.mark_external_submission_dispatched(**lookup)
        owner = "foreign-live-boot" if claim == "foreign-owner" else supervisor.boot_id
        key = "different-attempt-key" if claim == "different-key" else f"external:{request.idempotency_key}"
        expires_at = 1 if claim == "expired" else 9_999_999_999
        leased = store.create_attempt(operation["invocation_id"], key, owner, expires_at)
        attempt = store.get_attempt(leased["attempt_id"])

        observed = client.get("/api/v1/executions", params=lookup, headers=headers)
        assert observed.status_code == 200, observed.text
        assert observed.json()["state"] == "leased"
        assert starts == []
        changed = client.post("/api/v1/executions", json={**body, "prompt": "Changed replay"}, headers=headers)
        assert changed.status_code == 409, changed.text
        assert starts == []

        replay = client.post("/api/v1/executions", json=body, headers=headers)
        assert replay.status_code == 202, replay.text
        attempt_id = attempt["attempt_id"]
        assert replay.json()["attempt_id"] == attempt_id
        client.portal.call(wait_for_dispatch, attempt_id)
        final = client.post("/api/v1/executions", json=body, headers=headers)
        assert final.status_code == 202, final.text
        assert final.json()["attempt_id"] == attempt_id

        result = store.external_execution_result(**lookup)
        assert [item["attempt_id"] for item in result["invocation"]["attempts"]] == [attempt_id]
        if claim in {"matching", "expired"}:
            assert final.json()["state"] == "failed"
            assert result["state"] == "terminal"
            if claim == "expired":
                assert final.json()["typed_failure"] == "timeout"
                assert starts == []
            else:
                assert final.json()["typed_failure"] == "harness_failure"
                assert starts == [result["invocation"]["route"]["provider_profile_id"]]
        else:
            assert result["state"] == "dispatched"
            assert final.json()["state"] == "leased"
            assert store.get_attempt(attempt_id) == attempt
            assert starts == []


@pytest.mark.regression
@pytest.mark.parametrize(("entry", "key_length"), [
    ("sealed-before-restart", 191),
    ("dispatched-before-restart", 191),
    ("dispatched-before-restart", 192),
    ("fresh-post", 300),
])
def test_external_launch_uses_same_identity_after_restart(lattice_env, monkeypatch, entry, key_length):
    config = lattice_env["config"]
    idempotency_key = "x" * (key_length - 1) + "y"
    request = _submission(lattice_env, operation="restart-dispatch").model_copy(update={"idempotency_key": idempotency_key})
    body = request.model_dump(mode="json")
    lookup = {"external_project_key": request.external_project_key, "operation_key": request.operation_key}
    store = lattice_env["store"]
    if entry != "fresh-post":
        original = lattice_env["lattice"].seal_execution_submission(request)
        if entry == "dispatched-before-restart":
            store.mark_external_submission_dispatched(**lookup)
        assert store.external_execution_result(**lookup)["attempt"] is None

    app = create_app(config)
    supervisor = app.state.supervisor
    setup_states = []

    def observe_at_provider_setup(_route):
        result = store.external_execution_result(**lookup)
        setup_states.append((result["state"], result["attempt"]["idempotency_key"]))
        raise SubscriptionRouteUnavailable("synthetic provider setup")

    monkeypatch.setattr(supervisor, "_adapter", observe_at_provider_setup)

    async def await_dispatch():
        for task in list(supervisor._tasks.values()):
            await asyncio.wait_for(asyncio.shield(task), timeout=5)

    headers = {"authorization": f"Bearer {ensure_cli_token(config.operator_token)}", "origin": "http://testserver"}
    with TestClient(app) as client:
        if entry == "fresh-post":
            reply = client.post("/api/v1/executions", json=body, headers=headers)
            assert reply.status_code == 202, reply.text
        client.portal.call(await_dispatch)
        lookup_reply = client.get("/api/v1/executions", params=lookup, headers=headers)
        assert lookup_reply.status_code == 200, lookup_reply.text
        replay = client.post("/api/v1/executions", json=body, headers=headers)
        assert replay.status_code == 202, replay.text

    if key_length <= 191:
        execution_key = "external:" + idempotency_key
    else:
        execution_key = "external-sha256:" + sha256(idempotency_key.encode("utf-8")).hexdigest()
    assert setup_states == [("dispatched", execution_key)]
    assert lookup_reply.json() == replay.json()
    assert replay.json()["state"] == "failed"
    result = store.external_execution_result(**lookup)
    assert result["request"] == body
    assert result["state"] == "terminal"
    assert len(result["invocation"]["attempts"]) == 1
    assert result["attempt"]["idempotency_key"] == execution_key
    if entry != "fresh-post":
        assert result["invocation_id"] == original["invocation_id"]
        assert result["request_sha256"] == original["request_sha256"]


@pytest.mark.asyncio
async def test_external_replay_does_not_schedule_another_boots_attempt(lattice_env, monkeypatch):
    store = lattice_env["store"]
    operation = lattice_env["lattice"].seal_execution_submission(_submission(lattice_env))
    key = "fixture-foreign-replay"
    attempt = store.create_attempt(operation["invocation_id"], key, "other-live-boot", 9_999_999_999)
    supervisor = ExecutionSupervisor(store)
    started = []

    async def record_dispatch(attempt_id, _cancel):
        started.append(attempt_id)

    monkeypatch.setattr(supervisor, "_run", record_dispatch)
    monkeypatch.setattr(supervisor, "_complete_task", lambda _attempt_id: None)
    replay = await supervisor.execute(operation["invocation_id"], ExecuteRequest(idempotency_key=key))
    await asyncio.gather(*supervisor._tasks.values())
    assert replay["attempt_id"] == attempt["attempt_id"]
    assert replay["owner_boot_id"] == "other-live-boot"
    assert replay["state"] == "leased"
    assert started == []


@pytest.mark.asyncio
async def test_replay_does_not_schedule_a_settled_attempt_from_a_stale_read(lattice_env, monkeypatch):
    store = lattice_env["store"]
    supervisor = ExecutionSupervisor(store)
    operation = lattice_env["lattice"].seal_execution_submission(_submission(lattice_env))
    key = "fixture-stale-replay"
    attempt = store.create_attempt(operation["invocation_id"], key, supervisor.boot_id, 9_999_999_999)
    previous_cursor = store.latest_event_seq
    started = []

    def settle_then_read_cursor():
        store.finish_attempt(attempt["attempt_id"], state=AttemptState.failed, failure_kind="timeout")
        return previous_cursor()

    async def record_dispatch(attempt_id, _cancel):
        started.append(attempt_id)

    monkeypatch.setattr(store, "latest_event_seq", settle_then_read_cursor)
    monkeypatch.setattr(supervisor, "_run", record_dispatch)
    monkeypatch.setattr(supervisor, "_complete_task", lambda _attempt_id: None)
    replay = await supervisor.execute(operation["invocation_id"], ExecuteRequest(idempotency_key=key))
    await asyncio.gather(*supervisor._tasks.values())
    assert replay["attempt_id"] == attempt["attempt_id"]
    assert replay["state"] == "failed"
    assert replay["failure_kind"] == "timeout"
    assert started == []


@pytest.mark.asyncio
@pytest.mark.parametrize("lease", ["foreign", "already-running"])
async def test_native_start_does_not_settle_an_attempt_it_could_not_claim(lattice_env, monkeypatch, lease):
    store = lattice_env["store"]
    operation = lattice_env["lattice"].seal_execution_submission(_submission(lattice_env))
    supervisor = ExecutionSupervisor(store)
    attempt = store.create_attempt(
        operation["invocation_id"], "fixture-native-start",
        "other-live-boot" if lease == "foreign" else supervisor.boot_id,
        9_999_999_999,
    )
    attempt_id = attempt["attempt_id"]
    if lease == "already-running":
        store.mark_attempt_running(attempt_id)
    before = store.get_attempt(attempt_id)
    crossed_provider_boundary = []

    def reject_provider_setup(_route):
        crossed_provider_boundary.append(attempt_id)
        raise SubscriptionRouteUnavailable("fixture must not start provider setup")

    monkeypatch.setattr(supervisor, "_adapter", reject_provider_setup)
    await supervisor._run(attempt_id, threading.Event())
    after = store.get_attempt(attempt_id)
    assert after == before
    assert crossed_provider_boundary == []


@pytest.mark.asyncio
async def test_owned_expired_lease_finishes_without_starting_or_waiting_for_restart(lattice_env, monkeypatch):
    store = lattice_env["store"]
    supervisor = ExecutionSupervisor(store)
    request = _submission(lattice_env, operation="expired-before-start")
    operation = lattice_env["lattice"].seal_execution_submission(request)
    store.mark_external_submission_dispatched(request.external_project_key, request.operation_key)
    attempt = store.create_attempt(operation["invocation_id"], "fixture-expired", supervisor.boot_id, 1)
    attempt_id = attempt["attempt_id"]

    def unexpected_provider_setup(_route):
        pytest.fail("expired native lease reached provider setup")

    monkeypatch.setattr(supervisor, "_adapter", unexpected_provider_setup)
    await supervisor._run(attempt_id, threading.Event())
    await supervisor._run(attempt_id, threading.Event())

    result = store.external_execution_result(request.external_project_key, request.operation_key)
    assert result["state"] == "terminal"
    assert result["invocation"]["state"] == "failed"
    assert result["attempt"]["attempt_id"] == attempt_id
    assert result["attempt"]["state"] == "failed"
    assert result["attempt"]["failure_kind"] == "timeout"
    assert result["attempt"]["journal_path"] is None
    assert len(result["invocation"]["attempts"]) == 1
    with store._connect() as conn:
        lease = conn.execute("SELECT state FROM leases WHERE attempt_id=?", (attempt_id,)).fetchone()
        events = [
            row[0] for row in conn.execute(
                "SELECT event_type FROM events WHERE subject_id=? ORDER BY seq", (attempt_id,),
            )
        ]
    assert lease[0] == "released"
    assert events.count("attempt.failed") == 1
    assert "attempt.running" not in events


@pytest.mark.regression
def test_failed_attempt_terminalizes_external_operation(lattice_env) -> None:
    operation = lattice_env["lattice"].seal_execution_submission(_submission(lattice_env, operation="failed-call"))
    attempt = lattice_env["store"].create_attempt(operation["invocation_id"], "fixture-failed-attempt", "fixture-boot", 9_999_999_999)
    lattice_env["store"].finish_attempt(attempt["attempt_id"], state=AttemptState.failed, failure_kind="timeout", error_text="fixture timeout")

    assert lattice_env["store"].get_external_submission("fixture.consumer", "failed-call")["state"] == "terminal"


@pytest.mark.contract
def test_historical_import_binds_exact_file_census_and_is_immutable(lattice_env) -> None:
    files = [{"relative_path": "run/request.json", "content_sha256": "1" * 64, "byte_count": 17}]
    request = HistoricalExecutionImportV1(
        external_project_key="field-survey.research-pipeline",
        operation_key="history:fixture",
        source_ref="runtime/model-runs/fixture",
        source_census_sha256=sha256_json(files),
        files=files,
        provider="anthropic",
        model="opus",
        terminal_state="success",
    )
    material = request.model_dump(mode="json", exclude_unset=True)
    imported = lattice_env["store"].import_historical_execution(material, sha256_json(material))
    replayed = lattice_env["store"].import_historical_execution(material, sha256_json(material))
    assert replayed["import_id"] == imported["import_id"]

    altered = request.model_copy(update={"terminal_state": "failed"}).model_dump(mode="json", exclude_unset=True)
    with pytest.raises(LatticeConflict, match="different bytes"):
        lattice_env["store"].import_historical_execution(altered, sha256_json(altered))
    with lattice_env["store"]._connect() as conn, pytest.raises(sqlite3.IntegrityError, match="immutable"):
        conn.execute("UPDATE historical_execution_imports SET terminal_state='rewritten' WHERE import_id=?", (imported["import_id"],))


@pytest.mark.regression
def test_historical_import_rejects_forged_census_hash() -> None:
    with pytest.raises(ValueError, match="does not bind"):
        HistoricalExecutionImportV1(
            external_project_key="fixture",
            operation_key="forged",
            source_ref="runtime/model-runs/forged",
            source_census_sha256="0" * 64,
            files=[{"relative_path": "terminal.json", "content_sha256": "2" * 64, "byte_count": 2}],
        )


@pytest.mark.contract
def test_empty_historical_directory_is_preserved_as_explicitly_incomplete(lattice_env) -> None:
    request = HistoricalExecutionImportV1(
        external_project_key="field-survey.research-pipeline",
        operation_key="history:empty-fixture",
        source_ref="runtime/model-runs/empty-fixture",
        source_census_sha256=sha256_json([]),
        files=[],
        terminal_state="incomplete-empty",
    )
    material = request.model_dump(mode="json", exclude_unset=True)

    imported = lattice_env["store"].import_historical_execution(material, sha256_json(material))

    assert imported["files"] == []
    assert imported["terminal_state"] == "incomplete-empty"


@pytest.mark.regression
def test_negative_control_empty_historical_directory_cannot_claim_success() -> None:
    with pytest.raises(ValueError, match="incomplete-empty"):
        HistoricalExecutionImportV1(
            external_project_key="field-survey.research-pipeline",
            operation_key="history:false-success",
            source_ref="runtime/model-runs/false-success",
            source_census_sha256=sha256_json([]),
            files=[],
            terminal_state="success",
        )


@pytest.mark.regression
def test_historical_provider_route_cannot_claim_or_regain_execution_authority(lattice_env) -> None:
    with pytest.raises(ValueError, match="cannot claim"):
        ProviderRoute(provider="anthropic", model="historical-opus", harness="claude", route_kind="historical-import", provider_profile_id=lattice_env["route"].provider_profile_id)

    route = ProviderRoute(provider="anthropic", model="historical-opus", harness="claude", route_kind="historical-import")
    with pytest.raises(SubscriptionRouteUnavailable, match="cannot execute"):
        ExecutionSupervisor(lattice_env["store"])._adapter(route.model_dump(mode="json"))


@pytest.mark.contract
def test_provider_qualification_receipts_are_append_only(lattice_env) -> None:
    profile_id = lattice_env["route"].provider_profile_id
    receipt = lattice_env["store"].record_provider_qualification(profile_id, "3" * 64, {"control_surface_qualified": True}, state="passed")
    assert lattice_env["store"].latest_provider_qualification(profile_id)["qualification_id"] == receipt["qualification_id"]

    with lattice_env["store"]._connect() as conn, pytest.raises(sqlite3.IntegrityError, match="immutable"):
        conn.execute("DELETE FROM provider_qualifications WHERE qualification_id=?", (receipt["qualification_id"],))


@pytest.mark.regression
def test_execution_rejects_a_currently_unqualified_provider_binary(monkeypatch, tmp_path) -> None:
    executable = tmp_path / "codex"
    executable.write_text("fixture")
    monkeypatch.setattr(adapter_module.shutil, "which", lambda _name: str(executable))
    monkeypatch.setattr(adapter_module, "installed_adapter_status", lambda *_args, **_kwargs: [{"qualified": True, "operational": False, "control_surface_qualified": False, "control_surface_detail": "changed binary"}])
    adapter_module._RUNTIME_QUALIFICATION_CACHE.clear()
    with pytest.raises(SubscriptionRouteUnavailable, match="not currently qualified"):
        adapter_module.require_current_adapter_qualification(adapter_module.DEFAULT_ADAPTERS[1])
