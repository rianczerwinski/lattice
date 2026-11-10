"""Current recovery state is distinct from retained diagnostic history."""
import concurrent.futures
import hashlib
import threading
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from lattice.observations import ObservationStore
from lattice.server import create_app
from lattice.supervisor import ExecutionSupervisor
from test_provider_evidence import prepared, event_payloads


FIXTURE_SHA256 = "9250e495833467d795afcbbdd632a92c8bdca6b877f5c133f93903efea44f21d"


def fixture_bytes():
    raw = (Path(__file__).parent / "fixtures/provider-partial-messages.jsonl").read_bytes()
    assert len(raw) == 137216
    assert hashlib.sha256(raw).hexdigest() == FIXTURE_SHA256
    assert raw.count(b"\n") == 1024
    return raw


@pytest.mark.regression
def test_partial_progress_supersedes_failure_without_completing_tail(lattice_env, tmp_path):
    store = lattice_env["store"]
    _, attempt, _, _ = prepared(lattice_env, tmp_path)
    obs = ObservationStore(store)
    first, second = fixture_bytes().splitlines(keepends=True)[:2]
    raw = first + second + b'{"incomplete":'
    obs.append(attempt, "stdout", raw, index=False)
    obs.index_failed(attempt, "stdout", OSError("old storage failure"))
    assert obs.index_status(attempt)["state"] == "failed"
    obs.reindex(attempt, "stdout", max_lines=1)
    status = obs.index_status(attempt)
    assert status["state"] == "pending", status
    assert "error" not in status
    assert status["indexed_bytes"] == len(first) < status["admitted_bytes"] == len(raw)
    # Identical error text after new progress is a new failure, not a duplicate.
    obs.index_failed(attempt, "stdout", OSError("old storage failure"))
    assert obs.index_status(attempt)["state"] == "failed"
    obs.reindex(attempt, "stdout")
    status = obs.index_status(attempt)
    assert status["state"] == "pending" and "error" not in status
    assert status["indexed_bytes"] == len(first + second)
    history = event_payloads(store, attempt, "attempt.index-state")
    assert len(history) == 2 and history[0]["error"] == "OSError: old storage failure"
    # A later error is current even though some bytes were already indexed.
    obs.index_failed(attempt, "stdout", OSError("new storage failure"))
    obs.reindex(attempt, "stdout")  # No complete line: no successful progress.
    status = obs.index_status(attempt)
    assert status["state"] == "failed" and status["error"] == "OSError: new storage failure"
    obs.append(attempt, "stdout", b'1}\n', index=False)
    obs.reindex(attempt, "stdout")
    assert obs.index_status(attempt)["state"] == "complete"
    assert len(event_payloads(store, attempt, "attempt.index-state")) == 3


@pytest.mark.regression
def test_other_channel_progress_cannot_clear_failure(lattice_env, tmp_path):
    _, attempt, _, _ = prepared(lattice_env, tmp_path, legacy=True)
    obs = ObservationStore(lattice_env["store"])
    obs.append(attempt, "stdout", b'{"type":"turn.started"}\n', index=False)
    obs.index_failed(attempt, "stdout", OSError("unresolved stdout"))
    obs.append(attempt, "stderr", b'{}\n', index=False)
    obs.reindex(attempt, "stderr")
    assert obs.index_status(attempt)["state"] == "failed"


@pytest.mark.regression
def test_recovered_worker_restores_health_but_keeps_history(lattice_env, tmp_path, monkeypatch):
    app = create_app(lattice_env["config"])
    supervisor = app.state.supervisor
    # Exercise the real worker and public health endpoint; only the selected
    # per-attempt quantum is planted, with no provider or live server.
    with TestClient(app) as client:
        client.portal.call(supervisor.wait_observation_idle)
        async def retry():
            supervisor._ensure_recovery_worker()
            await supervisor.wait_observation_idle()
        monkeypatch.setattr(supervisor.store, "observation_attempt_page", lambda cursor, **kwargs: [{"cursor":1,"attempt_id":"planted"}] if cursor == 0 else [])
        def fail(_attempt):
            raise OSError("planted index outage")
        monkeypatch.setattr(supervisor, "_index_terminal_attempt", fail)
        monkeypatch.setattr(ObservationStore, "index_failed", lambda *args: None)
        supervisor._recovery_scan = True
        client.portal.call(retry)
        failed = client.get("/api/health").json()
        assert failed["conversation_ready"] is False
        assert failed["status"] == "degraded"
        # A successful full later sweep resolves current failure only.
        entered = threading.Event()
        release = threading.Event()
        def succeed(_attempt):
            entered.set()
            assert release.wait(5)
            return False
        monkeypatch.setattr(supervisor, "_index_terminal_attempt", succeed)
        supervisor._recovery_scan = True
        task = client.portal.start_task_soon(retry)
        try:
            assert entered.wait(5)
            active = client.get("/api/health").json()
            assert active["conversation_ready"] is False
        finally:
            release.set()
            task.result(timeout=5)
        health = client.get("/api/health").json()
        assert health["conversation_ready"] is True, health
        assert health["durable_run_ready"] is True
        assert health["status"] == "ok"
        assert health["startup_recovery_failures"] == []
        assert health["startup_recovery_history"][-1]["error"] == "OSError: planted index outage"
        assert health["startup_recovery_status"]["observations"]["state"] == "ready"


@pytest.mark.regression
@pytest.mark.asyncio
async def test_successful_batch_retry_does_not_clear_other_failed_scope(lattice_env, monkeypatch):
    store = lattice_env["store"]
    supervisor = ExecutionSupervisor(store)
    member = {"batch_id":"batch", "spec_id":"one", "invocation_id":"poison", "project_id":lattice_env["project"]["project_id"]}
    monkeypatch.setattr(store, "_startup_pages", lambda *a, **kw: iter([[member]]))
    monkeypatch.setattr("lattice.conversation_service.ConversationService.dispatch_failed", lambda *a: None)
    monkeypatch.setattr("lattice.historical_restore.is_historical", lambda *a: False)
    async def no_conversations():
        pass
    monkeypatch.setattr(supervisor, "_dispatch_queued_conversations", no_conversations)
    async def fail(*args):
        raise OSError("batch outage")
    monkeypatch.setattr(supervisor, "execute", fail)
    await supervisor.dispatch_pending()
    assert supervisor.startup_recovery_failures[0]["error"] == "OSError: batch outage"
    async def succeed(*args):
        return {"attempt_id":"new"}
    monkeypatch.setattr(supervisor, "execute", succeed)
    # A different current error must survive the batch success.
    worker = concurrent.futures.Future()
    worker.set_exception(OSError("worker remains broken"))
    supervisor._stopping = True
    supervisor._recovery_finished(worker)
    await supervisor.dispatch_pending()
    assert supervisor.startup_recovery_failures == [{"error":"worker remains broken"}]
    assert supervisor.startup_recovery_history[0]["error"] == "OSError: batch outage"
    assert supervisor.startup_recovery_status["batch"]["state"] == "ready"


@pytest.mark.regression
def test_no_progress_retry_keeps_error_and_cancelled_sweep_stays_incomplete(lattice_env, tmp_path, monkeypatch):
    _, attempt, _, _ = prepared(lattice_env, tmp_path)
    obs = ObservationStore(lattice_env["store"])
    obs.append(attempt, "stdout", b'{"incomplete":', index=False)
    obs.index_failed(attempt, "stdout", OSError("no complete record"))
    supervisor = ExecutionSupervisor(lattice_env["store"])
    # Same boot: this is an active current attempt, not an orphan to import.
    supervisor.boot_id = lattice_env["store"].get_attempt(attempt)["owner_boot_id"]
    supervisor._schedule_observation(attempt)
    supervisor._reconcile_observations()
    assert supervisor.startup_recovery_failures
    assert obs.index_status(attempt)["state"] == "failed"
    supervisor._set_startup_recovery_state("observations", "running")
    supervisor._recovery_stop.set()
    supervisor._recovery_scan = True
    supervisor._reconcile_observations()
    assert supervisor.startup_recovery_failures
    assert supervisor.startup_recovery_status["observations"]["state"] == "pending"


@pytest.mark.regression
@pytest.mark.asyncio
async def test_conversation_dispatch_retry_preserves_diagnostic_history(lattice_env, monkeypatch):
    supervisor = ExecutionSupervisor(lattice_env["store"])
    # An iterator factory that raises exercises the scope's outer boundary.
    monkeypatch.setattr(supervisor.store, "_startup_pages", lambda *args, **kwargs: (_ for _ in ()).throw(OSError("conversation census unavailable")))
    with pytest.raises(OSError, match="census unavailable"):
        await supervisor._dispatch_queued_conversations()
    assert supervisor.startup_recovery_failures
    monkeypatch.setattr(supervisor.store, "_startup_pages", lambda *args, **kwargs: iter([]))
    # An empty census is a successful pass through the real dispatch boundary.
    await supervisor._dispatch_queued_conversations()
    assert not supervisor.startup_recovery_failures
    assert supervisor.startup_recovery_history[-1]["error"].endswith("conversation census unavailable")


@pytest.mark.regression
def test_diagnostic_window_eviction_cannot_hide_current_failure(lattice_env):
    supervisor = ExecutionSupervisor(lattice_env["store"])
    unresolved = {"error":"still undispatched"}
    supervisor._startup_failed("batch", unresolved)
    for n in range(40):
        supervisor._startup_failed("observations", {"error":f"old worker failure {n}"})
    supervisor._set_startup_recovery_state("observations", "ready")
    assert len(supervisor.startup_recovery_history) == 32
    assert unresolved not in supervisor.startup_recovery_history
    assert supervisor.startup_recovery_failures == [unresolved]
    assert len(supervisor.startup_recovery_status) == 3


@pytest.mark.regression
@pytest.mark.asyncio
async def test_hint_retry_rechecks_other_unresolved_attempts(lattice_env, monkeypatch):
    supervisor = ExecutionSupervisor(lattice_env["store"])
    supervisor._startup_failed("observations", {"attempt_id":"broken", "error":"old error"})
    monkeypatch.setattr(supervisor.store, "observation_attempt_page", lambda cursor, **kw: [{"cursor":1,"attempt_id":"broken"}] if cursor == 0 else [])
    monkeypatch.setattr(ObservationStore, "index_failed", lambda *a: None)
    visited = []
    def quantum(attempt):
        visited.append(attempt)
        if attempt == "broken":
            raise OSError("still broken")
        return False
    monkeypatch.setattr(supervisor, "_index_terminal_attempt", quantum)
    supervisor._schedule_observation("healthy-hint")
    supervisor._ensure_recovery_worker()
    await supervisor.wait_observation_idle()
    assert "healthy-hint" in visited and "broken" in visited
    assert supervisor.startup_recovery_failures == [{"attempt_id":"broken", "error":"OSError: still broken"}]
    await supervisor.stop()


@pytest.mark.regression
@pytest.mark.parametrize("change", ["same-size", "shorter"])
def test_fixture_identity_rejects_wrong_bytes(monkeypatch, change):
    original = Path.read_bytes
    def wrong_fixture(path):
        raw = original(path)
        if path.name == "provider-partial-messages.jsonl":
            return raw.replace(b"text_delta", b"text_deltX", 1) if change == "same-size" else raw[:-1]
        return raw
    monkeypatch.setattr(Path, "read_bytes", wrong_fixture)
    with pytest.raises(AssertionError):
        fixture_bytes()


@pytest.mark.regression
@pytest.mark.asyncio
@pytest.mark.parametrize("component", ["batch", "conversations"])
async def test_deferred_pass_is_pending_and_keeps_unresolved_error(lattice_env, monkeypatch, component):
    from lattice.maintenance import MaintenanceDeferred
    supervisor = ExecutionSupervisor(lattice_env["store"])
    error = {"error":"unresolved earlier census"}
    supervisor._startup_failed(component, error)
    row = {"invocation_id":"inv", "conversation_id":"conv", "round_id":"round", "batch_id":"batch", "spec_id":"spec"}
    monkeypatch.setattr(supervisor.store, "_startup_pages", lambda *a, **kw: iter([[row]]))
    monkeypatch.setattr("lattice.historical_restore.is_historical", lambda *a: False)
    async def defer(*a, **kw):
        raise MaintenanceDeferred({'phase':'frozen'}, "test census")
    if component == "batch":
        monkeypatch.setattr(supervisor, "execute", defer)
        async def no_conversations():
            pass
        monkeypatch.setattr(supervisor, "_dispatch_queued_conversations", no_conversations)
        await supervisor.dispatch_pending()
    else:
        monkeypatch.setattr("lattice.conversation_service.ConversationService.dispatch", defer)
        await supervisor._dispatch_queued_conversations()
    assert supervisor.startup_recovery_status[component]["state"] == "pending"
    assert supervisor.startup_recovery_failures == [error]
