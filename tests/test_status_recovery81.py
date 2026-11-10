"""A finite census resolves hinted errors only after visiting the failed work."""
import pytest
from fastapi.testclient import TestClient

from lattice.observations import ObservationStore
from lattice.server import create_app
from test_provider_evidence import prepared, event_payloads


@pytest.mark.regression
@pytest.mark.parametrize("failure_kind", ["exception", "retained-state"])
def test_hint_failure_recovers_in_same_worker_without_external_kick(
    lattice_env, tmp_path, monkeypatch, failure_kind
):
    app = create_app(lattice_env["config"])
    supervisor = app.state.supervisor
    with TestClient(app) as client:
        client.portal.call(supervisor.wait_observation_idle)
        _, attempt, _, _ = prepared(lattice_env, tmp_path)
        supervisor.boot_id = supervisor.store.get_attempt(attempt)["owner_boot_id"]
        obs = ObservationStore(supervisor.store)
        obs.append(attempt, "stdout", b'{"type":"turn.started"}\n', index=False)
        original = ObservationStore.reindex
        calls = []

        def transient(self, attempt_id, channel, **kwargs):
            calls.append(attempt_id)
            if len(calls) == 1:
                if failure_kind == "exception":
                    raise OSError("transient A")
                self.index_failed(attempt_id, channel, OSError("transient A"))
                return
            return original(self, attempt_id, channel, **kwargs)

        monkeypatch.setattr(ObservationStore, "reindex", transient)

        async def one_kick():
            supervisor._recovery_scan = True
            supervisor._schedule_observation(attempt)
            supervisor._ensure_recovery_worker()
            worker = supervisor._recovery_work
            await supervisor.wait_observation_idle()
            assert supervisor._recovery_work is worker

        client.portal.call(one_kick)
        assert calls == [attempt, attempt]
        assert obs.index_status(attempt)["state"] == "complete"
        health = client.get("/api/health").json()
        assert health["conversation_ready"] is True, health
        assert health["durable_run_ready"] is True
        assert health["startup_recovery_failures"] == []
        assert health["startup_recovery_status"]["observations"]["state"] == "ready"
        # Diagnostic receipts survive even when current health recovers.
        assert event_payloads(supervisor.store, attempt, "attempt.index-state")[-1]["error"] == "OSError: transient A"
        if failure_kind == "exception":
            assert health["startup_recovery_history"][-1]["attempt_id"] == attempt
        status = supervisor.observation_work_status()
        assert status["queued"] == 0 and status["discovery_pending"] is False
        assert status["active"] is None
        assert status["quanta"] >= 2


@pytest.mark.regression
@pytest.mark.parametrize("recover_a", [False, True])
def test_success_cannot_clear_another_unresolved_attempt(
    lattice_env, tmp_path, monkeypatch, recover_a
):
    app = create_app(lattice_env["config"])
    supervisor = app.state.supervisor
    with TestClient(app) as client:
        client.portal.call(supervisor.wait_observation_idle)
        _, a, _, _ = prepared(lattice_env, tmp_path / "a", conversation_key="recovery-A")
        _, b, _, _ = prepared(lattice_env, tmp_path / "b", conversation_key="recovery-B")
        supervisor.boot_id = supervisor.store.get_attempt(a)["owner_boot_id"]
        obs = ObservationStore(supervisor.store)
        for attempt in (a, b):
            obs.append(attempt, "stdout", b'{"type":"turn.started"}\n', index=False)
        original = ObservationStore.reindex
        visits = []

        def index(self, attempt, channel, **kwargs):
            visits.append(attempt)
            # A-fails/B-succeeds, and A-recovers/B-remains-failed.
            if (attempt == a and (not recover_a or visits.count(a) == 1)
                    or attempt == b and recover_a):
                raise OSError("unresolved " + attempt)
            return original(self, attempt, channel, **kwargs)

        monkeypatch.setattr(ObservationStore, "reindex", index)
        # Page size one also exercises census exhaustion across page boundaries.
        original_page = supervisor.store.observation_attempt_page
        monkeypatch.setattr(supervisor.store, "observation_attempt_page",
                            lambda cursor, **kw: original_page(cursor, limit=1, **kw))

        async def one_kick():
            supervisor._recovery_scan = True
            supervisor._schedule_observation(a)
            if recover_a:
                supervisor._schedule_observation(b)
            supervisor._ensure_recovery_worker()
            await supervisor.wait_observation_idle()

        client.portal.call(one_kick)
        unresolved = b if recover_a else a
        healthy = a if recover_a else b
        assert obs.index_status(healthy)["state"] == "complete"
        assert obs.index_status(unresolved)["state"] == "failed"
        health = client.get("/api/health").json()
        assert health["conversation_ready"] is False, health
        assert health["startup_recovery_status"]["observations"]["state"] == "failed"
        assert health["startup_recovery_failures"][0]["attempt_id"] == unresolved
        assert health["startup_recovery_history"]
        status = supervisor.observation_work_status()
        assert status["queued"] == 0 and status["discovery_pending"] is False
        assert len(visits) <= 6, visits


@pytest.mark.regression
def test_hint_repairs_an_already_visited_census_row_without_external_kick(
    lattice_env, tmp_path, monkeypatch
):
    app = create_app(lattice_env["config"])
    supervisor = app.state.supervisor
    with TestClient(app) as client:
        client.portal.call(supervisor.wait_observation_idle)
        _, a, _, _ = prepared(lattice_env, tmp_path / "a", conversation_key="recovery-A")
        _, b, _, _ = prepared(lattice_env, tmp_path / "b", conversation_key="recovery-B")
        supervisor.boot_id = supervisor.store.get_attempt(a)["owner_boot_id"]
        obs = ObservationStore(supervisor.store)
        for attempt in (a, b):
            obs.append(attempt, "stdout", b'{"type":"turn.started"}\n', index=False)
        original = ObservationStore.reindex
        visits = []

        def index(self, attempt, channel, **kwargs):
            visits.append(attempt)
            if visits == [a]:
                raise OSError("census A transient")
            result = original(self, attempt, channel, **kwargs)
            if attempt == b:
                supervisor._schedule_observation(a)
            return result

        monkeypatch.setattr(ObservationStore, "reindex", index)

        async def one_kick():
            supervisor._recovery_scan = True
            supervisor._ensure_recovery_worker()
            worker = supervisor._recovery_work
            await supervisor.wait_observation_idle()
            assert supervisor._recovery_work is worker

        client.portal.call(one_kick)
        assert visits == [a, b, a]
        assert all(obs.index_status(attempt)["state"] == "complete" for attempt in (a, b))
        health = client.get("/api/health").json()
        assert health["conversation_ready"] is True, health
        assert health["startup_recovery_failures"] == []
        assert health["startup_recovery_history"][-1]["attempt_id"] == a
        status = supervisor.observation_work_status()
        assert status["discovered"] == 4  # Two finite passes, no retry loop.
        assert status["queued"] == 0 and status["discovery_pending"] is False
