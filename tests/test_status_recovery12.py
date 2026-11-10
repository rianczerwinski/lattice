"""A yielded legacy import must settle failure before an explicit retry."""
import asyncio

import pytest

from lattice.observations import ObservationStore
from lattice.supervisor import ExecutionSupervisor
from test_provider_evidence import prepared, event_payloads


@pytest.mark.regression
@pytest.mark.asyncio
@pytest.mark.parametrize("entry", ["census", "hint"])
async def test_persistent_legacy_continuation_settles_then_retries_pinned_receipt(
    lattice_env, tmp_path, monkeypatch, entry
):
    store = lattice_env["store"]
    obs = ObservationStore(store)
    _, broken, root, _ = prepared(
        lattice_env, tmp_path / "a", legacy=True,
        runs_dir=lattice_env["config"].runs, conversation_key="legacy-A"
    )
    _, healthy, peer_root, _ = prepared(
        lattice_env, tmp_path / "b", legacy=True,
        runs_dir=lattice_env["config"].runs, conversation_key="legacy-B"
    )
    raw = b'{"type":"turn.started"}\n'
    (root / "stdout.log").write_bytes(raw)
    (peer_root / "stdout.log").write_bytes(raw)
    store.reconcile_orphans("pin-before-recovery")
    pinned = obs.legacy_recovery_status(broken)
    assert pinned["state"] == "pending"
    supervisor = ExecutionSupervisor(store)
    original_index = supervisor._index_terminal_attempt
    visits = []
    budget_exhausted = []

    def bounded_quantum(attempt):
        visits.append(attempt)
        # Deterministic regression fence: the old renewal loop cannot hang
        # pytest or its executor shutdown. Cancellation is not a passing idle.
        if len(visits) > 16:
            budget_exhausted.append(True)
            supervisor._stopping = True
            supervisor._recovery_stop.set()
            return False
        return original_index(attempt)

    monkeypatch.setattr(supervisor, "_index_terminal_attempt", bounded_quantum)
    real_append = ObservationStore.append
    failures = []

    def fail_append(self, attempt, *args, **kwargs):
        if attempt == broken:
            failures.append(attempt)
            raise OSError("persistent legacy admission failure")
        return real_append(self, attempt, *args, **kwargs)

    monkeypatch.setattr(ObservationStore, "append", fail_append)
    # One-row pages retain the actual discovery/continuation interleaving.
    original_page = store.observation_attempt_page
    monkeypatch.setattr(store, "observation_attempt_page",
                        lambda cursor, **kw: original_page(cursor, limit=1, **kw))

    async def join():
        await asyncio.wait_for(asyncio.shield(supervisor._recovery_work), timeout=10)
        assert not budget_exhausted, "failed continuation renewed its census"
        await asyncio.wait_for(supervisor.wait_observation_idle(), timeout=10)

    try:
        if entry == "census":
            supervisor._recovery_scan = True
        else:
            supervisor._schedule_observation(broken)
            supervisor._schedule_observation(healthy)
        supervisor._ensure_recovery_worker()
        await join()
        assert failures, "fixture never reached append after verification yield"
        assert obs.legacy_recovery_status(broken)["state"] == "failed"
        assert obs.index_status(broken)["state"] == "failed"
        assert obs.legacy_recovery_status(healthy)["state"] == "completed"
        assert obs.index_status(healthy)["state"] == "complete"
        state = supervisor.startup_recovery_status["observations"]
        assert state["state"] == "failed" and "persistent legacy" in state["error"]
        work = supervisor.observation_work_status()
        assert work["queued"] == 0 and not work["discovery_pending"]
        assert work["active"] is None and not work["stopped"]
        assert work["legacy_streams"] == 0 and work["queue_highwater"] <= 32
        assert not supervisor._recovery_pending
        assert supervisor._recovery_queue.unfinished_tasks == 0

        # Retry on the same supervisor. New raw bytes cannot enlarge the
        # authority already pinned before the failed import.
        history = supervisor.startup_recovery_history
        (root / "stdout.log").write_bytes(raw + b"future unadmitted tail")
        monkeypatch.setattr(ObservationStore, "append", real_append)
        visits.clear()
        supervisor._schedule_observation(broken)
        supervisor._ensure_recovery_worker()
        await join()
        recovered = obs.legacy_recovery_status(broken)
        assert recovered["state"] == "completed"
        for key in pinned.keys() - {"state", "receipt_seq", "error"}:
            assert recovered[key] == pinned[key]
        assert obs.bytes(broken, "stdout") == raw
        assert obs.index_status(broken)["state"] == "complete"
        assert supervisor.startup_recovery_status["observations"]["state"] == "ready"
        assert supervisor.startup_recovery_failures == []
        assert supervisor.startup_recovery_history == history
        receipts = event_payloads(store, broken, "attempt.legacy-recovery")
        assert [p["state"] for p in receipts] == ["pending", "failed", "completed"]
    finally:
        supervisor._recovery_stop.set()
        await supervisor.stop()


@pytest.mark.regression
@pytest.mark.parametrize("order", ["continuation-first", "external-first"])
def test_coalesced_external_request_still_revalidates_census(lattice_env, monkeypatch, order):
    supervisor = ExecutionSupervisor(lattice_env["store"])
    supervisor._startup_failed("observations", {"error": "old census failure"})
    pages = []

    def page(cursor, **kwargs):
        pages.append(cursor)
        return []

    monkeypatch.setattr(supervisor.store, "observation_attempt_page", page)
    monkeypatch.setattr(supervisor, "_index_terminal_attempt", lambda attempt: False)
    flags = [True, False] if order == "continuation-first" else [False, True]
    for flag in flags:
        supervisor._schedule_observation("same-row", continuation=flag)
    assert supervisor.observation_work_status()["queued"] == 1
    supervisor._reconcile_observations()
    assert pages == [0], "coalescing swallowed the fresh recovery request"
    assert supervisor.startup_recovery_status["observations"]["state"] == "ready"
    assert supervisor._recovery_queue.unfinished_tasks == 0
    assert not supervisor._recovery_pending
