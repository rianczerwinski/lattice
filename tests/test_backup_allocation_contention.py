"""Ledger contention keeps resource checks active without recursive acquisition."""
from lattice.file_birth import fstat as allocation_fstat

from contextlib import contextmanager
import fcntl
import os
import time
from types import SimpleNamespace

import pytest

from lattice import backup_allocation as allocation, snapshot_index
from lattice.repository_operation import operation
from lattice.snapshot_index import JobResources, SnapshotCancelled, SnapshotResourceRefusal


@pytest.fixture(autouse=True)
def forbid_native_dispatch(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("contention regression attempted native dispatch")
    monkeypatch.setattr(allocation.subprocess, "Popen", forbidden)
    monkeypatch.setattr(allocation.subprocess, "run", forbidden)
    monkeypatch.setattr(allocation, "native_unlinked", forbidden)


@pytest.fixture
def observed(tmp_path):
    repository, control = tmp_path / "repository", tmp_path / "control"
    repository.mkdir()
    control.mkdir()
    resources = JobResources(max_spool_bytes=32 * 1024 * 1024)
    with operation(repository) as lease:
        with allocation.observed_operation(repository, control, lease,
                execution="contention", resources=resources, min_free_bytes=1) as ledger:
            yield ledger, resources


@contextmanager
def peer_lock(ledger):
    # A distinct open description exercises the actual kernel lock used by a
    # peer process, without launching a process or substituting flock behavior.
    descriptor = os.open(ledger.home / "ledger.lock", os.O_RDWR)
    fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
    try:
        yield descriptor
    finally:
        os.close(descriptor)


def clock_during_wait(monkeypatch, after_sleep=lambda count: None):
    now, sleeps = [time.monotonic() + 1.0], []
    def sleep(seconds):
        assert seconds == 0.01
        # Advance a quarter second per wait; the real six-second threshold is
        # unchanged, while the test never needs a six-second wall-clock wait.
        now[0] += 0.25
        sleeps.append(seconds)
        after_sleep(len(sleeps))
    clock = SimpleNamespace(monotonic=lambda: now[0], sleep=sleep)
    monkeypatch.setattr(allocation, "time", clock)
    monkeypatch.setattr(snapshot_index, "time", clock)
    return now, sleeps


def test_sustained_contention_refuses_at_original_freshness_and_retains_spill(observed, tmp_path, monkeypatch):
    ledger, resources = observed
    spill = tmp_path / "recorded-spill"
    spill.write_bytes(b"s" * 65536)
    statements = []
    ledger.db.set_trace_callback(statements.append)
    with spill.open("rb") as stream, monkeypatch.context() as scoped:
        descriptor = stream.fileno()
        original_fstat = os.fstat
        info = allocation_fstat(descriptor)
        identity = (info.st_dev, info.st_ino, allocation.birth(info))
        amount = allocation.allocation(info)
        def fstat(fd):
            info = original_fstat(fd)
            if fd != descriptor:
                return info
            fields = {name: getattr(info, name) for name in dir(info) if name.startswith("st_")}
            fields["st_nlink"] = 0  # Recorded spill; no fixture is unlinked.
            return SimpleNamespace(**fields)
        scoped.setattr(os, "fstat", fstat)
        now, sleeps = clock_during_wait(scoped)
        began = now[0]
        before_samples = resources.samples
        with peer_lock(ledger):
            with pytest.raises(SnapshotResourceRefusal, match="serialization unavailable/stale"):
                ledger.tick(force=True)
        assert ledger.freshness <= now[0] - began < ledger.freshness + 0.25
        assert len(sleeps) == 24
        assert resources.samples - before_samples >= 24
        assert statements == [], "observer callback entered SQL without the peer lock"
        assert ledger.pending_anonymous[identity] == amount
        assert not ledger.waiting and ledger._depth == 0
    # The spill descriptor has closed before acquisition: a new empty resource
    # observation must not erase the high water captured during the refusal.
    ledger.tick(force=True)
    row = ledger.db.execute("SELECT amount FROM growth WHERE dev=? AND ino=? AND birth=?", identity).fetchone()
    assert row == (amount,)
    assert ledger.last["domains"]["metadata"]["positive_growth_bytes"] >= amount
    assert not ledger.pending_anonymous


def test_eventual_acquisition_keeps_original_wait_and_persists_closed_spill(observed, tmp_path, monkeypatch):
    ledger, resources = observed
    spill = tmp_path / "recorded-eventual-spill"
    spill.write_bytes(b"e" * 98304)
    with spill.open("rb") as stream, peer_lock(ledger) as peer, monkeypatch.context() as scoped:
        descriptor = stream.fileno()
        original_fstat = os.fstat
        info = allocation_fstat(descriptor)
        identity = (info.st_dev, info.st_ino, allocation.birth(info))
        amount = allocation.allocation(info)
        def fstat(fd):
            info = original_fstat(fd)
            if fd != descriptor:
                return info
            fields = {name: getattr(info, name) for name in dir(info) if name.startswith("st_")}
            fields["st_nlink"] = 0
            return SimpleNamespace(**fields)
        scoped.setattr(os, "fstat", fstat)
        def release(count):
            if count == 1:
                stream.close()
            if count == 3:
                fcntl.flock(peer, fcntl.LOCK_UN)
        now, sleeps = clock_during_wait(scoped, release)
        began = now[0]
        before_samples = resources.samples
        ledger.tick(force=True)
        assert len(sleeps) == 3 and now[0] - began == 0.75
        assert resources.samples - before_samples >= 4
        assert ledger.last["state"] == "complete"
        assert ledger.db.execute("SELECT amount FROM growth WHERE dev=? AND ino=? AND birth=?", identity).fetchone() == (amount,)
        assert ledger.last["domains"]["metadata"]["positive_growth_bytes"] >= amount
        assert not ledger.pending_anonymous
        assert not ledger.waiting and ledger._depth == 0


@pytest.mark.parametrize("constraint", ["cancel", "deadline", "floor"])
def test_wait_preserves_resource_refusals(observed, monkeypatch, constraint):
    ledger, resources = observed
    with peer_lock(ledger), monkeypatch.context() as scoped:
        now, sleeps = clock_during_wait(scoped)
        if constraint == "cancel":
            scoped.setattr(resources, "cancel", lambda: True)
            error, message = SnapshotCancelled, "cancelled"
        elif constraint == "deadline":
            scoped.setattr(resources, "deadline", now[0] - 1)
            error, message = SnapshotResourceRefusal, "deadline exceeded"
        else:
            scoped.setattr(allocation.shutil, "disk_usage", lambda path: SimpleNamespace(free=0))
            error, message = SnapshotResourceRefusal, "operating reserve breached"
        with pytest.raises(error, match=message):
            ledger.tick(force=True)
        assert sleeps == []
        assert not ledger.waiting and ledger._depth == 0
