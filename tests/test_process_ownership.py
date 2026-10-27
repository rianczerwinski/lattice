"""Owned real process groups must stop even without inherited output pipes."""

import errno
import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

import lattice.execution.process as process


@pytest.fixture
def cleanup_clock(monkeypatch):
    # Substitute only this module's clock; subprocess and real FIFO checks keep
    # their own clocks. Advancing on sleep makes the deadline independently
    # observable without making persistent refusal cases wait in real time.
    clock = SimpleNamespace(now=0.0, sleeps=[])

    def sleep(seconds):
        assert 0 < seconds <= process.OUTPUT_BATCH_SECONDS
        clock.sleeps.append(seconds)
        clock.now += seconds

    monkeypatch.setattr(process, "time", SimpleNamespace(monotonic=lambda: clock.now, sleep=sleep))
    return clock


@pytest.mark.regression
def test_kill_refusal_after_owned_group_disappears_is_completed(monkeypatch):
    # Reap an actual owned session; signal-zero must consult the real kernel,
    # independently of the injected escalation refusal.
    proc = subprocess.Popen([sys.executable, "-c", "pass"], start_new_session=True)
    assert proc.wait(timeout=5) == 0
    real_killpg = os.killpg
    calls = []

    def refuse_escalation(group, sig):
        assert group == proc.pid
        calls.append(sig)
        if sig == signal.SIGKILL:
            raise PermissionError(errno.EPERM, "planted escalation refusal")
        return real_killpg(group, sig)

    monkeypatch.setattr(process.os, "killpg", refuse_escalation)
    process.terminate_process_group(proc)
    assert calls == [signal.SIGTERM, signal.SIGKILL, 0]
    assert proc.returncode == 0


@pytest.mark.contract
@pytest.mark.parametrize("observation", ["present", "denied", "unavailable"])
def test_kill_refusal_preserved_for_present_or_unknown_group(monkeypatch, cleanup_clock, observation):
    refusal = PermissionError(errno.EPERM, "planted escalation refusal")
    calls = []
    probe_times = []
    observation_error = (PermissionError(errno.EPERM, "probe denied") if observation == "denied"
                         else OSError(errno.EIO, "probe unavailable"))

    def signal_group(group, sig):
        assert group == 12345  # Entirely substituted: never signal this PID.
        calls.append(sig)
        if sig == signal.SIGKILL:
            raise refusal
        if sig == 0:
            probe_times.append(cleanup_clock.now)
            if observation != "present":
                raise observation_error

    proc = SimpleNamespace(pid=12345, wait=lambda **kwargs: 0, poll=lambda: 0)
    monkeypatch.setattr(process.os, "killpg", signal_group)
    with pytest.raises(PermissionError) as caught:
        process.terminate_process_group(proc)
    assert caught.value is refusal, "a present or unknown group must retain the original refusal"
    assert calls[:2] == [signal.SIGTERM, signal.SIGKILL]
    assert calls[2:] == [0] * len(probe_times), "observation must never repeat destructive signals"
    assert len(probe_times) > 1
    assert all(0 <= instant < 2.0 for instant in probe_times)
    assert cleanup_clock.now == pytest.approx(2.0), "persistent uncertainty must exhaust, never reset, the existing grace"
    if observation != "present":
        assert caught.value.__cause__ is observation_error


@pytest.mark.regression
@pytest.mark.parametrize("observation", ["present", "denied", "unavailable"])
def test_kill_refusal_waits_for_kernel_disappearance_within_existing_grace(monkeypatch, cleanup_clock, observation):
    refusal = PermissionError(errno.EPERM, "planted escalation refusal")
    calls, probes, wait_budgets = [], [], []

    def signal_group(group, sig):
        assert group == 12345  # No real process is signaled by this fixture.
        calls.append(sig)
        if sig == signal.SIGKILL:
            cleanup_clock.now += 0.5  # Time inside escalation consumes grace.
            raise refusal
        if sig == 0:
            probes.append(cleanup_clock.now)
            if cleanup_clock.now >= 0.6:
                raise ProcessLookupError(errno.ESRCH, "group finished termination")
            if observation == "denied":
                raise PermissionError(errno.EPERM, "transient probe denial")
            if observation == "unavailable":
                raise OSError(errno.EIO, "transient probe failure")

    proc = SimpleNamespace(pid=12345, wait=lambda **kwargs: wait_budgets.append(kwargs["timeout"]), poll=lambda: 0)
    monkeypatch.setattr(process.os, "killpg", signal_group)
    process.terminate_process_group(proc)
    assert calls[:2] == [signal.SIGTERM, signal.SIGKILL]
    assert calls[2:] == [0] * len(probes), "completion may repeat observation only"
    assert len(probes) > 1 and probes[0] == 0.5
    assert 0.6 <= probes[-1] < 2.0, "completion requires the later ESRCH observation"
    assert wait_budgets == pytest.approx([2.0, 2.0 - cleanup_clock.now]), "reaping must share the post-escalation deadline"


@pytest.mark.contract
@pytest.mark.parametrize("slow_stage", ["escalation", "observation"])
def test_refused_escalation_cannot_restart_an_expired_cleanup_grace(monkeypatch, cleanup_clock, slow_stage):
    refusal = PermissionError(errno.EPERM, "planted slow escalation refusal")
    calls = []

    def signal_group(group, sig):
        assert group == 12345
        calls.append(sig)
        if sig == signal.SIGKILL:
            if slow_stage == "escalation":
                cleanup_clock.now += 2.25
            raise refusal
        if sig == 0:
            cleanup_clock.now += 2.25
            raise ProcessLookupError(errno.ESRCH, "absence observed too late")

    proc = SimpleNamespace(pid=12345, wait=lambda **kwargs: 0, poll=lambda: 0)
    monkeypatch.setattr(process.os, "killpg", signal_group)
    with pytest.raises(PermissionError) as caught:
        process.terminate_process_group(proc)
    assert caught.value is refusal
    assert calls == [signal.SIGTERM, signal.SIGKILL] + ([0] if slow_stage == "observation" else []), "expired grace cannot admit a late probe or new signals"
    assert cleanup_clock.sleeps == []


@pytest.mark.contract
@pytest.mark.parametrize("leader_live, error_number", [(True, errno.EPERM), (False, errno.EACCES)])
def test_completion_probe_cannot_clear_live_leader_or_other_authorization_error(monkeypatch, leader_live, error_number):
    refusal = PermissionError(error_number, "planted escalation refusal")
    calls = []

    def signal_group(group, sig):
        assert group == 12345
        calls.append(sig)
        if sig == signal.SIGKILL:
            raise refusal
        if sig == 0:
            raise ProcessLookupError(errno.ESRCH, "planted absent group")

    proc = SimpleNamespace(pid=12345, wait=lambda **kwargs: 0,
                           poll=lambda: None if leader_live else 0,
                           kill=lambda: calls.append("leader kill"))
    monkeypatch.setattr(process.os, "killpg", signal_group)
    with pytest.raises(PermissionError) as caught:
        process.terminate_process_group(proc)
    assert caught.value is refusal
    assert calls == [signal.SIGTERM, signal.SIGKILL] + (["leader kill"] if leader_live else [])


@pytest.fixture
def owned_processes(monkeypatch):
    """Retain exact fixture-created session leaders for failure-safe cleanup."""
    real_popen = subprocess.Popen
    owned = []

    def spawn(*args, **kwargs):
        child = real_popen(*args, **kwargs)
        assert kwargs.get("start_new_session") is True
        owned.append(child)
        return child

    monkeypatch.setattr(process.subprocess, "Popen", spawn)
    try:
        yield owned
    finally:
        for child in owned:
            try:
                os.killpg(child.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            child.wait(timeout=3)


@pytest.mark.regression
@pytest.mark.parametrize("ending", ["cancel", "timeout", "leader_exit"])
def test_redirected_term_resistant_descendant_cannot_continue_after_return(tmp_path: Path, owned_processes, ending):
    ready, trigger, survived = (tmp_path / name for name in ("ready", "trigger", "survived"))
    descendant = "\n".join([
        "import signal,sys,time",
        "from pathlib import Path",
        "signal.signal(signal.SIGTERM, signal.SIG_IGN)",
        "Path(sys.argv[1]).touch()",
        "while not Path(sys.argv[2]).exists(): time.sleep(0.005)",
        "Path(sys.argv[3]).touch()",
    ])
    leader = "\n".join([
        "import subprocess,sys,time",
        "from pathlib import Path",
        "subprocess.Popen([sys.executable, '-c', sys.argv[1], *sys.argv[2:5]], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)",
        "while not Path(sys.argv[2]).exists(): time.sleep(0.005)",
        "print('descendant-ready', flush=True)",
        "if sys.argv[5] != 'leader_exit': time.sleep(30)",
    ])
    cancel = threading.Event()

    def observe(channel, chunk):
        if ending == "cancel" and channel == "stdout" and b"descendant-ready" in chunk:
            cancel.set()

    command = [sys.executable, "-c", leader, descendant, str(ready), str(trigger), str(survived), ending]
    if ending == "leader_exit":
        assert process.run_bounded(command, timeout=3, on_chunk=observe).returncode == 0
    else:
        error = process.ProcessCancelled if ending == "cancel" else subprocess.TimeoutExpired
        with pytest.raises(error):
            process.run_bounded(command, timeout=1, cancel_event=cancel, on_chunk=observe)
    assert ready.exists(), "the resistant descendant must be ready before the terminal condition"
    trigger.touch()
    deadline = time.monotonic() + 0.3
    while not survived.exists() and time.monotonic() < deadline:
        time.sleep(0.005)
    assert not survived.exists(), "an owned descendant performed work after run_bounded returned"
    assert all(child.poll() is not None for child in owned_processes)


@pytest.mark.regression
@pytest.mark.parametrize("fault", ["read", "projection"])
def test_sidecar_failure_stops_closed_pipe_provider_and_watchdog(tmp_path: Path, owned_processes, monkeypatch, fault):
    sidecar = tmp_path / "native-sidecar"
    if fault == "projection":
        def fail_projection(*args):
            raise OSError("planted sidecar projection failure")

        monkeypatch.setattr(process, "observe_sidecar", fail_projection)
    child = "\n".join([
        "import os,sys,time",
        "from pathlib import Path",
        "os.close(1); os.close(2)",
        "path=Path(sys.argv[1])",
        "path.mkdir() if sys.argv[2]=='read' else path.write_bytes(b'evidence')",
        "time.sleep(30)",
    ])
    expected = IsADirectoryError if fault == "read" else OSError
    with pytest.raises(expected):
        process.run_bounded([sys.executable, "-c", child, str(sidecar), fault], timeout=3, stdout_journal=tmp_path / "stdout.log", stderr_journal=tmp_path / "stderr.log", observed_files={"native": sidecar})
    assert sidecar.exists(), "the error must arise after the provider closes its output pipes"
    assert len(owned_processes) == 2
    assert all(child.poll() is not None for child in owned_processes), "sidecar failure left the provider or watchdog running"
