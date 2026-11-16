from __future__ import annotations

import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

import pytest

from ops.source_verification import CHECKPOINT_ENV, _completed, _terminal, run_pytest, verification_binding, status


def fixture(tmp_path: Path, code: str):
    root = tmp_path / "source"
    root.mkdir()
    (root / "pytest.ini").write_text("[pytest]\n")
    (root / "test_sample.py").write_text(code)
    return root


def environment(monkeypatch):
    # Child tests run ordinary pytest, with this source plugin on its import path.
    monkeypatch.setenv("PYTHONPATH", str(Path(__file__).parents[1]))
    monkeypatch.delenv("PYTEST_ADDOPTS", raising=False)


def test_completed_tests_are_reused_but_failed_tests_are_retried(tmp_path, monkeypatch):
    environment(monkeypatch)
    root = fixture(tmp_path, '''from pathlib import Path
def test_pass():
    with open("dispatches", "a") as f: f.write("pass\\n")
def test_retry(tmp_path):
    with open("dispatches", "a") as f: f.write("retry\\n")
    (tmp_path / "retained.txt").write_text("native failure evidence")
    Path("fixture-location").write_text(str(tmp_path))
    assert Path("allow").exists()
''')
    binding = {"fixture": "unchanged"}
    with pytest.raises(RuntimeError, match="gate failed"):
        run_pytest(root, Path(sys.executable), binding)
    prior_fixture = Path((root / "fixture-location").read_text())
    bank = next((root / ".pytest_cache/lattice-source").iterdir())
    assert prior_fixture.is_relative_to(bank / "temporary")
    (root / "allow").touch()
    home = run_pytest(root, Path(sys.executable), binding)
    assert (prior_fixture / "retained.txt").read_text() == "native failure evidence"
    assert (root / "dispatches").read_text().splitlines() == ["pass", "retry", "retry"]
    summary = json.loads((home / "summary.json").read_bytes())
    assert (summary["collected"], summary["reused"], summary["remaining"]) == (2, 1, 0)
    run_pytest(root, Path(sys.executable), binding)
    assert (root / "dispatches").read_text().splitlines() == ["pass", "retry", "retry"]
    # A changed verification context cannot borrow old passed outcomes.
    run_pytest(root, Path(sys.executable), {"fixture": "changed"})
    assert (root / "dispatches").read_text().splitlines()[-2:] == ["pass", "retry"]


def test_collection_drift_cannot_be_hidden_by_saved_pass(tmp_path, monkeypatch):
    environment(monkeypatch)
    root = fixture(tmp_path, "def test_old(): pass\n")
    run_pytest(root, Path(sys.executable), {"fixture": 1})
    (root / "test_sample.py").write_text("def test_new_collection_member(): pass\n")
    with pytest.raises(RuntimeError, match="gate failed"):
        run_pytest(root, Path(sys.executable), {"fixture": 1})


def test_real_process_kill_retains_only_completed_tests(tmp_path, monkeypatch):
    environment(monkeypatch)
    root = fixture(tmp_path, '''from pathlib import Path
import time
def test_first():
    with open("dispatches", "a") as f: f.write("first\\n")
def test_pending():
    Path("entered").touch()
    while not Path("release").exists(): time.sleep(.01)
    with open("dispatches", "a") as f: f.write("pending\\n")
''')
    home = root / "checkpoint"
    home.mkdir()
    command = [sys.executable, "-m", "pytest", "-q", "-p", "ops.source_verification"]
    output = (root / "first.log").open("wb")
    process = subprocess.Popen(command, cwd=root, env=dict(os.environ, **{CHECKPOINT_ENV: str(home)}), stdout=output, stderr=subprocess.STDOUT)
    try:
        deadline = time.monotonic() + 15
        while not (root / "entered").exists():
            assert process.poll() is None
            assert time.monotonic() < deadline
            time.sleep(.02)
        assert status(home)["ownership_held"] is True
        process.send_signal(signal.SIGKILL)
        assert process.wait(timeout=5) == -signal.SIGKILL
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)
        output.close()
    assert set(_completed(home)) == {"test_sample.py::test_first"}
    assert status(home)["state"] == "interrupted"
    assert status(home)["ownership_held"] is False
    # A torn last append never turns the active test into completed work.
    (home / "attempt-torn.jsonl").write_bytes(b'{"nodeid":"test_sample.py::test_pending"')
    (root / "release").touch()
    second = subprocess.run(command, cwd=root, env=dict(os.environ, **{CHECKPOINT_ENV: str(home)}), capture_output=True, timeout=15)
    assert second.returncode == 0, second.stdout + second.stderr
    assert (root / "dispatches").read_text().splitlines() == ["first", "pending"]
    assert json.loads((home / "summary.json").read_bytes())["reused"] == 1


@pytest.mark.parametrize("phases", [
    [("teardown", "passed")], [("setup", "passed"), ("call", "passed")],
    [("setup", "passed"), ("call", "failed"), ("teardown", "passed")],
    [("setup", "passed"), ("call", "passed"), ("teardown", "failed")],
])
def test_partial_or_failed_outcomes_never_grant_reuse(phases):
    assert not _terminal([{"when": when, "outcome": outcome} for when, outcome in phases])


def test_empty_collection_remains_failure(tmp_path, monkeypatch):
    environment(monkeypatch)
    root = fixture(tmp_path, "# deliberately empty\n")
    with pytest.raises(RuntimeError, match="gate failed"):
        run_pytest(root, Path(sys.executable), {"fixture": "empty"})


def test_teardown_failure_is_not_reused_and_skips_remain_visible(tmp_path, monkeypatch):
    environment(monkeypatch)
    root = fixture(tmp_path, '''import pytest
from pathlib import Path
@pytest.fixture
def cleanup():
    yield
    assert Path("allow").exists()
def test_retry(cleanup):
    with open("dispatches", "a") as f: f.write("call\\n")
@pytest.mark.skip(reason="explicitly unavailable fixture")
def test_unavailable(): pass
''')
    with pytest.raises(RuntimeError, match="gate failed"):
        run_pytest(root, Path(sys.executable), {"fixture": "teardown"})
    (root / "allow").touch()
    home = run_pytest(root, Path(sys.executable), {"fixture": "teardown"})
    assert (root / "dispatches").read_text().splitlines() == ["call", "call"]
    summary = json.loads((home / "summary.json").read_bytes())
    assert summary["skipped"] == 1
    assert summary["reused"] == 1


def test_forged_summary_does_not_substitute_for_test_outcomes(tmp_path, monkeypatch):
    environment(monkeypatch)
    root = fixture(tmp_path, "def test_real(): pass\n")
    home = run_pytest(root, Path(sys.executable), {"fixture": "summary"})
    # Retain the apparently successful summary but remove its outcome evidence.
    for path in home.glob("attempt-*.jsonl"):
        path.write_bytes(b"")
    monkeypatch.setattr(subprocess, "run", lambda *a, **k: subprocess.CompletedProcess([], 0))
    with pytest.raises(RuntimeError, match="incomplete source verification coverage"):
        run_pytest(root, Path(sys.executable), {"fixture": "summary"})


def test_binding_tracks_release_inputs_not_unrelated_journal(tmp_path):
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    source = tmp_path / "code.py"
    source.write_text("value = 1\n")
    subprocess.run(["git", "add", "code.py"], cwd=tmp_path, check=True)
    before = verification_binding(tmp_path, ("code.py",))
    (tmp_path / "journal.md").write_text("An unrelated operator note.\n")
    subprocess.run(["git", "add", "journal.md"], cwd=tmp_path, check=True)
    assert verification_binding(tmp_path, ("code.py",)) == before
    source.write_text("value = 2\n")
    subprocess.run(["git", "add", "code.py"], cwd=tmp_path, check=True)
    assert verification_binding(tmp_path, ("code.py",)) != before
