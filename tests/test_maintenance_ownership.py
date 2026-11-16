"""Negative controls for installer maintenance ownership, ordering, cancellation and recovery.

Every scenario drives the real `install.main` / `--recover` entry paths in a
separate OS process with fake service functions and a temporary data root. No
launchctl, no live data root. Proof limits are listed at the bottom.

These scenarios select the general archive-migration route. The restricted
same-schema route has its own native preservation and recovery scenarios.
"""

from __future__ import annotations

import fcntl
import json
import os
import plistlib
import signal
import sqlite3
import subprocess
import sys
import textwrap
import time
from contextlib import closing, contextmanager
from pathlib import Path

import pytest

from ops import install as deployment
from test_migration_permit import candidate

OPS = Path(deployment.__file__).resolve().parent
SERVICE = deployment.SERVICE_LABEL
BACKUP = deployment.BACKUP_LABEL
CHILDREN = []


def isolate_routes(module, root, monkeypatch):
    """Keep import-time deployment defaults and subprocess inheritance private."""
    home = root / "home"
    axis = root / "axisvi"
    for path in (home, axis / "axis", axis / "sui", root / "tmp"):
        path.mkdir(parents=True, exist_ok=True)
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("AXISVI_ROOT", str(axis))
    monkeypatch.setenv("TMPDIR", str(root / "tmp"))
    for name, path in {
        "AXISVI_ROOT": axis, "DEFAULT_DATA_ROOT": root,
        "DEFAULT_LEGACY_ROOT": root / "legacy", "RUNTIME_ROOT": root,
        "VERSIONS_ROOT": root / "versions", "CURRENT_LINK": root / "current",
        "PREVIOUS_LINK": root / "previous", "SHIM": root / "shim",
        "LAUNCH_AGENTS": root / "agents", "LOG_ROOT": root / "logs",
    }.items():
        monkeypatch.setattr(module, name, path)


@pytest.fixture(autouse=True)
def private_routes(tmp_path, monkeypatch):
    isolate_routes(deployment, tmp_path / "isolation", monkeypatch)


@pytest.fixture(autouse=True)
def reap_test_children():
    yield
    for _root, process in CHILDREN:
        if process.poll() is None:
            process.kill()
        process.wait(timeout=10)
        for stream in (process.stdout, process.stderr):
            if stream is not None:
                stream.close()
    CHILDREN.clear()

HARNESS = textwrap.dedent('''
    import json, os, signal, sys, time, shutil, venv
    from contextlib import closing, contextmanager
    from pathlib import Path
    sys.path.insert(0, str(Path(sys.argv[1]).parent))
    sys.path.insert(0, sys.argv[1])
    import install
    import lattice
    assert Path(lattice.__file__).resolve().is_relative_to(Path(sys.argv[1]).parent.resolve())
    root = Path(sys.argv[2]); plan = json.loads(sys.argv[3]); argv = sys.argv[4:]
    log = root / "calls.jsonl"
    def note(*event):
        with log.open("a") as handle:
            handle.write(json.dumps(list(event)) + "\\n")
    def pause(phase):
        if plan.get("sleep_in") == phase:
            note("sleeping", phase)
            time.sleep(plan.get("sleep_seconds", 60))
    install.DEFAULT_DATA_ROOT = root
    install.LAUNCH_AGENTS = root / "agents"
    install.CURRENT_LINK = root / "current"
    install.PREVIOUS_LINK = root / "previous"
    install.SHIM = root / "shim"
    install.RUNTIME_ROOT = root
    install.VERSIONS_ROOT = root / "versions"
    install.DEFAULT_LEGACY_ROOT = root / "legacy"
    install.LOG_ROOT = root / "logs"
    install.AXISVI_ROOT = root / "axisvi"
    state = root / "launchd.json"
    def loaded():
        return json.loads(state.read_text()) if state.exists() else {}
    def set_loaded(label, value):
        current = loaded(); current[label] = value; state.write_text(json.dumps(current))
    install._job_loaded = lambda label: bool(loaded().get(label))
    def unload(label):
        pause("unload"); note("unload", label); set_loaded(label, False)
    def reload(label, path):
        note("reload", label); set_loaded(label, True)
        if label == install.SERVICE_LABEL:
            pause("reload-service")
    install.unload_job = unload
    install.reload_job = reload
    install.import_source_modules = lambda: None
    install.verify_source = lambda: "rev"
    install.git_revision = lambda _root, **_k: "rev"
    install.migrate_legacy_data = lambda _root: None
    target = root / "versions" / "candidate"; target.mkdir(parents=True, exist_ok=True)
    package = target / "package/lattice"
    package.mkdir(parents=True, exist_ok=True)
    shutil.copytree(Path(sys.argv[1]).parent / "lattice", package, dirs_exist_ok=True, ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
    if not (target / "lattice").exists():
        (target / "lattice").symlink_to(package, target_is_directory=True)
    # The native import preflight uses -I: give it a real private candidate,
    # with only dependencies reused from this test interpreter's environment.
    if not (target / ".venv/pyvenv.cfg").exists():
        venv.EnvBuilder(with_pip=False, symlinks=True).create(target / ".venv")
        site = next((target / ".venv/lib").glob("python*/site-packages"))
        dependencies = [p for p in sys.path if p.endswith("site-packages")]
        (site / "fixture.pth").write_text(str(target / "package") + "\\n" + "\\n".join(dependencies) + "\\n")
    (target / "runtime.json").write_text(json.dumps({"module_locations":{"lattice":str(target/"package/lattice/__init__.py")},"source_trees":{}}))
    # Snapshot qualification and publication permits are outside the ownership
    # claim. Real schema preflight and candidate import binding remain enabled;
    # full catalog/preservation/admission are covered by test_installer_publication.py.
    class SyntheticInputs:
        def __init__(self, **_kwargs): pass
        def file(self, _path): pass
        def tree(self, _path): pass
        def verify(self): pass
        def close(self): pass
    install.QualifiedInputs = SyntheticInputs
    # General-route ownership is the claim here. Current schema-17 fixtures
    # also qualify for the newer local route, whose distinct permit/image
    # boundary is exercised by test_same_schema_publication.py.
    from ops import installer_local_rollback
    installer_local_rollback.selected = lambda _installer: False
    install.installed_tree_inventories = lambda _locations: {}
    install.prepare_upgrade_admission = lambda *_args: None
    install.candidate_provider_profile_catalog = lambda _target: {}
    class SyntheticPermit:
        def __init__(self, target, snapshot, identity, inputs, evidence, catalog, **kwargs):
            self.home = evidence
        def bind_lease(self, _descriptor): pass
        def verify_outcome(self): pass
        def run(self, descriptor):
            # The orphan scenario replaces run with a local shell and needs the
            # actual inherited writer descriptor, independently of qualification.
            install.run([str(target/".venv/bin/python")],pass_fds=(descriptor,))
    install.PublicationPermit = SyntheticPermit
    sys.path.insert(0, str(Path(sys.argv[1]).parent / "tests"))
    from scheduled_fixture import scheduled_sources
    sources = scheduled_sources(root, root / "scheduler")
    install.prepare_scheduled_components(target, sources)
    if "--recover" not in argv:
        argv += ["--scheduled-wrapper", str(sources.wrapper), "--scheduled-storage", str(sources.storage), "--backup-operator-config", str(sources.configuration)]
    install.install_runtime = lambda _revision: target
    install.installed_runtime_version = lambda _target: "0.0.0"
    def backup():
        note("backup"); pause("backup")
        snapshot = root / "backups" / "snap"; snapshot.mkdir(parents=True, exist_ok=True)
        (snapshot / "snapshot.json").write_text(json.dumps({"state_digest": "d0", "schema_version": 1}))
        return snapshot
    install.backup_before_upgrade = backup
    install.verify_candidate_backup = lambda *_a: note("verify-backup")
    install.qualify_candidate_migration = lambda *_a: note("qualify")
    # Bundled-pack validation is outside these ownership assertions and is
    # proven by tests/test_workflow_readiness_boundary.py.
    install.verify_candidate_workflow_packs = lambda *_a: None
    @contextmanager
    def quiescence():
        note("quiescence-enter"); yield; note("quiescence-exit")
    install.upgrade_quiescence = quiescence
    install.live_database_generation = lambda: tuple(plan.get("live_generation", ["d0", 1]))
    class SyntheticIdentity:
        def assert_unchanged(self): pass
        def bind_snapshot(self, _snapshot): pass
        def verify(self): pass
        def close(self): pass
    @contextmanager
    def identity(_target, _snapshot):
        yield SyntheticIdentity()
    install.qualified_cutover_identity = identity
    real_run = install.run
    from ops.installer_rehearsal import IMPORT_PROBE
    def ownership_command(arguments, **options):
        if arguments == install.candidate_python(target, "-c", IMPORT_PROBE):
            note("preflight")
            if plan.get("preflight_failure"):
                raise RuntimeError("planted candidate import failure")
            return real_run(arguments, **options)
        if plan.get("orphan_migration") and arguments == [str(target / ".venv/bin/python")]:
            # Keep the real inherited LOCK_SH descriptor in a local shell.
            note("migrate")
            return real_run(["/bin/sh", "-c", "echo $$ > " + str(root / "orphan.pid") + "; exec sleep 60"], pass_fds=options.get("pass_fds", ()))
        raise AssertionError("unexpected subprocess in ownership fixture: " + repr(arguments))
    install.run = ownership_command
    if not plan.get("orphan_migration"):
        def migrate(_target, _snapshot, **_kwargs):
            note("migrate"); pause("migrate")
        install.migrate_database_for_publication = migrate
    install.install_links = lambda _target: note("links")
    def admit():
        from test_maintenance_ownership import admit_event
        admit_event(root, "admitted after candidate start")
    def launch(_target, **_settings):
        note("launch"); set_loaded(install.SERVICE_LABEL, True); set_loaded(install.BACKUP_LABEL, True)
        if plan.get("admit_in_launch"):
            admit()
        pause("launch")
    install.install_launchd = launch
    def verify_live(runtime_id, version, timeout_seconds=300):
        first = "verify-live" not in [json.loads(line)[0] for line in log.read_text().splitlines()] if log.exists() else True
        note("verify-live", runtime_id)
        if plan.get("health") == "fail" and runtime_id == "candidate":
            raise RuntimeError("planted unhealthy candidate")
        if plan.get("health") == "fail-first" and first:
            raise RuntimeError("planted first health failure")
    install.verify_live_service = verify_live
    install.MAINTENANCE_WRITER_WAIT_SECONDS = plan.get("writer_wait", 600)
    real_exclusion = install.candidate_writer_exclusion
    @contextmanager
    def exclusion():
        with real_exclusion():
            note("writers-excluded"); yield
    install.candidate_writer_exclusion = exclusion
    def restore_database(snapshot):
        note("restore-database")
        if plan.get("slow_restore"):
            time.sleep(plan["slow_restore"])
        if plan.get("stale_rollback"):
            raise RuntimeError("rollback database did not reproduce pre-upgrade state")
    install.restore_upgrade_database = restore_database
    if plan.get("signal_before_publish"):
        def signal_before_publish(*args, **kwargs):
            os.kill(os.getpid(), signal.SIGTERM)
        install.publish_runtime = signal_before_publish
    sys.argv = ["install.py"] + argv
    install.main()
    note("done")
''')


def data_root(tmp_path: Path) -> Path:
    root = tmp_path / "state"
    (root / "versions" / "old").mkdir(parents=True)
    (root / "current").symlink_to(root / "versions" / "old")
    agents = root / "agents"
    agents.mkdir()
    (agents / f"{SERVICE}.plist").write_bytes(plistlib.dumps({'Label': SERVICE}))
    (agents / f"{BACKUP}.plist").write_bytes(plistlib.dumps({'Label': BACKUP}))
    (root / "launchd.json").write_text(json.dumps({SERVICE: True, BACKUP: True}))
    harness = tmp_path / "harness.py"
    harness.write_text(HARNESS)
    return root


def launch(root: Path, plan: dict | None = None, *argv: str) -> subprocess.Popen:
    # No inherited provider credentials, Python path, deployment roots or HOME.
    for path in (root / "home", root / "axisvi/axis", root / "axisvi/sui", root / "tmp"):
        path.mkdir(parents=True, exist_ok=True)
    environment = {"HOME": str(root / "home"), "PATH": os.defpath,
                   "AXISVI_ROOT": str(root / "axisvi"), "TMPDIR": str(root / "tmp"),
                   "PYTHONDONTWRITEBYTECODE": "1", "PYTHONNOUSERSITE": "1"}
    process = subprocess.Popen([sys.executable, str(root.parent / "harness.py"), str(OPS), str(root), json.dumps(plan or {}), *argv],
                               cwd=root, env=environment, stdin=subprocess.DEVNULL,
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    CHILDREN.append((root, process))
    return process


def calls(root: Path) -> list[list]:
    path = root / "calls.jsonl"
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


def names(root: Path) -> list[str]:
    return [event[0] for event in calls(root)]


def wait_for(root: Path, event: list, timeout: float = 30) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if event in calls(root):
            return
        process = next((p for directory, p in reversed(CHILDREN) if directory == root), None)
        if process is not None and process.poll() is not None:
            raise AssertionError(f"installer exited before {event}; calls={calls(root)}")
        time.sleep(0.05)
    raise AssertionError(f"{event} not observed; calls={calls(root)}")


def finish(process: subprocess.Popen, timeout: float = 60) -> tuple[int, str]:
    _out, err = process.communicate(timeout=timeout)
    return process.returncode, err


def loaded(root: Path) -> dict:
    return json.loads((root / "launchd.json").read_text())


def record(root: Path) -> dict | None:
    path = root / deployment.MAINTENANCE_RECORD
    return json.loads(path.read_text()) if path.exists() else None


def reset_log(root: Path) -> None:
    (root / "calls.jsonl").unlink(missing_ok=True)


@pytest.mark.oracle
def test_service_is_stopped_only_after_live_snapshot_and_candidate_verification(tmp_path):
    root = data_root(tmp_path)
    code, err = finish(launch(root))
    assert code == 0, err
    order = names(root)
    assert order.index("unload") > max(order.index("preflight"), order.index("backup"), order.index("verify-backup"), order.index("qualify"))
    assert order[order.index("quiescence-enter"):order.index("quiescence-exit") + 1] == ["quiescence-enter", "unload", "unload", "quiescence-exit"]
    assert order[-1] == "done" and record(root) is None
    assert loaded(root) == {SERVICE: True, BACKUP: True}


@pytest.mark.oracle
@pytest.mark.parametrize("orphan_migration", [False, True])
def test_candidate_import_failure_keeps_prior_services_running(tmp_path, orphan_migration):
    root = data_root(tmp_path)
    code, err = finish(launch(root, {"preflight_failure": True, "orphan_migration": orphan_migration}))
    assert code != 0 and "planted candidate import failure" in err
    assert names(root) == ["preflight"]
    assert loaded(root) == {SERVICE: True, BACKUP: True} and record(root) is None


@pytest.mark.oracle
def test_cutover_drift_refuses_with_service_still_running(tmp_path):
    # Negative control for the old ordering: a stale snapshot must never cost an outage.
    root = data_root(tmp_path)
    code, err = finish(launch(root, {"live_generation": ["d1", 1]}))
    assert code != 0 and "stale at cutover" in err
    assert "unload" not in names(root) and "reload" not in names(root) and "restore-database" not in names(root)
    assert loaded(root) == {SERVICE: True, BACKUP: True} and record(root) is None


@pytest.mark.concurrency
def test_second_installer_is_refused_while_first_owns_maintenance(tmp_path):
    root = data_root(tmp_path)
    first = launch(root, {"sleep_in": "backup"})
    try:
        wait_for(root, ["sleeping", "backup"])
        code, err = finish(launch(root))
        assert code != 0 and "maintenance already owned" in err
        assert names(root).count("backup") == 1
    finally:
        first.send_signal(signal.SIGTERM)
        code, err = finish(first)
    # Cancelled before the stop: nothing to restore, no record, service untouched.
    assert code != 0 and "interrupted by signal SIGTERM" in err
    assert "unload" not in names(root) and record(root) is None and loaded(root)[SERVICE] is True


@pytest.mark.concurrency
def test_lock_is_flock_authority_not_pid_liveness(tmp_path):
    root = data_root(tmp_path)
    # A dead pid written in the lock file must not block; a live flock must.
    (root / deployment.MAINTENANCE_LOCK).write_text("pid=999999999 stale\n")
    code, err = finish(launch(root))
    assert code == 0, err
    descriptor = os.open(root / deployment.MAINTENANCE_LOCK, os.O_RDWR)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        reset_log(root)
        code, err = finish(launch(root))
    finally:
        os.close(descriptor)
    assert code != 0 and "maintenance already owned" in err and calls(root) == []


@pytest.mark.concurrency
def test_sigterm_during_publication_rolls_back_and_ignores_repeated_signals(tmp_path):
    root = data_root(tmp_path)
    process = launch(root, {"sleep_in": "migrate", "slow_restore": 2})
    wait_for(root, ["sleeping", "migrate"])
    assert record(root)["phase"] == "migrating" and loaded(root)[SERVICE] is False
    process.send_signal(signal.SIGTERM)
    wait_for(root, ["restore-database"])
    process.send_signal(signal.SIGTERM)  # arrives inside the rollback section
    code, err = finish(process)
    assert code != 0 and "interrupted by signal SIGTERM" in err and "finishing restoration first" in err
    order = names(root)
    assert order[order.index("restore-database"):] == ["restore-database", "reload", "reload", "verify-live"]
    assert loaded(root) == {SERVICE: True, BACKUP: True} and record(root) is None


@pytest.mark.concurrency
def test_sigkill_leaves_durable_record_and_fresh_recover_restores(tmp_path):
    root = data_root(tmp_path)
    process = launch(root, {"sleep_in": "migrate"})
    wait_for(root, ["sleeping", "migrate"])
    process.kill()
    process.wait()
    saved = record(root)
    assert saved is not None
    assert saved["phase"] == "migrating" and saved["prior"]["service_loaded"] is True and saved["snapshot"].endswith("snap")
    assert loaded(root)[SERVICE] is False
    reset_log(root)
    code, err = finish(launch(root, {}, "--recover"))
    assert code == 0, err
    order = names(root)
    assert order.index("writers-excluded") < order.index("restore-database") < order.index("reload")
    assert loaded(root) == {SERVICE: True, BACKUP: True} and record(root) is None
    # Negative control: without the durable record a fresh operator process has nothing to restore.
    reset_log(root)
    (root / "launchd.json").write_text(json.dumps({SERVICE: False, BACKUP: False}))
    code, _err = finish(launch(root, {}, "--recover"))
    assert code == 0 and "reload" not in names(root) and loaded(root)[SERVICE] is False


@pytest.mark.oracle
@pytest.mark.concurrency
def test_retry_consumes_record_before_capturing_prior_and_stays_cancellable(tmp_path):
    root = data_root(tmp_path)
    process = launch(root, {"sleep_in": "migrate"})
    wait_for(root, ["sleeping", "migrate"])
    process.kill()
    process.wait()
    reset_log(root)
    retry = launch(root, {"sleep_in": "migrate", "sleep_seconds": 2})
    wait_for(root, ["sleeping", "migrate"])
    order = names(root)
    assert order.index("reload") < order.index("backup"), "recovery must precede the new attempt's prior capture"
    # Negative control for swallowed cancellation after automatic recovery.
    retry.send_signal(signal.SIGTERM)
    code, err = finish(retry)
    assert code != 0 and "interrupted by signal SIGTERM" in err
    assert names(root)[-1] == "verify-live" and loaded(root) == {SERVICE: True, BACKUP: True} and record(root) is None


def ownership_store(root: Path):
    """Use supported synthetic SQL so the real schema preflight can run."""
    from lattice.config import LatticeConfig
    from lattice.store import LatticeStore
    return LatticeStore(LatticeConfig(data_root=root, axisvi_root=None))


def admit_event(root: Path, body: str) -> None:
    ownership_store(root).record_event(project_id=None, event_type="ownership-fixture-admitted",
                                      subject_type="fixture", subject_id="ownership", payload={"body": body})


@pytest.mark.oracle
def test_recovery_preserves_candidate_that_admitted_work_after_start(tmp_path):
    root = data_root(tmp_path)
    ownership_store(root)
    process = launch(root, {"sleep_in": "launch"})
    wait_for(root, ["sleeping", "launch"])
    process.kill()
    process.wait()
    assert record(root)["phase"] == "launching"
    admit_event(root, "admitted after candidate start")
    reset_log(root)
    code, err = finish(launch(root, {"health": "fail"}, "--recover"))
    assert code != 0 and "admitted work after it started" in err
    assert "unload" not in names(root) and "restore-database" not in names(root)
    assert loaded(root) == {SERVICE: True, BACKUP: True}, "candidate must keep running"
    assert record(root)["phase"] == "launching" and "refusal" in record(root)


@pytest.mark.oracle
def test_in_process_rollback_applies_the_same_admission_guard(tmp_path):
    root = data_root(tmp_path)
    ownership_store(root)
    code, err = finish(launch(root, {"health": "fail", "admit_in_launch": True}))
    assert code != 0 and "admitted work after it started" in err
    assert "unload" not in names(root)[names(root).index("launch"):] and "restore-database" not in names(root)
    assert loaded(root) == {SERVICE: True, BACKUP: True} and "refusal" in record(root)
    # Control: without admitted work the same failure restores the prior runtime.
    root = data_root(tmp_path / "control")
    ownership_store(root)
    code, err = finish(launch(root, {"health": "fail"}))
    assert code != 0 and "restore-database" in names(root) and record(root) is None and loaded(root)[SERVICE] is True


@pytest.mark.concurrency
def test_orphaned_migration_child_blocks_restore_until_it_exits(tmp_path):
    root = data_root(tmp_path)
    process = launch(root, {"orphan_migration": True, "writer_wait": 2})
    deadline = time.monotonic() + 30
    while not (root / "orphan.pid").exists() and time.monotonic() < deadline:
        time.sleep(0.05)
    orphan = int((root / "orphan.pid").read_text())
    process.kill()
    process.wait()
    assert record(root)["phase"] == "migrating"
    try:
        reset_log(root)
        code, err = finish(launch(root, {"writer_wait": 0.3}, "--recover"))
        assert code != 0 and "still holds" in err
        assert "restore-database" not in names(root) and "reload" not in names(root)
    finally:
        os.kill(orphan, signal.SIGKILL)
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        try:
            os.kill(orphan, 0)
            time.sleep(0.05)
        except ProcessLookupError:
            break
    reset_log(root)
    code, err = finish(launch(root, {}, "--recover"))
    assert code == 0, err
    assert names(root).index("writers-excluded") < names(root).index("restore-database") < names(root).index("reload")


@pytest.mark.oracle
def test_stopped_phase_record_is_not_retired_on_loaded_flags_alone(tmp_path):
    root = data_root(tmp_path)
    process = launch(root, {"sleep_in": "unload"})
    wait_for(root, ["sleeping", "unload"])
    process.kill()
    process.wait()
    assert record(root)["phase"] == "stopped" and loaded(root)[SERVICE] is True
    reset_log(root)
    code, err = finish(launch(root, {"health": "fail-first"}, "--recover"))
    assert code == 0, err
    assert names(root).count("verify-live") == 2 and "reload" in names(root) and record(root) is None
    # Healthy prior: retired after a health answer, without a restart.
    root = data_root(tmp_path / "healthy")
    process = launch(root, {"sleep_in": "unload"})
    wait_for(root, ["sleeping", "unload"])
    process.kill()
    process.wait()
    reset_log(root)
    code, err = finish(launch(root, {}, "--recover"))
    assert code == 0, err
    observed = names(root)
    assert observed[-1] == 'done' and observed[:-1]
    assert set(observed[:-1]) == {'verify-live'}, 'healthy recovery must probe without restarting services'
    assert record(root) is None


@pytest.mark.oracle
def test_healthy_interrupted_publication_is_kept(tmp_path):
    root = data_root(tmp_path)
    process = launch(root, {"sleep_in": "launch"})
    wait_for(root, ["sleeping", "launch"])
    process.kill()
    process.wait()
    reset_log(root)
    code, err = finish(launch(root, {}, "--recover"))
    assert code == 0, err
    assert names(root) == ["verify-live", "done"] and record(root) is None


@pytest.mark.oracle
def test_stale_rollback_keeps_record_and_does_not_revive_prior_runtime(tmp_path):
    root = data_root(tmp_path)
    process = launch(root, {"sleep_in": "migrate"})
    wait_for(root, ["sleeping", "migrate"])
    process.kill()
    process.wait()
    reset_log(root)
    code, err = finish(launch(root, {"stale_rollback": True}, "--recover"))
    assert code != 0 and "did not reproduce pre-upgrade state" in err
    assert "reload" not in names(root) and record(root)["phase"] == "restoring"


@pytest.mark.oracle
def test_recover_flag_only_recovers(tmp_path):
    root = data_root(tmp_path)
    code, err = finish(launch(root, {}, "--recover"))
    assert code == 0, err
    assert names(root) == ["done"]


def test_readiness_upgrade_holds_the_same_lock_and_lifecycle(tmp_path, monkeypatch, candidate):
    sys.path.insert(0, str(OPS))
    import readiness_upgrade as upgrade

    root = tmp_path / "state"
    root.mkdir()
    isolate_routes(upgrade.install, root, monkeypatch)
    monkeypatch.setattr(upgrade.install, "VERSIONS_ROOT", candidate.parent)
    monkeypatch.setattr(upgrade, "NEW_RUNTIME", candidate.name)
    old = tmp_path / upgrade.OLD_RUNTIME
    old.mkdir()
    # The readiness receipt binds both actual runtime manifests.
    (old / "runtime.json").write_bytes((candidate / "runtime.json").read_bytes())
    current = tmp_path / "current"
    current.symlink_to(old)
    monkeypatch.setattr(upgrade.install, "DEFAULT_DATA_ROOT", root)
    monkeypatch.setattr(upgrade.install, "CURRENT_LINK", current)
    monkeypatch.setattr(upgrade, "prove", lambda *args: {})
    prior = upgrade.install.PublicationState(old, None, None, None, None, False, False)
    monkeypatch.setattr(upgrade.install, "capture_publication_state", lambda: prior)
    monkeypatch.setattr(upgrade.install, "reuse_rollback_snapshot", lambda path: path)
    monkeypatch.setattr(upgrade.install, "installed_runtime_version", lambda _target: "0.3.1")
    from scheduled_fixture import scheduled_sources
    upgrade.install.prepare_scheduled_components(candidate, scheduled_sources(root, root / "scheduler"))
    restored = []
    monkeypatch.setattr(upgrade.install, "restore_publication_state", restored.append)
    monkeypatch.setattr(upgrade.install, "verify_rollback_snapshot_current", lambda _snapshot: None)

    @contextmanager
    def synthetic_identity(_target, _snapshot):
        # This fixture has no database. Keep the real first-install branch;
        # candidate migration/preservation is outside this ownership assertion.
        yield None
    monkeypatch.setattr(upgrade.install, "qualified_cutover_identity", synthetic_identity)

    @contextmanager
    def busy():
        raise RuntimeError("busy")
        yield

    monkeypatch.setattr(upgrade.install, "upgrade_quiescence", busy)
    snapshot = root / "backups/snapshot"
    snapshot.mkdir(parents=True)
    (snapshot / "snapshot.json").write_text("{}")
    # A real standalone synthetic image passes the early schema gate; the
    # deliberately busy quiescence seam remains the first refused lifecycle step.
    ownership_store(snapshot)
    monkeypatch.setattr(sys, "argv", ["readiness_upgrade", "--rollback-snapshot", str(snapshot)])
    with pytest.raises(RuntimeError, match="busy"):
        upgrade.main()
    assert restored == [] and (root / deployment.MAINTENANCE_LOCK).exists() and not (root / deployment.MAINTENANCE_RECORD).exists()
    descriptor = os.open(root / deployment.MAINTENANCE_LOCK, os.O_RDWR)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(upgrade.install.MaintenanceOwned):
            upgrade.main()
    finally:
        os.close(descriptor)


# Proof limits:
# - launchd, the real snapshot guard, the migration child, bounded cutover identity and the live digest are
#   faked; the real functions are covered by tests/test_reliability.py.
# - SIGKILL never runs handlers; recovery after it is proven only through the
#   durable record and a fresh process.
# - A signal arriving between the last restore step and clearing the record is
#   recovered by the next installer run, not by this process.


@pytest.mark.oracle
def test_recovery_after_prior_restart_never_restores_database_again(tmp_path):
    root = data_root(tmp_path)
    ownership_store(root)
    process = launch(root, {"health": "fail", "sleep_in": "reload-service"})
    wait_for(root, ["sleeping", "reload-service"])
    assert record(root) is not None
    admit_event(root, "work served by restored runtime")
    process.kill()
    process.wait()
    reset_log(root)
    code, err = finish(launch(root, {}, "--recover"))
    assert code == 0, err
    assert "restore-database" not in names(root) and "unload" not in names(root)
    with closing(sqlite3.connect(root / "lattice.sqlite3")) as connection, connection:
        payload, = connection.execute("SELECT payload_json FROM events WHERE event_type='ownership-fixture-admitted'").fetchone()
        assert json.loads(payload)["body"] == "work served by restored runtime"
    assert record(root) is None


@pytest.mark.concurrency
@pytest.mark.oracle
def test_rollback_checks_real_admission_guard_before_stopping_writers(tmp_path, monkeypatch):
    root = data_root(tmp_path)
    database = root / 'lattice.sqlite3'
    with closing(sqlite3.connect(database)) as connection, connection:
        connection.execute('CREATE TABLE attempts(state TEXT)')
        connection.execute("INSERT INTO attempts VALUES('running')")
    monkeypatch.setattr(deployment, 'DEFAULT_DATA_ROOT', root)
    calls = []
    def stop(label):
        with closing(sqlite3.connect(database, timeout=0)) as observer, observer:
            with pytest.raises(sqlite3.OperationalError, match='locked'):
                observer.execute('BEGIN IMMEDIATE')
        calls.append(label)
    monkeypatch.setattr(deployment, 'unload_job', stop)
    monkeypatch.setattr(deployment, 'restore_upgrade_database', lambda _p: calls.append('restore'))
    monkeypatch.setattr(deployment, 'restore_publication_state', lambda _p: None)
    monkeypatch.setattr(deployment, 'installed_runtime_version', lambda _p: '0.0.0')
    prior = deployment.PublicationState(None, None, None, None, None, False, False)
    arguments = dict(prior=prior, snapshot=root / 'backup', target=root / 'candidate', started=True,
                     baseline_heads=deployment.append_stream_heads(database), record=True, exclude_writers=True)
    with pytest.raises(RuntimeError, match='durable work is active'):
        deployment.protected_rollback(**arguments)
    assert calls == []
    with closing(sqlite3.connect(database)) as connection, connection:
        connection.execute("UPDATE attempts SET state='completed'")
    deployment.protected_rollback(**arguments)
    assert calls == [SERVICE, BACKUP, 'restore']


@pytest.mark.concurrency
def test_signal_between_stop_and_publication_restores_service(tmp_path):
    root = data_root(tmp_path)
    code, err = finish(launch(root, {"signal_before_publish": True}))
    assert code != 0 and "SIGTERM" in err
    assert loaded(root) == {SERVICE: True, BACKUP: True}
    assert "reload" in names(root) and "restore-database" not in names(root)
    assert record(root) is None
