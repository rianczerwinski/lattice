"""Installer protocol checkpoints over real maintenance rows; no HTTP or launchd.

The local client implements only the public maintenance call shape. Its release
finishes recovery directly: these checks establish installer coordination, not
ASGI startup reconciliation or installed cutover readiness.
"""
from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys

import pytest

from lattice.contracts import MaintenanceTransitionV1, ProjectCreate
from lattice.maintenance import Maintenance, MaintenanceDeferred
from ops import install


class LocalClient:
    def __init__(self, store):
        self.maintenance = Maintenance(store)
        self.lose_response = None
        self.recovering_response = False
        self.local_blockers = ()
        self.requests = []

    def maintenance_status(self):
        return {**self.maintenance.status(), "local_blockers": self.local_blockers}

    def maintenance_transition(self, value):
        # The request must already be durable when dispatch starts.
        retained = install.read_maintenance_record()["admission"]["pending_request"]
        assert retained == value
        self.requests.append(value)
        result = self.maintenance.transition(MaintenanceTransitionV1.model_validate(value))
        if value["action"] == "release" and result["phase"] == "recovering":
            if self.recovering_response:
                self.recovering_response = False
                raise TimeoutError("release admitted; recovery unfinished")
            result = self.maintenance.finish_recovery(result["event_id"])
        if value["action"] == self.lose_response:
            self.lose_response = None
            raise TimeoutError("admitted request; response lost")
        return result


@pytest.fixture
def handover(lattice_env, monkeypatch, tmp_path):
    root = lattice_env["config"].data_root
    monkeypatch.setattr(install, "DEFAULT_DATA_ROOT", root)
    monkeypatch.setattr(install, "installed_runtime_version", lambda _target: "0.3.1")
    prior = install.PublicationState(None, None, None, None, None, False, False)
    client = LocalClient(lattice_env["store"])
    control = install.AdmissionHandover.prepare(client, prior=prior, snapshot=tmp_path / "retained-snapshot", target=tmp_path / "candidate")
    return lattice_env, client, control


def reopen(client):
    return install.AdmissionHandover(client, install.read_maintenance_record())


def test_exact_hold_defers_mutation_then_release_preserves_project(handover):
    env, client, control = handover
    before = env["store"].get_project(env["project"]["project_id"])
    control.drain_and_freeze()
    assert client.maintenance.status()["phase"] == "frozen"
    assert install.read_maintenance_record()["admission"]["phase"] == "frozen"
    with pytest.raises(MaintenanceDeferred):
        env["store"].create_project(ProjectCreate(title="must not be admitted"))
    reopen(client).transition("release")
    assert client.maintenance.status()["phase"] == "serving"
    assert env["store"].get_project(env["project"]["project_id"]) == before


@pytest.mark.parametrize("action", ["drain", "freeze", "release"])
def test_response_loss_resumes_exact_request_without_duplicate_event(handover, action):
    env, client, control = handover
    if action != "drain":
        control.transition("drain")
    if action == "release":
        control.transition("freeze")
    client.lose_response = action
    with pytest.raises(TimeoutError, match="response lost"):
        control.transition(action)
    retained = install.read_maintenance_record()
    assert retained["admission"]["pending_request"]["action"] == action
    with env["store"]._connect() as conn:
        event_count = conn.execute("SELECT COUNT(*) FROM events").fetchone()[0]
    requests = len(client.requests)
    result = reopen(client).transition(action)
    with env["store"]._connect() as conn:
        assert conn.execute("SELECT COUNT(*) FROM events").fetchone()[0] == event_count
    assert len(client.requests) == requests
    assert result["phase"] == {"drain": "draining", "freeze": "frozen", "release": "serving"}[action]
    assert install.read_maintenance_record()["admission"]["pending_request"] is None


def test_release_resumes_same_admitted_request_when_recovery_is_unfinished(handover):
    _env, client, control = handover
    control.drain_and_freeze()
    client.recovering_response = True
    with pytest.raises(TimeoutError, match="recovery unfinished"):
        control.transition("release")
    original = client.requests[-1]
    assert client.maintenance.status()["phase"] == "recovering"
    assert reopen(client).transition("release")["phase"] == "serving"
    assert client.requests[-1] == original


@pytest.mark.parametrize("effect", ["exact-release", "still-held", "wrong-receipt"])
def test_publication_reconciles_lost_release_reply_without_a_second_post(handover, monkeypatch, effect):
    from lattice.client import LatticeClientError

    _env, client, control = handover
    control.drain_and_freeze()
    record = install.read_maintenance_record()
    record["phase"] = "launching"
    install.write_atomic(install.maintenance_record_path(), json.dumps(record).encode(), mode=0o600)
    transition = client.maintenance_transition
    status = client.maintenance_status
    client.lose_response = "release"
    posts = []

    def post(request):
        posts.append(request)
        try:
            if effect == "still-held":
                raise TimeoutError("release request did not reach the service")
            return transition(request)
        except TimeoutError as cause:
            raise LatticeClientError("final maintenance reply timed out") from cause

    def observed_status():
        current = status()
        if effect == "wrong-receipt" and current["phase"] == "serving":
            return {**current, "request_sha256": "f" * 64}
        return current

    target = Path(record["target"])
    verified = []
    monkeypatch.setattr(client, "maintenance_transition", post)
    monkeypatch.setattr(client, "maintenance_status", observed_status)
    monkeypatch.setattr(install, "wait_publication_endpoint", lambda *_args: client)
    monkeypatch.setattr(install, "verify_live_service", lambda name, version: verified.append((name, version)))
    if effect == "exact-release":
        install.release_publication_admission(target, record["target_version"])
        retained = install.read_maintenance_record()["admission"]
        assert retained["phase"] == "serving" and retained["pending_request"] is None
        assert retained["event_id"] == status()["event_id"]
    else:
        with pytest.raises(LatticeClientError, match="final maintenance reply timed out"):
            install.release_publication_admission(target, record["target_version"])
        assert install.read_maintenance_record()["admission"]["pending_request"] == posts[0]
    assert len(posts) == 1
    assert verified == [(target.name, record["target_version"])]


def test_reconstructed_frozen_hold_does_not_begin_another_drain(handover):
    _env, client, control = handover
    frozen = control.drain_and_freeze()
    request_count = len(client.requests)
    assert reopen(client).drain_and_freeze()["event_id"] == frozen["event_id"]
    assert len(client.requests) == request_count


def test_admission_only_recovery_cannot_release_a_publication_record(handover):
    _env, client, control = handover
    control.drain_and_freeze()
    record = install.read_maintenance_record()
    record["phase"] = "launching"
    with pytest.raises(install.MaintenanceRecoveryRefused, match="canonical publication recovery"):
        install.AdmissionHandover(client, record)
    assert client.maintenance.status()["phase"] == "frozen"


def test_main_recovery_releases_pre_cutover_hold_without_database_restore(handover, monkeypatch):
    _env, client, control = handover
    control.drain_and_freeze()
    prior = install.decode_publication_state(control.record["prior"])
    monkeypatch.setattr(install, "capture_publication_state", lambda: prior)
    monkeypatch.setattr(install, "installer_maintenance_client", lambda: client)
    monkeypatch.setattr(install, "protected_rollback", lambda **_args: pytest.fail("pre-cutover recovery must never enter database rollback"))
    monkeypatch.setattr(install, "restore_upgrade_database", lambda *_args: pytest.fail("pre-cutover recovery must never restore database"))
    retired = []
    monkeypatch.setattr(install, "clear_maintenance_record", lambda: retired.append(client.maintenance.status()["phase"]))
    assert install.recover_maintenance() is True
    assert retired == ["serving"]


def test_main_recovery_preserves_hold_when_prior_publication_changed(handover, monkeypatch):
    _env, client, control = handover
    control.drain_and_freeze()
    monkeypatch.setattr(install, "capture_publication_state", lambda: object())
    monkeypatch.setattr(install, "installer_maintenance_client", lambda: pytest.fail("must refuse before opening transport"))
    monkeypatch.setattr(install, "restore_upgrade_database", lambda *_args: pytest.fail("must preserve database"))
    monkeypatch.setattr(install, "clear_maintenance_record", lambda: pytest.fail("must preserve recovery record"))
    raw = install.maintenance_record_path().read_bytes()
    with pytest.raises(install.MaintenanceRecoveryRefused, match="publication controls changed"):
        install.recover_maintenance()
    assert install.maintenance_record_path().read_bytes() == raw
    assert client.maintenance.status()["phase"] == "frozen"


def test_recovery_client_never_mints_a_missing_operator_token(handover, monkeypatch):
    env, _client, _control = handover
    monkeypatch.setattr(install, "import_source_modules", lambda: None)
    monkeypatch.setattr("lattice.outport.resolve_lattice_service", lambda *_args: pytest.fail("missing token must refuse before service resolution"))
    assert not env["config"].operator_token.exists()
    with pytest.raises(install.MaintenanceRecoveryRefused, match="operator token is absent"):
        install.installer_maintenance_client()
    assert not env["config"].operator_token.exists()


def test_lost_request_before_admission_can_be_released_without_creating_hold(handover):
    _env, client, control = handover
    def refused(_value):
        raise TimeoutError("request never admitted")
    client.maintenance_transition = refused
    with pytest.raises(TimeoutError):
        control.transition("drain")
    assert reopen(client).transition("release")["phase"] == "serving"
    assert client.requests == []


@pytest.mark.parametrize("mutation", ["owner", "database_inode", "event_id"])
def test_rebound_hold_identity_refuses_without_transition(handover, mutation):
    _env, client, control = handover
    control.transition("drain")
    status = client.maintenance_status()
    if mutation == "database_inode":
        status["identity"] = {**status["identity"], "database_inode": status["identity"]["database_inode"] + 1}
    elif mutation == "owner":
        status["owner"] = "another-owner"
    else:
        # A pending request whose successor is unrelated must not be adopted.
        control.control["pending_request"] = {**client.requests[-1], "expected_event_id": "unrelated"}
        control._save()
        status["request_sha256"] = "0" * 64
    client.maintenance_status = lambda: status
    requests = len(client.requests)
    with pytest.raises(install.MaintenanceRecoveryRefused):
        reopen(client).transition("freeze")
    assert len(client.requests) == requests


def test_transport_success_without_ledger_success_keeps_pending_request(handover):
    _env, client, control = handover
    client.maintenance_transition = lambda _value: {"event_id": "invented"}
    with pytest.raises(install.MaintenanceRecoveryRefused, match="exact ledger successor"):
        control.transition("drain")
    assert install.read_maintenance_record()["admission"]["pending_request"]["action"] == "drain"
    assert client.maintenance.status()["phase"] == "serving"


def test_bounded_drain_retains_blocked_hold_and_exact_control_metadata(handover, monkeypatch):
    _env, client, control = handover
    monkeypatch.setenv("LATTICE_CREDENTIAL_CANARY", "must-not-be-retained")
    client.local_blockers = ("active-owned-request",)
    with pytest.raises(install.MaintenanceRecoveryRefused, match="budget exhausted"):
        control.drain_and_freeze(timeout_seconds=0.001)
    assert client.maintenance.status()["phase"] == "draining"
    raw = install.maintenance_record_path().read_bytes()
    assert b"must-not-be-retained" not in raw
    record = json.loads(raw)
    assert set(record["admission"]) == {"maintenance_id", "owner", "identity", "initial_event_id", "event_id", "phase", "pending_request"}
    assert install.maintenance_record_path().stat().st_mode & 0o777 == 0o600
    assert reopen(client).transition("release")["phase"] == "serving"


def test_preparation_cannot_overwrite_retained_recovery(handover, tmp_path):
    _env, client, control = handover
    raw = install.maintenance_record_path().read_bytes()
    with pytest.raises(install.MaintenanceRecoveryRefused, match="retained maintenance record"):
        install.AdmissionHandover.prepare(client, prior=install.decode_publication_state(control.record["prior"]), snapshot=None, target=tmp_path)
    assert install.maintenance_record_path().read_bytes() == raw


def test_snapshot_lock_excludes_other_process_and_releases_without_unlink(tmp_path, monkeypatch):
    monkeypatch.setattr(install, "DEFAULT_DATA_ROOT", tmp_path)
    path = tmp_path / install.SNAPSHOT_MAINTENANCE_LOCK
    code = "import fcntl,os,sys; f=os.open(sys.argv[1],os.O_RDWR);\ntry: fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)\nexcept BlockingIOError: sys.exit(73)"
    with install.snapshot_maintenance_exclusion():
        inode = path.stat().st_ino
        result = subprocess.run([sys.executable, "-c", code, str(path)], capture_output=True)
        assert result.returncode == 73, result.stderr
        with pytest.raises(install.MaintenanceOwned, match="cutover was not started"):
            with install.snapshot_maintenance_exclusion():
                pytest.fail("second independent owner entered")
    assert path.stat().st_ino == inode
    assert subprocess.run([sys.executable, "-c", code, str(path)], capture_output=True).returncode == 0


def test_real_capture_refuses_under_reserved_lock_proving_required_reuse_boundary(handover):
    env, _client, _control = handover
    from lattice.snapshot import pre_migration_snapshot_if_needed
    from lattice.store import SCHEMA_VERSION
    with install.snapshot_maintenance_exclusion():
        with pytest.raises(RuntimeError, match="another snapshot is active"):
            pre_migration_snapshot_if_needed(env["config"].data_root, target_schema_version=SCHEMA_VERSION + 1)


def test_process_death_after_committed_drain_retains_request_and_releases_lock(handover):
    env, client, _control = handover
    code = '''
import os, signal, sys
from pathlib import Path
from lattice import LatticeStore, LatticeConfig
from lattice.maintenance import Maintenance
from lattice.contracts import MaintenanceTransitionV1
from ops import install
root = Path(sys.argv[1])
install.DEFAULT_DATA_ROOT = root
store = LatticeStore(LatticeConfig(data_root=root, axisvi_root=None))
class Client:
    def maintenance_status(self):
        return Maintenance(store).status()
    def maintenance_transition(self, value):
        assert install.read_maintenance_record()['admission']['pending_request'] == value
        Maintenance(store).transition(MaintenanceTransitionV1.model_validate(value))
        os.kill(os.getpid(), signal.SIGKILL)
with install.maintenance_lock():
    install.AdmissionHandover(Client(), install.read_maintenance_record()).transition('drain')
'''
    result = subprocess.run([sys.executable, "-c", code, str(env["config"].data_root)],
                            cwd=Path(install.__file__).parents[1], capture_output=True)
    assert result.returncode == -9, result.stderr
    record = install.read_maintenance_record()
    assert record["admission"]["pending_request"]["action"] == "drain"
    assert client.maintenance.status()["phase"] == "draining"
    with install.maintenance_lock():
        assert reopen(client).transition("drain")["phase"] == "draining"
        assert reopen(client).transition("release")["phase"] == "serving"


@pytest.mark.parametrize("lost_action", [None, "drain", "freeze", "release"])
def test_real_client_handover_and_fresh_operator_recovery(lattice_env, monkeypatch, tmp_path, lost_action):
    """Actual client serialization and ASGI lifecycle; only HTTP transport is local."""
    from fastapi.testclient import TestClient
    from lattice.client import LatticeClient
    from lattice.security import ensure_cli_token
    from lattice.server import create_app
    from lattice.canonical import canonical_bytes, sha256_bytes

    root = lattice_env['config'].data_root
    monkeypatch.setattr(install, 'DEFAULT_DATA_ROOT', root)
    monkeypatch.setattr(install, 'installed_runtime_version', lambda _target: '0.3.1')
    prior = install.PublicationState(None, None, None, None, None, False, False)
    token = ensure_cli_token(lattice_env['config'].operator_token)
    requests = []
    lose = [lost_action]
    with TestClient(create_app(lattice_env['config']), base_url='http://127.0.0.1:9010',
                    headers={'authorization': 'Bearer ' + token}) as transport:
        def dispatch(self, method, path, payload=None):
            if payload is not None:
                retained = install.read_maintenance_record()['admission']['pending_request']
                # Older installers retained null optional fields even though the
                # established public client omitted them on the wire.
                assert MaintenanceTransitionV1.model_validate(retained) == MaintenanceTransitionV1.model_validate(payload)
                assert 'restore_receipt' not in payload and 'source_identity' not in payload
                requests.append(payload)
            response = transport.request(method, path, json=payload)
            assert response.status_code == 200, response.text
            if payload is not None and payload['action'] == lose[0]:
                lose[0] = None
                raise TimeoutError('committed response lost')
            return response.json()
        monkeypatch.setattr(LatticeClient, '_request', dispatch)
        client = LatticeClient('http://127.0.0.1:9010', token, '127.0.0.1:9010')
        control = install.AdmissionHandover.prepare(client, prior=prior, snapshot=None, target=tmp_path/'candidate')
        for action in ('drain', 'freeze', 'release'):
            if action == lost_action:
                with pytest.raises(TimeoutError, match='committed response lost'):
                    control.transition(action)
                record = install.read_maintenance_record()
                record['admission']['pending_request'].update(restore_receipt=None, source_identity=None)
                install.write_atomic(install.maintenance_record_path(), json.dumps(record).encode(), mode=0o600)
                count = len(requests)
                with lattice_env['store']._connect() as db:
                    events = db.execute("SELECT COUNT(*) FROM events WHERE event_type='maintenance.state'").fetchone()[0]
                # Fresh client and reconstructed operator have no process-local state.
                fresh = LatticeClient(client.base_url, token, client.host_header)
                control = install.AdmissionHandover(fresh, install.read_maintenance_record())
                result = control.transition(action)
                assert len(requests) == count
                with lattice_env['store']._connect() as db:
                    assert db.execute("SELECT COUNT(*) FROM events WHERE event_type='maintenance.state'").fetchone()[0] == events
            else:
                result = control.transition(action)
            assert result['phase'] == dict(drain='draining', freeze='frozen', release='serving')[action]
            assert result['request_sha256'] == sha256_bytes(canonical_bytes(requests[-1]))
        assert [value['action'] for value in requests] == ['drain', 'freeze', 'release']
        assert client.maintenance_status()['phase'] == 'serving'
        assert install.read_maintenance_record()['admission']['pending_request'] is None


# Serving rows describe historical publication; fresh installer holds must bind
# the actual local database without adopting an incompatible active hold.
def seed_identity_history(client, monkeypatch, *, phase="serving", changed="device"):
    import lattice.maintenance as maintenance

    current = client.maintenance_status()["identity"]
    historical = dict(current)
    fields = ("root_device", "database_device") if changed == "device" else ("database_inode",)
    for field in fields:
        historical[field] += 1
    with monkeypatch.context() as simulated_volume:
        simulated_volume.setattr(maintenance, "identity", lambda _store, _conn: historical)
        for action in ("drain", "freeze", "release"):
            status = client.maintenance_status()
            result = client.maintenance.transition(MaintenanceTransitionV1(
                action=action, identity=historical, expected_event_id=status["event_id"],
                maintenance_id="historical-install", owner="historical-installer", reason="fixture publication"))
            if result["phase"] == phase:
                break
        if phase == "serving":
            client.maintenance.finish_recovery(result["event_id"])
    return current, historical


@pytest.fixture
def serving_boundary(lattice_env, monkeypatch, tmp_path):
    monkeypatch.setattr(install, "DEFAULT_DATA_ROOT", lattice_env["config"].data_root)
    monkeypatch.setattr(install, "installed_runtime_version", lambda _target: "0.3.1")
    return (lattice_env, LocalClient(lattice_env["store"]),
            install.PublicationState(None, None, None, None, None, False, False), tmp_path / "candidate")


def maintenance_history_bytes(store):
    with store._connect() as conn:
        return [tuple(row) for row in conn.execute(
            "SELECT event_id,payload_json,payload_sha256 FROM events WHERE event_type='maintenance.state' ORDER BY seq")]


@pytest.mark.parametrize("changed", ["device", "database_inode"])
def test_serving_identity_fresh_hold_uses_current_target_preserves_history(serving_boundary, monkeypatch, changed):
    env, client, prior, target = serving_boundary
    current, historical = seed_identity_history(client, monkeypatch, changed=changed)
    before = maintenance_history_bytes(env["store"])
    status = client.maintenance_status()
    assert status["phase"] == "serving" and status["identity_matches"] is False
    assert status["identity"] == current and status["hold_identity"] == historical
    control = install.AdmissionHandover.prepare(client, prior=prior, snapshot=None, target=target)
    assert control.control["identity"] == current
    assert control.control["initial_event_id"] == status["event_id"]
    # Fresh operator reconstruction must preserve the same exception pre-drain.
    frozen = reopen(client).drain_and_freeze()
    assert frozen["identity"] == current and frozen["identity_matches"] is True
    assert [r["action"] for r in client.requests] == ["drain", "freeze"]
    assert client.requests[0]["expected_event_id"] == status["event_id"]
    assert maintenance_history_bytes(env["store"])[:len(before)] == before
    assert reopen(client).transition("release")["phase"] == "serving"


@pytest.mark.parametrize("wrong", ["endpoint", "database"])
def test_serving_identity_wrong_current_target_refuses_before_intent(serving_boundary, monkeypatch, tmp_path, wrong):
    from lattice import LatticeConfig, LatticeStore

    env, client, prior, target = serving_boundary
    seed_identity_history(client, monkeypatch)
    other = LatticeStore(LatticeConfig(data_root=tmp_path / "other", axisvi_root=None))
    if wrong == "endpoint":
        client = LocalClient(other)
    else:
        # Correct endpoint but installer bound to a different actual database.
        monkeypatch.setattr(install, "DEFAULT_DATA_ROOT", other.config.data_root)
    before = maintenance_history_bytes(env["store"])
    with pytest.raises(install.MaintenanceRecoveryRefused, match="endpoint does not describe"):
        install.AdmissionHandover.prepare(client, prior=prior, snapshot=None, target=target)
    assert not install.maintenance_record_path().exists()
    assert client.requests == [] and maintenance_history_bytes(env["store"]) == before


@pytest.mark.parametrize("phase", ["draining", "frozen", "recovering"])
def test_serving_identity_incompatible_existing_hold_refuses(serving_boundary, monkeypatch, phase):
    env, client, prior, target = serving_boundary
    seed_identity_history(client, monkeypatch, phase=phase)
    before = maintenance_history_bytes(env["store"])
    assert client.maintenance_status()["identity_matches"] is False
    with pytest.raises(install.MaintenanceRecoveryRefused, match="already held"):
        install.AdmissionHandover.prepare(client, prior=prior, snapshot=None, target=target)
    assert not install.maintenance_record_path().exists()
    assert client.requests == [] and maintenance_history_bytes(env["store"]) == before


@pytest.mark.parametrize("timing", ["before-status", "at-dispatch"])
def test_serving_identity_event_race_cannot_acquire_stale_hold(serving_boundary, monkeypatch, timing):
    from lattice.store import LatticeConflict

    env, client, prior, target = serving_boundary
    seed_identity_history(client, monkeypatch)
    control = install.AdmissionHandover.prepare(client, prior=prior, snapshot=None, target=target)
    def competing_publication():
        identity = client.maintenance_status()["identity"]
        for action in ("drain", "freeze", "release"):
            result = client.maintenance.transition(MaintenanceTransitionV1(
                action=action, identity=identity, expected_event_id=client.maintenance_status()["event_id"],
                maintenance_id="competing", owner="other", reason="fixture concurrent publication"))
        client.maintenance.finish_recovery(result["event_id"])
        return maintenance_history_bytes(env["store"])
    if timing == "before-status":
        before = competing_publication()
        with pytest.raises(install.MaintenanceRecoveryRefused, match="revision changed"):
            control.transition("drain")
        assert client.requests == [] and maintenance_history_bytes(env["store"]) == before
    else:
        original = client.maintenance_transition
        competed = []
        def race(value):
            competed.extend(competing_publication())
            return original(value)
        monkeypatch.setattr(client, "maintenance_transition", race)
        with pytest.raises(LatticeConflict, match="revision changed"):
            control.transition("drain")
        assert maintenance_history_bytes(env["store"]) == competed
        retained = install.read_maintenance_record()["admission"]["pending_request"]
        assert retained["expected_event_id"] == control.control["initial_event_id"]
    assert client.maintenance_status()["phase"] == "serving"
    assert client.maintenance_status()["owner"] == "other"


@pytest.mark.parametrize("phase", ["draining", "frozen", "recovering", "serving"])
def test_serving_identity_existing_owned_hold_cannot_skip_adoption(serving_boundary, monkeypatch, phase):
    import lattice.maintenance as maintenance

    env, client, prior, target = serving_boundary
    control = install.AdmissionHandover.prepare(client, prior=prior, snapshot=None, target=target)
    control.transition("drain")
    if phase != "draining":
        control.transition("freeze")
    if phase in ("recovering", "serving"):
        result = client.maintenance.transition(MaintenanceTransitionV1(
            action="release", identity=control.control["identity"], expected_event_id=client.maintenance_status()["event_id"],
            maintenance_id=control.control["maintenance_id"], owner=control.control["owner"], reason="fixture release"))
        if phase == "serving":
            client.maintenance.finish_recovery(result["event_id"])
    # Simulate stale historical identity even though a broken endpoint claims
    # the current target still matches our record. This isolates the held-state
    # identity_matches gate from the separate target equality protection.
    status = client.maintenance_status()
    status["hold_identity"] = {**status["identity"], "database_device": status["identity"]["database_device"] + 1}
    status["identity_matches"] = False
    monkeypatch.setattr(client, "maintenance_status", lambda: status)
    before = maintenance_history_bytes(env["store"])
    requests = len(client.requests)
    with pytest.raises(install.MaintenanceRecoveryRefused, match="target changed"):
        reopen(client).transition("release")
    assert len(client.requests) == requests and maintenance_history_bytes(env["store"]) == before
