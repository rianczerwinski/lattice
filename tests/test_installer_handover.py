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
