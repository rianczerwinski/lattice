"""Exercise retained Linux publication after a schema-18 budget write.

The systemd transport, process observation, release attestation and endpoint
health are fixture seams. The candidate migration process, SQLite state,
publication selectors, maintenance locks and guarded recovery are native.
The test enters at publication with a verified synthetic predecessor.
"""

from dataclasses import replace
import shutil
from types import SimpleNamespace

import pytest

from lattice import LatticeStore, run_budget, snapshot
from lattice.store import LatticeNotFound
from ops import install
from ops.verify_snapshot_v5 import verify_snapshot_v5
from test_durable_runs import _start
from test_installer_linux import deployment  # noqa: F401 - shared systemd fixture
from test_migration_permit import candidate  # noqa: F401 - isolated candidate interpreter
from test_run_budget import INVOICE_RAW, INVOICE_SHA, NOW, QUOTE_RAW, QUOTE_SHA, run, settlement, stop
from test_run_budget_migration import rows, sealed17  # noqa: F401 - independently sealed predecessor


class PublicationInterrupted(BaseException):
    """Exit publication without unwinding the retained launching phase."""


@pytest.mark.oracle
def test_linux_recovery_keeps_accepted_budget_write(deployment, candidate, sealed17, monkeypatch):
    old_config, project, prior_snapshot = sealed17
    root = install.DEFAULT_DATA_ROOT
    prior_rows = rows(prior_snapshot / "lattice.sqlite3")
    shutil.copy2(prior_snapshot / "lattice.sqlite3", root / "lattice.sqlite3")
    shutil.copytree(prior_snapshot / "blobs", root / "blobs")
    shutil.copytree(install.SOURCE_ROOT / "workflow_packs", candidate / "package/workflow_packs")
    config = replace(old_config, data_root=root)
    monkeypatch.setattr(install, "installed_runtime_version", lambda _: "0.3.1")
    monkeypatch.setattr(run_budget, "time", SimpleNamespace(time=lambda: NOW))

    observed = {}
    attempt_request = _start("publication-budget-attempt")
    invoice = settlement(key="publication-budget-invoice")

    def candidate_accepts_then_operator_exits(runtime, version):
        assert (runtime, version) == (candidate.name, "0.3.1")
        assert install.CURRENT_LINK.resolve(strict=True) == candidate
        assert deployment.manager.props["ActiveState"] == "active"
        assert install.read_maintenance_record()["phase"] == "launching"
        assert rows(config.database)["schema_migrations"][-1][0] == 18
        observed["stale"] = snapshot.create_online_snapshot(root, reason="before accepted publication write")
        store = LatticeStore(config)
        run_id = run({"store": store, "project": project}, key="installer-publication")
        attempt = store.start_run_attempt(run_id, attempt_request)
        stop(store, attempt)
        attempt_id = attempt["attempt_id"]
        observed.update(run_id=run_id, attempt_id=attempt_id,
                        settlement=store.settle_run_budget(attempt_id, invoice))
        raise PublicationInterrupted("operator interrupted after the candidate accepted a write")

    install.write_maintenance_record(phase="stopped", prior=deployment.prior,
                                     snapshot=prior_snapshot, target=candidate, target_version="0.3.1")
    install.stop_publication_jobs(deployment.prior)
    monkeypatch.setattr(install, "verify_live_service", candidate_accepts_then_operator_exits)
    with install.maintenance_lock():
        with pytest.raises(PublicationInterrupted, match="accepted a write"):
            install.publish_runtime(candidate, snapshot=prior_snapshot, prior=deployment.prior, record=True)

    record = install.read_maintenance_record()
    assert record["phase"] == "launching"
    accepted_heads = install.append_stream_heads(config.database)
    assert accepted_heads != record["post_migration_heads"]
    published_unit = deployment.unit.read_bytes()
    service_effects = [call for call in deployment.manager.calls if call[0] != "show"]
    assert [call[0] for call in service_effects].count("start") == 1

    def unavailable(*_args):
        raise RuntimeError("planted unavailable candidate health")

    monkeypatch.setattr(install, "verify_live_service", unavailable)
    with install.maintenance_lock():
        with pytest.raises(install.MaintenanceRecoveryRefused, match="admitted work"):
            install.recover_maintenance()
    refused = install.read_maintenance_record()
    assert refused["refusal"] and refused["phase"] == "launching"
    assert install.append_stream_heads(config.database) == accepted_heads
    assert deployment.unit.read_bytes() == published_unit
    assert install.CURRENT_LINK.resolve(strict=True) == candidate
    assert [call for call in deployment.manager.calls if call[0] != "show"] == service_effects

    health_calls = []

    def healthy(runtime, version):
        assert (runtime, version) == (candidate.name, "0.3.1")
        assert deployment.manager.props["ActiveState"] == "active"
        health_calls.append(runtime)

    monkeypatch.setattr(install, "verify_live_service", healthy)
    with install.maintenance_lock():
        assert install.recover_maintenance()
    assert health_calls == [candidate.name]
    assert not install.maintenance_record_path().exists()
    assert install.CURRENT_LINK.resolve(strict=True) == candidate
    assert deployment.unit.read_bytes() == published_unit
    assert [call for call in deployment.manager.calls if call[0] != "show"] == service_effects

    run_id, attempt_id = observed["run_id"], observed["attempt_id"]
    stale = observed["stale"]
    assert verify_snapshot_v5(stale)["schema_version"] == 18
    stale_root = deployment.root / "restore-without-accepted-write"
    snapshot.restore_snapshot(stale, stale_root)
    stale_store = LatticeStore(replace(config, data_root=stale_root))
    assert stale_store.get_project(project["project_id"])["title"] == project["title"]
    with pytest.raises(LatticeNotFound):
        stale_store.get_run_budget(run_id)

    recovered = LatticeStore(config)
    budget = recovered.get_run_budget(run_id)
    assert budget["exposure_units"] == "60"
    assert [attempt["attempt_id"] for attempt in budget["attempts"]] == [attempt_id]
    storage = budget["attempts"][0]["liabilities"]["storage"]
    assert storage == {"maximum_units": "20", "charged_units": None, "settlement_sha256": None}
    assert recovered.blobs.get(QUOTE_SHA) == QUOTE_RAW
    assert recovered.blobs.get(INVOICE_SHA) == INVOICE_RAW
    assert recovered.settle_run_budget(attempt_id, invoice) == observed["settlement"]
    assert recovered.get_run_budget_account("shared")["exposure_units"] == "60"
    assert install.append_stream_heads(config.database) == accepted_heads
    assert rows(prior_snapshot / "lattice.sqlite3") == prior_rows
