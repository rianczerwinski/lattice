"""Real native publication and history interpretation; no running services."""
from __future__ import annotations

import copy
import importlib.util
import json
import os
from pathlib import Path
import sqlite3

import pytest

from lattice import LatticeConfig, LatticeStore
from lattice.canonical import canonical_bytes, sha256_bytes
from lattice.conversation_contracts import ConversationSend, ConversationSteer, ConversationContinue
from lattice.conversations import ConversationStore
from lattice.conversation_service import ConversationService
from test_restore_qualification import qualifier
from test_restore_qualification_current import online_case
from test_snapshot_restore_boundary import pending


def verifier_module():
    path = Path(os.environ.get("RESTORE_CONSUMER_VERIFIER", Path(__file__).parents[1] / "ops/verify_execution_consolidation.py"))
    spec = importlib.util.spec_from_file_location("restore_consumer_verifier", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def history_seed(lattice_env):
    env = lattice_env
    conversation, _ = pending(env)
    first = ConversationService(env["store"]).seal(conversation)
    attempt = env["store"].create_attempt(first["invocation_id"], "completed-history", "fixture", 2**31)
    env["store"].finish_successful_attempt(attempt["attempt_id"], response="Completed history λ must survive", artifacts=[], journal_path="fixture:history", runtime_receipt={})
    conversations = ConversationStore(env["store"])
    conversations.send(conversation, ConversationSend(expected_revision=conversations.get(conversation)["revision"], idempotency_key="pending-history", prompt="Pending exact request λ must survive"))
    conversations.steer(conversation, ConversationSteer(expected_revision=conversations.get(conversation)["revision"], idempotency_key="history-steer", content="Retain the pending correction"))
    with env["store"]._connect() as db:
        complete = dict(db.execute("SELECT * FROM conversation_rounds WHERE state='completed'").fetchone())
        request = dict(db.execute("SELECT * FROM conversation_rounds WHERE state<>'completed'").fetchone())
    return conversation, complete, request


@pytest.fixture
def continued_case(history_seed, online_case, monkeypatch):
    case = online_case
    original = qualifier._project_continuation
    conversation, completed, pending_request = history_seed
    def continuation(*args, **kwargs):
        result = original(*args, **kwargs)
        if kwargs["parent_id"] == case.canonical["invocation_id"]:
            store = LatticeStore(LatticeConfig(data_root=case.destination, axisvi_root=None))
            service = ConversationService(store)
            preview = service.preview(conversation, policy="portable")
            assert preview["history"]["completed_rounds"][0]["response"] == "Completed history λ must survive"
            assert preview["request"]["prompt"] == "Pending exact request λ must survive"
            sealed = service.seal(conversation, continuation=ConversationContinue(expected_revision=preview["revision"], expected_preview_sha256=preview["preview_sha256"], idempotency_key="continue-pending-history", policy="portable"))
            attempt = store.create_attempt(sealed["invocation_id"], "continued-history", "new-fixture", 2**31)
            store.finish_successful_attempt(attempt["attempt_id"], response="Explicit pending completion", artifacts=[], journal_path="fixture:continued-history", runtime_receipt={})
        return result
    monkeypatch.setattr(qualifier, "_project_continuation", continuation)
    receipt = qualifier.run(**case.kwargs)
    runtime = json.loads(case.kwargs["runtime_manifest"].read_bytes())
    browser = json.loads(case.kwargs["browser_receipt"].read_bytes())
    case.receipt, case.completed, case.pending = receipt, completed, pending_request
    case.verifier = verifier_module()
    case.verify_kwargs = dict(historical_roots={}, runtime={"runtime_artifact_id": runtime["generated_object"]["artifact_id"]}, canonical_data_root=case.env["config"].data_root, browser=browser)
    return case


@pytest.mark.oracle
def test_v2_consumers_independently_accept_detachment_and_real_history_continuation(continued_case):
    case = continued_case
    result = case.verifier.verify_restore_receipt(case.receipt, **case.verify_kwargs)
    assert result["child_invocation_id"] == case.receipt["child_invocation_id"]
    assert case.receipt["source_state_digest"] != case.receipt["restored_pre_continuation_state_digest"]
    assert case.receipt["canonical_pre_boot_id"] == case.receipt["canonical_post_boot_id"]
    with sqlite3.connect(case.destination / "lattice.sqlite3") as db:
        db.row_factory = sqlite3.Row
        assert dict(db.execute("SELECT * FROM conversation_rounds WHERE round_id=?", (case.completed["round_id"],)).fetchone()) == case.completed
        current = dict(db.execute("SELECT * FROM conversation_rounds WHERE round_id=?", (case.pending["round_id"],)).fetchone())
        assert current["state"] == "completed"
        assert (current["request_json"], current["request_sha256"]) == (case.pending["request_json"], case.pending["request_sha256"])


@pytest.mark.regression
@pytest.mark.parametrize("fault", ["capture-id", "source", "publication", "pre-digest", "restart", "parent", "child"])
def test_v2_consumer_rejects_wrong_evidence_even_with_truthy_reports(continued_case, fault):
    case = continued_case
    value = copy.deepcopy(case.receipt)
    if fault == "capture-id":
        value["snapshot_artifact_id"] = "artifact:00000000-0000-4000-8000-000000000000"
    elif fault == "source":
        case.verify_kwargs["canonical_data_root"] = case.saved
    elif fault == "publication":
        descriptor = value["independent_recovery_verification"]["publication_database"]
        Path(descriptor["path"]).write_bytes(b"corrupt publication")
    elif fault == "pre-digest":
        value["restored_pre_continuation_state_digest"] = "0" * 64
    elif fault == "restart":
        value["canonical_service_restart_requested"] = True
    elif fault == "parent":
        value["parent_invocation_id"] = value["browser_parent_invocation_id"]
    else:
        value["child_invocation_id"] = value["canonical_continuation_invocation_id"]
    with pytest.raises(case.verifier.ConsolidationVerificationError):
        case.verifier.verify_restore_receipt(value, **case.verify_kwargs)


@pytest.mark.regression
@pytest.mark.parametrize("fault", ["completed", "pending", "reactivate", "checkpoint", "blob", "pointer"])
def test_v2_consumer_rechecks_actual_history_after_receipt_creation(continued_case, fault):
    case = continued_case
    if fault in {"completed", "pending", "reactivate", "checkpoint"}:
        # Existing corruption seam appends a correctly hashed ledger update
        # while bypassing only the row's write guard. The semantic history
        # check must reject it, independently of those production triggers.
        from test_snapshot_independent import forge_later_row
        if fault == "completed":
            forge_later_row(case.destination, "conversation_rounds", "round_id=" + repr(case.completed["round_id"]), {"admission_revision": case.completed["admission_revision"] + 1})
        elif fault == "pending":
            forge_later_row(case.destination, "conversation_rounds", "round_id=" + repr(case.pending["round_id"]), {"request_json": "{}", "request_sha256": sha256_bytes(b"{}")})
        elif fault == "checkpoint":
            forge_later_row(case.destination, "conversation_checkpoints", "checkpoint_id=" + repr(case.completed["checkpoint_id"]), {"content_json": "{}", "content_sha256": sha256_bytes(b"{}")})
        else:
            forge_later_row(case.destination, "attempts", "attempt_id=" + repr(case.active["attempt_id"]), {"state": "running"})
    elif fault == "blob":
        digest = case.canonical["output_block"]["content_sha256"]
        (case.destination / "blobs" / digest[:2] / digest).write_bytes(b"wrong retained bytes")
    else:
        (case.destination / "acceptance/historical-restore.json").write_bytes(b"{}")
    if fault in {"completed", "pending", "reactivate", "checkpoint"}:
        case.receipt["restored_post_continuation_state_digest"] = case.verifier._database_state_digest(case.destination / "lattice.sqlite3")
    reason = "preflight source bytes differ" if fault == "pointer" else "independent verification"
    with pytest.raises(case.verifier.ConsolidationVerificationError, match=reason):
        case.verifier.verify_restore_receipt(case.receipt, **case.verify_kwargs)


@pytest.mark.regression
@pytest.mark.parametrize("fault", ["capture", "publication", "limits", "boot-observation"])
def test_v2_consumer_rejects_forged_publication_and_source_claims(continued_case, fault):
    case = continued_case
    receipt = case.receipt
    report = receipt["independent_recovery_verification"]
    if fault == "capture":
        digest = case.canonical["output_block"]["content_sha256"]
        (case.saved / "blobs" / digest[:2] / digest).write_bytes(b"corrupt capture after report")
    elif fault == "publication":
        # Forge a self-consistent report around a later altered publication.
        # Native strict publication verification must remain authoritative.
        descriptor = report["publication_database"]
        database = Path(descriptor["path"])
        with sqlite3.connect(database) as db:
            db.create_function("lattice_replaying", 0, lambda: 0)
            db.create_function("lattice_stamp", 0, lambda: "20261027T000000")
            db.create_function("lattice_integrity_hash", -1, lambda *args: sha256_bytes(canonical_bytes(list(args))))
            db.execute("DROP TRIGGER conversation_request_immutable")
            db.execute("UPDATE conversation_rounds SET admission_revision=admission_revision+1 WHERE round_id=?", (case.completed["round_id"],))
        old_sha = descriptor["sha256"]
        descriptor["sha256"] = case.verifier.sha256_file(database)
        for source in report["generated_object"]["sources"]:
            if source["sha256"] == old_sha:
                source["sha256"] = descriptor["sha256"]
        report["restored_state_digest"] = case.verifier._database_state_digest(database)
        receipt["restored_pre_continuation_state_digest"] = report["restored_state_digest"]
        _rebind_preflight(receipt)
    elif fault == "limits":
        report["validation_limits"]["spool_bytes"] += 1
        _rebind_preflight(receipt)
    else:
        receipt["canonical_post_boot_id"] = ""
    with pytest.raises(case.verifier.ConsolidationVerificationError):
        case.verifier.verify_restore_receipt(receipt, **case.verify_kwargs)


def _rebind_preflight(receipt):
    report = receipt["independent_recovery_verification"]
    for source in receipt["generated_object"]["sources"]:
        if source["revision"] is None:
            path = Path(source["ref"].removeprefix("file:"))
            path.write_bytes(canonical_bytes(report))
            source["sha256"] = sha256_bytes(canonical_bytes(report))
            return
    raise AssertionError("fixture has no retained preflight source")


@pytest.mark.contract
@pytest.mark.parametrize("version", ["1.0", "2.0"])
def test_bundle_preserves_both_explicit_receipt_versions(tmp_path, monkeypatch, version):
    from ops import build_execution_closure_bundle as bundler
    from test_execution_closure_bundle import _inputs
    paths = _inputs(tmp_path)
    receipt = json.loads(paths["restore_continuation"].read_bytes())
    receipt["contract_version"] = f"LatticeRestoreContinuationReceipt/{version}"
    paths["restore_continuation"].write_bytes(canonical_bytes(receipt))
    bundle = bundler.build_bundle(paths, tmp_path / "bundle.json")
    assert bundle["evidence"]["restore_continuation"]["sha256"] == sha256_bytes(paths["restore_continuation"].read_bytes())
    bundler.write_bundle(paths, tmp_path / "bundle.json")
    verifier = verifier_module()
    class ReachedRuntimeVerification(Exception):
        pass
    monkeypatch.setattr(verifier, "_database_profiles", lambda _: {})
    monkeypatch.setattr(verifier, "verify_runtime_manifest", lambda *a, **k: (_ for _ in ()).throw(ReachedRuntimeVerification()))
    with pytest.raises(ReachedRuntimeVerification):
        verifier.verify(bundle_path=tmp_path / "bundle.json", data_root=tmp_path / "data", axisvi_root=tmp_path, forbidden_files=[], rerun_suites=False, rerun_doctor=False)


@pytest.mark.contract
@pytest.mark.parametrize("fault", [None, "equality", "restart"])
def test_legacy_v1_consumer_retains_exact_equality_and_restart_rules(lattice_env, tmp_path, fault):
    from test_restore_qualification import _evidence
    evidence = _evidence(lattice_env, tmp_path)
    receipt = qualifier.build_receipt(runtime_manifest=evidence["runtime_path"], browser_receipt=evidence["browser_path"], snapshot_root=evidence["snapshot"], restored_root=evidence["restored_root"], pre_restart_boot_id="before", post_restart_boot_id="after", browser_parent_invocation_id=evidence["parent"]["invocation_id"], canonical_continuation={"state":"succeeded", "invocation_id":evidence["canonical"]["invocation_id"], "manifest_sha256":evidence["canonical"]["manifest_sha256"], "parent_invocation_id":evidence["parent"]["invocation_id"]}, restored_child={"state":"succeeded", "invocation_id":evidence["child"]["invocation_id"], "manifest_sha256":evidence["child"]["manifest_sha256"], "parent_invocation_id":evidence["canonical"]["invocation_id"]}, restored_pre_state_digest=evidence["restored_pre"])
    runtime = json.loads(evidence["runtime_path"].read_bytes())
    kwargs = dict(historical_roots={}, runtime={"runtime_artifact_id":runtime["generated_object"]["artifact_id"]}, canonical_data_root=lattice_env["config"].data_root, browser=json.loads(evidence["browser_path"].read_bytes()))
    verifier = verifier_module()
    if fault == "equality":
        receipt["restored_pre_continuation_state_digest"] = "0" * 64
    elif fault == "restart":
        receipt["post_restart_boot_id"] = receipt["pre_restart_boot_id"]
    if fault:
        with pytest.raises(verifier.ConsolidationVerificationError, match="exact snapshot generation|restart the canonical"):
            verifier.verify_restore_receipt(receipt, **kwargs)
    else:
        assert verifier.verify_restore_receipt(receipt, **kwargs)["child_invocation_id"] == receipt["child_invocation_id"]


@pytest.mark.contract
def test_bundle_refuses_unknown_restore_contract(tmp_path):
    from ops import build_execution_closure_bundle as bundler
    from test_execution_closure_bundle import _inputs
    paths = _inputs(tmp_path)
    receipt = json.loads(paths["restore_continuation"].read_bytes())
    receipt["contract_version"] = "LatticeRestoreContinuationReceipt/3.0"
    paths["restore_continuation"].write_bytes(canonical_bytes(receipt))
    with pytest.raises(bundler.ClosureBundleFailure, match="not exact canonical"):
        bundler.build_bundle(paths, tmp_path / "bundle.json")
