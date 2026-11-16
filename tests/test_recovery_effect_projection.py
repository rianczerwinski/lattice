"""Explicit recovery projections preserve evidence and effect admission.

Synthetic admitted provider records and real Store/CAS only; no provider,
subprocess, historical repair directory or private runtime is required.
"""
import hashlib
import json

import pytest

from lattice.canonical import canonical_bytes
from lattice.contracts import AttemptState
from lattice.conversation_contracts import ConversationContinue
from lattice.conversation_service import ConversationService
from lattice.observations import ObservationStore
from lattice.store import LatticeConflict
from test_conversation_recovery import attempt
from test_provider_evidence import prepared


MARKER = "disposed-failed-output-cafe-"
BULK = MARKER * 8192


def boundary(env, tmp_path, extra=None):
    identity, attempt_id, _, _ = prepared(env, tmp_path, mutating=True)
    messages = [
        {"type": "item.started", "item": {
            "id": "bulk", "type": "command_execution",
            "command": "synthetic failed read", "status": "in_progress"}},
        {"type": "item.completed", "item": {
            "id": "bulk", "type": "command_execution",
            "command": "synthetic failed read", "status": "failed",
            "exit_code": 1, "aggregated_output": BULK}},
    ]
    if extra == "failed-command":
        messages.extend([
            {"type": "item.started", "item": {
                "id": "unresolved", "type": "command_execution",
                "command": "synthetic possible mutation", "status": "in_progress"}},
            {"type": "item.completed", "item": {
                "id": "unresolved", "type": "command_execution",
                "status": "failed", "exit_code": 1}},
        ])
    elif extra == "unknown-record":
        messages.append({"type": "unknown-future-action", "action": "unresolved"})
    raw = b"".join(canonical_bytes(message) + b"\n" for message in messages)
    observations = ObservationStore(env["store"])
    observations.append(attempt_id, "stdout", raw)
    observations.append(attempt_id, "stderr", b"small retained diagnostic\n")
    env["store"].finish_attempt(
        attempt_id, state=AttemptState.failed, failure_kind="context_limit")
    service = ConversationService(env["store"])
    original = service.preview(identity)
    return identity, attempt_id, raw, observations, service, original


def selection(preview, channel="stdout"):
    source = next(item for item in preview["available_context"]["observations"]
                  if item["channel"] == channel)
    return {"omitted_observation_ids": [source["observation_id"]],
            "reason": "Keep exact evidence; send disposed action references instead of raw output."}


def dispose(effect, value="do_not_repeat"):
    return {"attempt_id": effect["attempt_id"], "tool_id": effect["tool_id"],
            "disposition": value, "evidence": "Operator inspected the exact synthetic boundary."}


def continuation(preview, selected, dispositions, *, confirmed=True):
    return ConversationContinue(
        expected_revision=preview["revision"],
        expected_preview_sha256=preview["preview_sha256"],
        idempotency_key="effect-projection-continuation",
        context_selection=selected, effect_dispositions=dispositions,
        confirmed_reason_sha256s=(
            [item["reason_sha256"] for item in preview["required_confirmations"]]
            if confirmed else []))


@pytest.mark.regression
@pytest.mark.parametrize("disposition", [
    "do_not_repeat", "confirmed_applied", "confirmed_not_applied"])
def test_selected_disposed_bulk_stays_retained_but_not_reembedded(
        lattice_env, tmp_path, disposition):
    env = lattice_env
    identity, attempt_id, raw, observations, service, before = boundary(env, tmp_path)
    original = before["history"]["uncertain_effects"][0]
    assert BULK in json.dumps(original)
    selected = selection(before)
    dispositions = [dispose(original, disposition)]
    preview = service.preview(
        identity, context_selection=selected, effect_dispositions=dispositions)
    assert preview["blockers"] == []
    assert preview["history"]["unfinished_observations"][0]["channel"] == "stderr"
    assert MARKER not in json.dumps(preview["history"]), "disposed bulk was reembedded"
    projected = preview["history"]["uncertain_effects"][0]
    assert (projected["attempt_id"], projected["tool_id"]) == (
        original["attempt_id"], original["tool_id"])
    assert projected["disposition"] == disposition
    request_bytes = canonical_bytes(original["request"])
    source = next(item for item in before["available_context"]["observations"]
                  if item["channel"] == "stdout")
    assert projected["request"] == {
        "kind": "disposed-effect-reference-v1",
        "sha256": hashlib.sha256(request_bytes).hexdigest(),
        "byte_count": len(request_bytes),
        "observation_id": source["observation_id"],
        "observation_sha256": hashlib.sha256(raw).hexdigest(),
    }
    assert len(canonical_bytes(preview["history"])) < 8192
    projection = next(item for item in preview["omissions"]
                      if item["kind"] == "disposed_effect_request")
    assert projection["identity"] == {
        "attempt_id": attempt_id, "tool_id": original["tool_id"]}
    assert projection["sha256"] == hashlib.sha256(request_bytes).hexdigest()
    assert projection["byte_count"] == len(request_bytes)
    assert projection["source_observation"] == source
    assert projection["disposition_sha256"] == hashlib.sha256(
        canonical_bytes(dispositions[0])).hexdigest()
    assert projection["projected_sha256"] == hashlib.sha256(
        canonical_bytes(projected)).hexdigest()
    assert projection["reason"] == selected["reason"]
    _, _, blocks = service._prepare(preview)
    assert blocks[0].evidence_level == "source-bound-history-projection"
    assert blocks[0].transformation["kind"] == "selected-conversation-history-v1"
    assert blocks[0].transformation["omissions"] == preview["omissions"]
    assert blocks[0].transformation["summarized"] is False
    assert blocks[0].transformation["initiated_by"] == "operator"
    with pytest.raises(LatticeConflict, match="explicit context confirmation"):
        service.seal(identity, continuation=continuation(
            preview, selected, dispositions, confirmed=False))
    request = continuation(preview, selected, dispositions)
    receipt = service.seal(identity, continuation=request)
    assert service.seal(identity, continuation=request) == receipt
    compiled = env["lattice"].inspect(receipt["invocation_id"])["compiled_prompt"]
    assert MARKER not in compiled
    assert original["tool_id"] in compiled and disposition in compiled
    assert "request 1" in compiled
    with env["store"]._connect() as conn:
        persisted = json.loads(conn.execute(
            "SELECT recovery_json FROM conversation_executions WHERE invocation_id=?",
            (receipt["invocation_id"],)).fetchone()[0])
    assert projection in persisted["omissions"]
    assert persisted["effect_dispositions"] == dispositions
    assert observations.bytes(attempt_id, "stdout") == raw
    assert service._history(identity)[-1] == before["history"]["uncertain_effects"]
    # A later failed round carries the selection and dispositions without bulk.
    active = attempt(env, receipt)
    env["store"].finish_attempt(
        active["attempt_id"], state=AttemptState.interrupted,
        failure_kind="operator_interruption")
    later = ConversationService(env["store"]).preview(identity)
    assert later["history"]["uncertain_effects"] == [projected]
    assert later["blockers"] == []
    assert observations.bytes(attempt_id, "stdout") == raw


@pytest.mark.regression
@pytest.mark.parametrize("omission", [None, "stderr"])
def test_disposition_alone_or_other_channel_does_not_omit_effect_payload(
        lattice_env, tmp_path, omission):
    identity, _, _, _, service, before = boundary(lattice_env, tmp_path)
    original = before["history"]["uncertain_effects"]
    selected = selection(before, omission) if omission else None
    preview = service.preview(
        identity, context_selection=selected,
        effect_dispositions=[dispose(original[0])])
    assert preview["history"]["uncertain_effects"] == original
    assert BULK in json.dumps(preview["history"])
    assert not any(item["kind"] == "disposed_effect_request"
                   for item in preview["omissions"])


@pytest.mark.regression
@pytest.mark.parametrize("extra", ["failed-command", "unknown-record"])
def test_selected_bulk_cannot_dispose_neighboring_uncertain_effect(
        lattice_env, tmp_path, extra):
    identity, attempt_id, raw, observations, service, before = boundary(
        lattice_env, tmp_path, extra)
    first, unresolved = before["history"]["uncertain_effects"]
    selected = selection(before)
    dispositions = [dispose(first)]
    preview = service.preview(
        identity, context_selection=selected, effect_dispositions=dispositions)
    assert preview["history"]["uncertain_effects"][0]["request"]["kind"] == (
        "disposed-effect-reference-v1")
    assert preview["history"]["uncertain_effects"][1] == unresolved
    blocker = next((item for item in preview["blockers"]
                    if item["code"] == "uncertain_mutating_effect"), None)
    assert blocker is not None, "selection/disposition erased an unresolved-effect guard"
    assert blocker["effects"] == [unresolved]
    with pytest.raises(LatticeConflict, match="uncertain_mutating_effect"):
        service.seal(identity, continuation=continuation(
            preview, selected, dispositions))
    with pytest.raises(LatticeConflict, match="does not name"):
        service.preview(identity, context_selection=selected, effect_dispositions=[
            {**dispositions[0], "attempt_id": "wrong-attempt"}])
    assert observations.bytes(attempt_id, "stdout") == raw
    assert service._history(identity)[-1] == before["history"]["uncertain_effects"]
