"""A recovered execution reopens its retained request before provider launch."""

import asyncio
import base64
from hashlib import sha256
import json
from pathlib import Path
import sys

import pytest

from lattice import LatticeStore
from lattice.canonical import canonical_bytes
from lattice.contracts import ExecuteRequest, ExecutionSubmissionV1
from lattice.execution import adapters
from lattice.store import LatticeConflict
from lattice.supervisor import ExecutionSupervisor


VERSION = "mver_" + "1" * 64
MODEL = "claude-sonnet-4-6"


def executable(path, body):
    path.write_text(f"#!{sys.executable}\n{body}", encoding="utf-8")
    path.chmod(0o700)
    return str(path)


def submission():
    return ExecutionSubmissionV1(
        external_project_key="octopus.model-execution", operation_key="materials-model:" + "2" * 64,
        actor="octopus.materials", workflow_role="material-processing", idempotency_key="fixture:guarded-dispatch",
        prompt="Use this synthetic saved source.",
        route={"provider": "anthropic", "harness": "claude", "model": MODEL},
        output_contract={"mode": "json", "json_schema": {"type": "object", "additionalProperties": False,
                         "required": ["answer"], "properties": {"answer": {"type": "string"}}}},
    )


@pytest.mark.oracle
@pytest.mark.parametrize("case,failure", [
    ("approved", None), ("withdrawn", "material_authority_denied"),
    ("changed-request", "material_authority_unavailable"), ("unavailable", "material_authority_unavailable"),
])
def test_provider_launch_uses_current_material_access_after_seal(lattice_env, tmp_path, monkeypatch, case, failure):
    request = submission()
    native = request.model_dump(mode="json")
    if case == "changed-request":
        native["prompt"] = "Different source context."
    body = json.dumps({"contract": "MaterialProcessingRequest/1", "scope": "research",
                       "native_request": native}).encode("utf-8")
    digest = sha256(body).hexdigest()
    request = ExecutionSubmissionV1.model_validate(request.model_dump(mode="json") | {
        "material_authority": {"version_id": VERSION, "sha256": digest, "scopes": ["research", "private"]},
    })
    scope = tmp_path / "reader-state"
    scope.write_text("allowed", encoding="utf-8")
    reader_calls = tmp_path / "material-reads"
    reader = executable(tmp_path / "reader", f'''
import json, pathlib, sys
assert sys.argv[1:] == ["--base-url", "http://127.0.0.1:8000", "--timeout", "5", "reader",
                        "--scope=research", "--scope=private"]
state = pathlib.Path({str(scope)!r}).read_text()
if state == "unavailable":
    sys.exit(4)
for line in sys.stdin:
    request = json.loads(line)
    with pathlib.Path({str(reader_calls)!r}).open("a") as trace:
        trace.write(request["operation"] + "\\n")
    assert request["version_id"] == {VERSION!r} and request["expected_sha256"] == {digest!r}
    reply = {{"request_id": request["request_id"]}}
    if state == "withdrawn":
        reply.update(outcome="failed", code="MATERIAL_UNAVAILABLE")
    elif request["operation"] == "describe":
        reply.update(outcome="succeeded", result={{"contract": "MaterialVersion/1", "id": {VERSION!r},
             "sha256": {digest!r}, "scope": "research", "producer": "material-processing",
             "kind": "processing-request", "byte_length": {len(body)}}})
    else:
        assert request["operation"] == "open" and request["max_bytes"] == 2 * 1024 * 1024
        reply.update(outcome="succeeded", result={{"contract": "MaterialReaderContent/1", "state": "retained",
             "version_id": {VERSION!r}, "sha256": {digest!r}, "content_base64": {base64.b64encode(body).decode()!r}}})
    print(json.dumps(reply), flush=True)
''')

    provider_started = tmp_path / "provider-started"
    provider = executable(tmp_path / "claude", f'''
import json, pathlib, sys
pathlib.Path({str(provider_started)!r}).touch(exist_ok=False)
assert pathlib.Path({str(reader_calls)!r}).read_text() == "describe\\nopen\\n"
request = json.loads(sys.stdin.readline())
assert {request.prompt!r} in request["message"]["content"]
print(json.dumps({{"type": "system", "subtype": "init", "model": {MODEL!r}}}), flush=True)
print(json.dumps({{"type": "result", "subtype": "success", "is_error": False,
                  "structured_output": {{"payload": {{"answer": "synthetic result"}}}}}}), flush=True)
''')

    monkeypatch.setattr("lattice.material_dispatch.resolve_materials_reader", lambda: reader)
    monkeypatch.setattr(adapters.shutil, "which", lambda _: provider)
    monkeypatch.setattr(adapters, "_cli_version", lambda _: "fixture")
    reservation = lattice_env["lattice"].seal_execution_submission(request)
    assert not reader_calls.exists() and not provider_started.exists()
    if case in ("withdrawn", "unavailable"):
        scope.write_text(case, encoding="utf-8")
    reopened = LatticeStore(lattice_env["config"])
    runner = ExecutionSupervisor(reopened)

    async def dispatch():
        try:
            result = await runner.execute(reservation["invocation_id"],
                                          ExecuteRequest.for_external_submission(request.idempotency_key))
            await asyncio.wait_for(asyncio.shield(runner._tasks[result["attempt_id"]]), timeout=15)
            return reopened.get_attempt(result["attempt_id"])
        finally:
            await runner.stop()

    attempt = asyncio.run(dispatch())
    journal = Path(attempt["journal_path"])
    assert (journal / "request.json").is_file(), "The read must follow native prompt preparation"
    assert provider_started.exists() == (failure is None)
    assert attempt["failure_kind"] == failure
    observation = journal / "material-dispatch-authority.json"
    assert observation.exists() == (failure is None)
    if failure is None:
        assert json.loads(observation.read_bytes())["source"]["version_id"] == VERSION
        assert "material-dispatch-authority.json" in attempt["runtime_receipt"]["files"]
        assert attempt["state"] == "succeeded"
    else:
        assert json.loads((journal / "terminal.json").read_bytes())["failure_kind"] == failure
        assert attempt["state"] == "failed"


@pytest.mark.contract
def test_legacy_submission_keeps_its_existing_durable_field_roster(lattice_env):
    request = submission()
    fields = {"contract_version", "external_project_key", "operation_key", "actor", "workflow_role", "prompt",
              "context_block_ids", "parent_invocation_ids", "route", "output_contract", "idempotency_key"}
    value = request.model_dump(mode="json")
    assert set(value) == fields
    old = lattice_env["lattice"].seal_execution_submission(request)
    new = lattice_env["lattice"].seal_execution_submission(
        ExecutionSubmissionV1.model_validate(value | {"material_authority": None}))
    assert old["invocation_id"] == new["invocation_id"]
    assert lattice_env["store"].material_dispatch_request(old["invocation_id"]) is None


@pytest.mark.oracle
def test_guarded_operation_cannot_be_reserved_without_material_authority(lattice_env):
    body = submission().model_dump(mode="json") | {"operation_key": "guarded-materials-model:" + "3" * 64}
    with pytest.raises(ValueError, match="requires its retained source authority"):
        ExecutionSubmissionV1.model_validate(body)
    request = ExecutionSubmissionV1.model_validate(body | {
        "material_authority": {"version_id": VERSION, "sha256": "4" * 64, "scopes": ["research"]},
    })
    stored = lattice_env["lattice"].seal_execution_submission(request)
    binding = lattice_env["store"].material_dispatch_request(stored["invocation_id"])
    assert binding["material_authority"] == request.material_authority.model_dump(mode="json")


@pytest.mark.oracle
def test_removing_the_stored_authority_cannot_turn_off_the_dispatch_check(lattice_env):
    original = submission().model_dump(mode="json")
    request = ExecutionSubmissionV1.model_validate(original | {
        "material_authority": {"version_id": VERSION, "sha256": "3" * 64, "scopes": ["research"]},
    })
    saved = lattice_env["lattice"].seal_execution_submission(request)
    store = lattice_env["store"]
    assert store.material_dispatch_request(saved["invocation_id"]) == request.model_dump(mode="json")
    with store.transaction() as connection:
        connection.execute("UPDATE external_operations SET request_json=? WHERE invocation_id=?",
                           (canonical_bytes(original).decode("utf-8"), saved["invocation_id"]))
    with pytest.raises(LatticeConflict, match="no longer binds"):
        store.material_dispatch_request(saved["invocation_id"])
