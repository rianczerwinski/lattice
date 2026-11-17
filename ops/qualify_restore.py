#!/usr/bin/env python3
"""Qualify configured online backup and isolated detached-restore continuation."""

from __future__ import annotations

import argparse
import json
import os
import signal
import socket
import sqlite3
import subprocess
import time
import urllib.error
import urllib.request
import uuid
from collections.abc import Mapping
from contextlib import closing
from dataclasses import asdict
from pathlib import Path
from typing import Any

from lattice.canonical import canonical_bytes, generated_object, sha256_bytes, strict_json_loads
from lattice.client import LatticeClient
from lattice.diagnostics import assess_data_root
from lattice.snapshot import verify_snapshot, _sha256_file
from lattice.snapshot_index import DEFAULT_LIMITS
from lattice.backup_recovery import limits as recovery_limits
from lattice.snapshot_verification import document, verify_snapshot_v5, verify_historical_restore


class RestoreQualificationFailure(RuntimeError):
    pass


def _standalone_environment(environment: Mapping[str, str]) -> dict[str, str]:
    return {key: value for key, value in environment.items() if key not in {"AXISVI_ROOT", "LATTICE_PUBLIC_URL", "LATTICE_FRAME_ORIGINS", "LATTICE_WORKFLOW_PACK_ROOTS"}}


def _runtime_lattice(runtime_manifest: Path) -> Path:
    """Use the attested runtime entrypoint for a non-Outport restored service."""

    executable = runtime_manifest.parent / ".venv" / "bin" / "lattice"
    if not executable.is_file():
        raise RestoreQualificationFailure(f"installed runtime has no Lattice executable: {executable}")
    return executable.resolve(strict=True)


def _validate_recovery_paths(data_root: Path, backup_root: Path | None, restored_root: Path) -> None:
    """Keep recovery evidence outside the tree that snapshots recursively capture."""

    for label, path in (("backup root", backup_root), ("restored root", restored_root)):
        if path is not None and (path == data_root or path.is_relative_to(data_root)):
            raise RestoreQualificationFailure(f"{label} must be outside the canonical Lattice data root")


def _free_port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return int(listener.getsockname()[1])


def _wait_health(base_url: str, *, previous_boot_id: str | None = None, timeout: float = 90.0) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    host = base_url.removeprefix("http://").removeprefix("https://").rstrip("/")
    last = "unreachable"
    while time.monotonic() < deadline:
        request = urllib.request.Request(f"{base_url.rstrip('/')}/api/health", headers={"Host": host})
        try:
            with urllib.request.urlopen(request, timeout=2) as response:
                value = json.loads(response.read())
            if isinstance(value, dict) and value.get("status") == "ok" and value.get("conversation_ready") is True and (previous_boot_id is None or value.get("boot_id") != previous_boot_id):
                return value
            last = repr(value)
        except (urllib.error.URLError, TimeoutError, OSError, json.JSONDecodeError) as error:
            last = str(error)
        time.sleep(0.2)
    raise RestoreQualificationFailure(f"Lattice service did not reach the required health generation: {last}")


def _run_json(command: list[str], *, environment: dict[str, str], pass_fds=(), runner=None) -> dict[str, Any]:
    runner = subprocess.run if runner is None else runner
    completed = runner(command, env=environment, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False, pass_fds=tuple(dict.fromkeys(pass_fds)))
    if completed.returncode != 0:
        detail = (completed.stderr or completed.stdout).decode("utf-8", errors="replace")[-8000:]
        raise RestoreQualificationFailure(f"installed command failed: {' '.join(command)}: {detail}")
    try:
        value = strict_json_loads(completed.stdout)
    except (UnicodeDecodeError, ValueError, json.JSONDecodeError) as error:
        raise RestoreQualificationFailure(f"installed command returned non-JSON: {' '.join(command)}") from error
    if not isinstance(value, dict):
        raise RestoreQualificationFailure("installed command returned no receipt object")
    return value


def _project_batch_request(project_id: str, operation_key: str, marker: str, parent_id: str, *, route: dict[str, Any] | None = None) -> dict[str, Any]:
    route = route if route is not None else {"provider": "openai", "model": "gpt-5.6-sol", "harness": "codex", "effort": "high", "execution_profile": "compiled-fresh", "tools": [], "permissions": [], "workspace": None, "sandbox": "read-only", "approval_policy": "never", "network_policy": "disabled"}
    return {
        "batch_id": f"batch_{uuid.uuid5(uuid.NAMESPACE_URL, operation_key).hex}",
        "specifications": [{
            "spec_id": "openai",
            "assembly": {
                "project_id": project_id,
                "actor_binding": {"kind": "direct"},
                "prompt": f"Reply in one sentence containing exact marker {marker}.",
                "parent_invocation_ids": [parent_id],
                "relation": "inherited_context_from",
                "context_mode": "standard",
            },
            "route": route,
            "concern_refs": [],
        }],
    }


def _project_continuation(client: LatticeClient, *, project_id: str, operation_key: str, marker: str, parent_id: str, timeout: float, route: dict[str, Any] | None = None) -> dict[str, Any]:
    request = _project_batch_request(project_id, operation_key, marker, parent_id, route=route)
    preview = client._request("POST", "/api/v1/invocation-batches/preview", request)
    reasons = preview.get("confirmation_reasons") if isinstance(preview, dict) else None
    if not isinstance(reasons, list) or reasons:
        raise RestoreQualificationFailure("restore continuation unexpectedly requires operator confirmation")
    batch = client._request("POST", "/api/v1/invocation-batches", {
        **request,
        "idempotency_key": operation_key,
        "expected_preview_sha256": preview.get("preview_sha256"),
        "confirmed_reason_sha256s": [],
    })
    invocation_ids = batch.get("invocation_ids") if isinstance(batch, dict) else None
    if not isinstance(invocation_ids, list) or len(invocation_ids) != 1 or not isinstance(invocation_ids[0], str):
        raise RestoreQualificationFailure("restore continuation batch did not seal exactly one invocation")
    invocation_id = invocation_ids[0]
    deadline = time.monotonic() + timeout
    invocation: dict[str, Any] | None = None
    while time.monotonic() < deadline:
        value = client._request("GET", f"/api/v1/invocations/{invocation_id}")
        if isinstance(value, dict):
            invocation = value
            if value.get("state") in {"succeeded", "failed", "interrupted"}:
                break
        time.sleep(0.2)
    if not isinstance(invocation, dict) or invocation.get("state") != "succeeded":
        raise RestoreQualificationFailure(f"continuation did not succeed: {invocation.get('state') if isinstance(invocation, dict) else 'timeout'}")
    output = invocation.get("output_block")
    content = output.get("content") if isinstance(output, dict) else None
    content_sha256 = output.get("content_sha256") if isinstance(output, dict) else None
    if not isinstance(content, str) or marker not in content or sha256_bytes(content.encode("utf-8")) != content_sha256:
        raise RestoreQualificationFailure("continuation result omitted its semantic marker or exact output identity")
    return {"state": "succeeded", "invocation_id": invocation_id, "manifest_sha256": invocation.get("manifest_sha256"), "parent_invocation_id": parent_id}


def _server(installed_lattice: Path, environment: dict[str, str], port: int, log_root: Path) -> subprocess.Popen[bytes]:
    environment = {**environment, "LATTICE_HOST": "127.0.0.1"}
    with (log_root / "restored-service.stdout").open("xb") as stdout, (log_root / "restored-service.stderr").open("xb") as stderr:
        return subprocess.Popen([str(installed_lattice), "serve", "--port", str(port), "--log-level", "warning"], env=environment, stdin=subprocess.DEVNULL, stdout=stdout, stderr=stderr, start_new_session=True)


def _stop(process: subprocess.Popen[bytes]) -> None:
    if process.poll() is not None:
        return
    os.kill(process.pid, signal.SIGTERM)
    try:
        process.wait(timeout=20)
    except subprocess.TimeoutExpired:
        os.kill(process.pid, signal.SIGKILL)
        process.wait(timeout=10)


def _browser_dormant_parent(browser: dict[str, Any]) -> str:
    actions = browser.get("actions")
    dormant = [item for item in actions if isinstance(item, dict) and item.get("action") == "dormant-branch-return"] if isinstance(actions, list) else []
    if len(dormant) != 1 or not isinstance(dormant[0].get("invocation_ids"), list) or len(dormant[0]["invocation_ids"]) != 1:
        raise RestoreQualificationFailure("browser receipt has no unique dormant branch")
    return str(dormant[0]["invocation_ids"][0])


def build_receipt(
    *,
    runtime_manifest: Path,
    browser_receipt: Path,
    snapshot_root: Path,
    restored_root: Path,
    pre_restart_boot_id: str,
    post_restart_boot_id: str,
    browser_parent_invocation_id: str,
    canonical_continuation: dict[str, Any],
    restored_child: dict[str, Any],
    restored_pre_state_digest: str,
    recovery_verification: Path | None = None,
    inventory_limits=DEFAULT_LIMITS,
    restored_boot_id: str | None = None,
) -> dict[str, Any]:
    runtime_raw = runtime_manifest.read_bytes()
    runtime = strict_json_loads(runtime_raw)
    browser_raw = browser_receipt.read_bytes()
    browser = strict_json_loads(browser_raw)
    snapshot_manifest_path = snapshot_root / "snapshot.json"
    snapshot_raw = snapshot_manifest_path.read_bytes()
    snapshot = verify_snapshot(snapshot_root, limits=inventory_limits, materialize_inventory=False)
    online = snapshot.get("contract_version") == "LatticeBackup/5.0"
    if not isinstance(runtime, dict) or canonical_bytes(runtime) != runtime_raw or runtime.get("contract_version") != "LatticeInstalledRuntime/4.0":
        raise RestoreQualificationFailure("installed runtime manifest is not exact")
    if not isinstance(browser, dict) or canonical_bytes(browser) != browser_raw or browser.get("contract_version") != "LatticeBrowserAcceptanceReceipt/1.0":
        raise RestoreQualificationFailure("browser acceptance receipt is not exact")
    if _browser_dormant_parent(browser) != browser_parent_invocation_id:
        raise RestoreQualificationFailure("restart continuation does not descend from the browser-qualified dormant branch")
    if not online and pre_restart_boot_id == post_restart_boot_id:
        raise RestoreQualificationFailure("canonical service boot identity did not change")
    source_state_digest = snapshot.get("state_digest")
    verification = None
    if online:
        if recovery_verification is None:
            raise RestoreQualificationFailure("online restore requires retained independent pre-continuation verification")
        verification = strict_json_loads(recovery_verification.read_bytes())
        pointer = restored_root / "acceptance/historical-restore.json"
        if (verification.get("snapshot_manifest_sha256") != sha256_bytes(snapshot_raw)
                or verification.get("restored_root") != str(restored_root.resolve(strict=True))
                or verification.get("pointer_sha256") != sha256_bytes(pointer.read_bytes())
                or verification.get("restored_state_digest") != restored_pre_state_digest
                or verification.get("capture", {}).get("capture_verified") is not True
                or verification.get("restore", {}).get("restore_verified") is not True
                or not restored_boot_id):
            raise RestoreQualificationFailure("online restore independent verification binding differs")
    elif not isinstance(source_state_digest, str) or restored_pre_state_digest != source_state_digest:
        raise RestoreQualificationFailure("restored pre-continuation state does not equal the snapshot")
    restored_report = assess_data_root(restored_root, limits=inventory_limits)
    if canonical_continuation.get("state") != "succeeded" or canonical_continuation.get("parent_invocation_id") != browser_parent_invocation_id:
        raise RestoreQualificationFailure("canonical post-restart continuation is not exact")
    if restored_child.get("state") != "succeeded" or restored_child.get("parent_invocation_id") != canonical_continuation.get("invocation_id"):
        raise RestoreQualificationFailure("restored child does not descend from canonical snapshotted ancestry")
    sources = [
        {"ref": f"file:{runtime_manifest}", "revision": runtime["runtime_id"], "sha256": sha256_bytes(runtime_raw)},
        {"ref": f"file:{browser_receipt}", "revision": browser["generated_object"]["artifact_id"], "sha256": sha256_bytes(browser_raw)},
        {"ref": f"file:{snapshot_manifest_path}", "revision": snapshot["generated_object"]["artifact_id"], "sha256": sha256_bytes(snapshot_raw)},
    ]
    if online:
        sources.append({"ref": f"file:{recovery_verification}", "revision": None, "sha256": sha256_bytes(recovery_verification.read_bytes())})
    receipt = {
        "generated_object": generated_object(kind="lattice-restore-continuation-receipt", schema_name="lattice-restore-continuation-receipt", subject="lattice:installed-restore-continuation:0.3.1", role="snapshot", sources=sources, schema_version=2 if online else 1, producer_name="lattice-restore-qualification", producer_version="2.0.0" if online else "1.0.0"),
        "contract_version": "LatticeRestoreContinuationReceipt/2.0" if online else "LatticeRestoreContinuationReceipt/1.0",
        "runtime_artifact_id": runtime["generated_object"]["artifact_id"],
        "snapshot_root": str(snapshot_root.resolve(strict=True)),
        "snapshot_artifact_id": snapshot["generated_object"]["artifact_id"],
        "snapshot_manifest_sha256": sha256_bytes(snapshot_raw),
        "restored_root": str(restored_root.resolve(strict=True)),
        "source_state_digest": source_state_digest,
        "restored_pre_continuation_state_digest": restored_pre_state_digest,
        "restored_post_continuation_state_digest": restored_report["state_digest"],
        "pre_restart_boot_id": pre_restart_boot_id,
        "post_restart_boot_id": post_restart_boot_id,
        "browser_parent_invocation_id": browser_parent_invocation_id,
        "canonical_continuation_invocation_id": canonical_continuation["invocation_id"],
        "canonical_continuation_manifest_sha256": canonical_continuation["manifest_sha256"],
        "parent_invocation_id": canonical_continuation["invocation_id"],
        "child_invocation_id": restored_child["invocation_id"],
        "child_manifest_sha256": restored_child["manifest_sha256"],
    }
    if online:
        # Version 1 describes a canonical restart and byte-identical legacy restore.
        # Version 2 records detached publication and makes no restart assertion.
        receipt.pop("pre_restart_boot_id")
        receipt.pop("post_restart_boot_id")
        receipt.update(canonical_pre_boot_id=pre_restart_boot_id, canonical_post_boot_id=post_restart_boot_id,
                       canonical_service_restart_requested=False, restored_service_boot_id=restored_boot_id,
                       independent_recovery_verification=verification)
    return receipt


def _write_private(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("xb") as handle:
        os.fchmod(handle.fileno(), 0o600)
        handle.write(canonical_bytes(value))
        handle.flush()
        os.fsync(handle.fileno())


def _verify_online_recovery(snapshot_root: Path, restored_root: Path, *, inventory_limits, validation_limits, operator_config: Path, publication_database: Path | None = None) -> dict[str, Any]:
    """Verify the detached generation before service startup can append new work."""
    capture = verify_snapshot_v5(snapshot_root, limits=validation_limits)
    pointer_path = restored_root / "acceptance/historical-restore.json"
    pointer = document(pointer_path, validation_limits)
    with closing(sqlite3.connect((restored_root / "lattice.sqlite3").resolve().as_uri() + "?mode=ro", uri=True)) as connection:
        connection.execute("BEGIN")
        restored = verify_historical_restore(connection, restored_root / "blobs", pointer=pointer, limits=validation_limits)
        if publication_database is not None:
            # Preserve this exact read generation before a service can append.
            with publication_database.open("xb") as handle:
                os.fchmod(handle.fileno(), 0o600)
            with closing(sqlite3.connect(publication_database)) as retained:
                connection.backup(retained)
                retained.execute("PRAGMA journal_mode=DELETE")
            with publication_database.open("rb") as handle:
                os.fsync(handle.fileno())
    if (restored['latest_source_snapshot_artifact_id'] != capture['snapshot_artifact_id']
            or restored['latest_source_manifest_sha256'] != capture['manifest_sha256']):
        raise RestoreQualificationFailure("detached restore belongs to a different capture")
    report = assess_data_root(restored_root, limits=inventory_limits)
    manifest_path = snapshot_root / "snapshot.json"
    sources = [{"ref": f"file:{path}", "revision": None, "sha256": sha256_bytes(path.read_bytes())} for path in (manifest_path, pointer_path, operator_config)]
    if publication_database is not None:
        sources.append({"ref": f"file:{publication_database}", "revision": None, "sha256": _sha256_file(publication_database)[0]})
    return {"publication_database": {"path": str(publication_database.resolve(strict=True)), "sha256": _sha256_file(publication_database)[0]} if publication_database is not None else None,
            "generated_object": generated_object(kind="lattice-restore-preflight", schema_name="lattice-restore-preflight", subject=f"file:{restored_root}", role="snapshot", sources=sources),
            "snapshot_manifest_sha256": sha256_bytes(manifest_path.read_bytes()), "restored_root": str(restored_root.resolve(strict=True)),
            "pointer_sha256": sha256_bytes(pointer), "restored_state_digest": report["state_digest"],
            "capture": capture, "restore": restored, "inventory_limits": asdict(inventory_limits), "validation_limits": asdict(validation_limits)}


def _require_ready(health: dict[str, Any], *, data_root: Path, runtime_id: str) -> None:
    if (health.get("conversation_ready") is not True or health.get("data_root") != str(data_root.resolve(strict=True))
            or health.get("runtime_id") != runtime_id or not health.get("boot_id")):
        raise RestoreQualificationFailure("service is recovering, held, or has a different data/runtime identity")


def _require_idle(restored_root: Path) -> None:
    """Only the private restored service is eligible for lifecycle control."""
    with closing(sqlite3.connect((restored_root / "lattice.sqlite3").resolve().as_uri() + "?mode=ro", uri=True)) as connection:
        connection.execute("BEGIN")
        for table, predicate in (("attempts", "state IN ('leased','running')"), ("runs", "state IN ('running','waiting','stopping')"), ("workflow_commands", "state='running'"), ("conversation_imports", "state='running'"), ("leases", "state='active'")):
            if connection.execute(f"SELECT 1 FROM {table} WHERE {predicate} LIMIT 1").fetchone():
                raise RestoreQualificationFailure(f"isolated restored service still has active {table}")


def run(*, installed_lattice: Path, runtime_manifest: Path, browser_receipt: Path, axisvi_root: Path, base_url: str, data_root: Path, restored_root: Path, output: Path, timeout: float) -> dict[str, Any]:
    _validate_recovery_paths(data_root, None, restored_root)
    runtime = strict_json_loads(runtime_manifest.read_bytes())
    browser = strict_json_loads(browser_receipt.read_bytes())
    if not isinstance(runtime, dict) or not isinstance(browser, dict):
        raise RestoreQualificationFailure("runtime or browser evidence is malformed")
    runtime_lattice = _runtime_lattice(runtime_manifest)
    project_id = browser.get("project_id")
    if not isinstance(project_id, str):
        raise RestoreQualificationFailure("browser evidence has no project identity")
    parent_id = _browser_dormant_parent(browser)
    canonical_token = (data_root / "operator-token").read_text(encoding="utf-8").strip()
    host = base_url.removeprefix("http://").removeprefix("https://").rstrip("/")
    before_health = _wait_health(base_url, timeout=timeout)
    _require_ready(before_health, data_root=data_root, runtime_id=runtime["runtime_id"])
    from lattice.scheduled_settings import resolve
    selected = resolve(runtime_manifest.parent, data_root=data_root)
    inventory_limits, validation_limits = recovery_limits(selected.operator)
    canonical_client = LatticeClient(base_url.rstrip("/"), canonical_token, host)
    canonical_marker = f"RESTORE-CANONICAL-{uuid.uuid4().hex}"
    canonical_key = f"canonical:{uuid.uuid4().hex}"
    canonical_result = _project_continuation(canonical_client, project_id=project_id, operation_key=canonical_key, marker=canonical_marker, parent_id=parent_id, timeout=timeout)
    environment = {**os.environ, "AXISVI_ROOT": str(axisvi_root.resolve(strict=True)), "LATTICE_RUNTIME_ID": runtime["runtime_id"], "LATTICE_DATA_DIR": str(data_root)}
    backup = _run_json([str(installed_lattice), "backup", "--runtime", str(runtime_manifest.parent), "--reason", "execution-closure-restore", "--json"], environment=environment)
    snapshot_root = Path(str(backup["snapshot"])).resolve(strict=True)
    restored = _run_json([str(installed_lattice), "restore", str(snapshot_root), "--to", str(restored_root), "--runtime", str(runtime_manifest.parent), "--json"], environment=environment)
    if (restored.get("destination") != str(restored_root.resolve(strict=True))
            or restored.get("source_snapshot") != str(snapshot_root)
            or restored.get("validation", {}).get("restore_verified") is not True):
        raise RestoreQualificationFailure("native CLI did not verify the requested detached restore")
    logs = output.parent / f"restore-service-{uuid.uuid4().hex}"
    logs.mkdir(parents=True, mode=0o700)
    verification = _verify_online_recovery(snapshot_root, restored_root, inventory_limits=inventory_limits,
                                            validation_limits=validation_limits, operator_config=selected.configuration,
                                            publication_database=logs / "detached-publication.sqlite3")
    restored_pre = verification["restored_state_digest"]
    port = _free_port()
    restored_base = f"http://127.0.0.1:{port}"
    verification_path = logs / "recovery-verification.json"
    _write_private(verification_path, verification)
    restored_environment = _standalone_environment(environment)
    restored_environment.update({"LATTICE_DATA_DIR": str(restored_root), "LATTICE_PORT": str(port)})
    process = _server(runtime_lattice, restored_environment, port, logs)
    _write_private(logs / "service.json", {"pid": process.pid, "base_url": restored_base, "data_root": str(restored_root), "runtime": str(runtime_lattice)})
    try:
        restored_health = _wait_health(restored_base, timeout=timeout)
        _require_ready(restored_health, data_root=restored_root, runtime_id=runtime["runtime_id"])
        restored_client = LatticeClient(restored_base, (restored_root / "operator-token").read_text(encoding="utf-8").strip(), f"127.0.0.1:{port}")
        child_marker = f"RESTORE-CHILD-{uuid.uuid4().hex}"
        child_key = f"restored:{uuid.uuid4().hex}"
        child_result = _project_continuation(restored_client, project_id=project_id, operation_key=child_key, marker=child_marker, parent_id=canonical_result["invocation_id"], timeout=timeout)
        final_restored_health = _wait_health(restored_base, timeout=timeout)
        _require_ready(final_restored_health, data_root=restored_root, runtime_id=runtime["runtime_id"])
        _require_idle(restored_root)
        _stop(process)
    except BaseException as error:
        raise RestoreQualificationFailure(f"isolated restored service requires inspection; identity and logs: {logs}") from error
    after_health = _wait_health(base_url, timeout=timeout)
    _require_ready(after_health, data_root=data_root, runtime_id=runtime["runtime_id"])
    value = build_receipt(
        runtime_manifest=runtime_manifest,
        browser_receipt=browser_receipt,
        snapshot_root=snapshot_root,
        restored_root=restored_root,
        pre_restart_boot_id=before_health["boot_id"],
        post_restart_boot_id=after_health["boot_id"],
        browser_parent_invocation_id=parent_id,
        canonical_continuation=canonical_result,
        restored_child=child_result,
        restored_pre_state_digest=restored_pre,
        recovery_verification=verification_path,
        inventory_limits=inventory_limits,
        restored_boot_id=restored_health["boot_id"],
    )
    _write_private(output, value)
    return value


def arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--installed-lattice", type=Path, required=True)
    parser.add_argument("--runtime-manifest", type=Path, required=True)
    parser.add_argument("--browser-receipt", type=Path, required=True)
    parser.add_argument("--axisvi-root", type=Path, required=True)
    parser.add_argument("--base-url", default="http://127.0.0.1:9010")
    parser.add_argument("--data-root", type=Path, required=True)
    parser.add_argument("--restored-root", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--timeout", type=float, default=1800.0)
    return parser.parse_args()


def main() -> int:
    args = arguments()
    value = run(installed_lattice=args.installed_lattice.resolve(strict=True), runtime_manifest=args.runtime_manifest.resolve(strict=True), browser_receipt=args.browser_receipt.resolve(strict=True), axisvi_root=args.axisvi_root.resolve(strict=True), base_url=args.base_url, data_root=args.data_root.expanduser().resolve(strict=True), restored_root=args.restored_root.expanduser().resolve(), output=args.output.expanduser().resolve(), timeout=args.timeout)
    print(json.dumps({"output": str(args.output.resolve()), "artifact_id": value["generated_object"]["artifact_id"], "restored_root": value["restored_root"], "child_invocation_id": value["child_invocation_id"]}, sort_keys=True))
    return 0


if __name__ == "__main__":
    import sys
    if len(sys.argv) > 1 and sys.argv[1] in {"native-restore", "native-verify", "native-continue"}:
        from qualify_restore_native import main as native_main
        raise SystemExit(native_main(sys.argv[1:]))
    raise SystemExit(main())
