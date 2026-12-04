"""Run one synthetic subscription handoff and retain its request evidence."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import subprocess
import threading
import time
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from lattice import Lattice, LatticeConfig, LatticeStore
from lattice.canonical import sha256_bytes
from lattice.contracts import ContextBlockCreate, ContextSelection, DirectActorBinding, DraftCreate, ExecuteRequest, ProjectCreate, ProviderRoute
from lattice.execution import adapters
from lattice.supervisor import ExecutionSupervisor


FIRST = "Give the fictional beacon a one-word name."
REPLY = "The beacon is called Juniper-581."
FOLLOWUP = "What was the beacon named? Give the name in the answer."
SOURCE_MODEL = "gpt-6.2-sol"
HARNESSES = {item.provider_code: item.harness for item in adapters.DEFAULT_ADAPTERS}


@contextmanager
def observe_claude(folder):
    class LocalLogs(BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers.get("Content-Length", 0)))
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b"{}")

        def log_message(self, *_args):
            pass

    original = adapters.subscription_environment
    with ThreadingHTTPServer(("127.0.0.1", 0), LocalLogs) as server:
        address = f"http://127.0.0.1:{server.server_port}/v1/logs"
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        folder.mkdir(mode=0o700)
        def environment(source=None):
            return {**original(source), "CLAUDE_CODE_ENABLE_TELEMETRY": "1", "OTEL_LOGS_EXPORTER": "otlp",
                    "OTEL_EXPORTER_OTLP_LOGS_PROTOCOL": "http/json", "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT": address,
                    "OTEL_METRICS_EXPORTER": "none", "OTEL_TRACES_EXPORTER": "none",
                    "OTEL_LOG_RAW_API_BODIES": f"file:{folder}"}
        adapters.subscription_environment = environment
        try:
            yield
        finally:
            adapters.subscription_environment = original
            server.shutdown()
            thread.join()


def evidence(folder, mode):
    matches = []
    for line in (folder / "index.jsonl").read_text().splitlines():
        event = json.loads(line)
        request_bytes = (folder / Path(event["request_file"]).name).read_bytes()
        payload = json.loads(request_bytes)
        hits = []
        for index, message in enumerate(payload["messages"]):
            source = message["content"]
            texts = [source] if isinstance(source, str) else [b.get("text", "") for b in source]
            hits.extend((index, message["role"]) for text in texts if REPLY in text)
        if hits:
            roles = [m["role"] for m in payload["messages"]]
            matches.append({"model": payload["model"], "matches": hits, "roles": roles, "request_id": event["request_id"],
                            "request_sha256": sha256_bytes(request_bytes)})
    expected = "assistant" if mode == "native" else "user"
    if not matches or any(len(item["matches"]) != 1 or item["matches"][0][1] != expected for item in matches):
        raise RuntimeError("Provider request failed the expected role check")
    return matches


async def run(root, provider, model, mode, effort):
    store = LatticeStore(LatticeConfig(data_root=root / "ledger", axisvi_root=None, provider_execution_seconds=85))
    service = Lattice(store)
    project = store.create_project(ProjectCreate(title="Synthetic handoff qualification", purpose="Verify native assistant presentation"))
    common = {"project_id": project["project_id"], "actor_binding": DirectActorBinding()}
    source = ProviderRoute(provider="openai", harness="codex", model=SOURCE_MODEL)
    draft = store.create_draft(DraftCreate(**common, prompt=FIRST, route=source))
    parent = service.seal(draft["draft_id"])
    reply = store.create_context_block(ContextBlockCreate(project_id=project["project_id"], semantic_type="model-response",
        content=REPLY, producing_invocation_id=parent["invocation_id"]))
    store.attach_imported_output(parent["invocation_id"], reply["block_id"])
    choice = [ContextSelection(block_id=reply["block_id"], plane="ancestry", label="Foreign reply", presentation="assistant")] if mode == "native" else []
    route = ProviderRoute(provider=provider, harness=HARNESSES[provider], model=model, effort=effort)
    child = store.create_draft(DraftCreate(**common, prompt=FOLLOWUP, route=route, selections=choice, parent_invocation_ids=[parent["invocation_id"]]))
    invocation = service.seal(child["draft_id"])
    write_json(root / "sealed.json", {"invocation": invocation["invocation_id"],
                                      "manifest_sha256": invocation["manifest_sha256"]})
    supervisor = ExecutionSupervisor(store)
    try:
        admitted = await supervisor.execute(invocation["invocation_id"], ExecuteRequest(idempotency_key="qualify-handoff-source"))
        write_json(root / "attempt.json", {"attempt": admitted["attempt_id"]})
        deadline = time.monotonic() + 125
        while time.monotonic() < deadline:
            current = store.get_attempt(admitted["attempt_id"])
            if current["state"] not in ("leased", "running"):
                break
            await asyncio.sleep(0.10)
        else:
            raise TimeoutError("No settlement on the retained attempt")
    finally:
        await supervisor.stop()
    return inspect(root)


def inspect(root):
    parameters = json.loads((root / "input.json").read_text())
    invocation = json.loads((root / "sealed.json").read_text())["invocation"]
    attempt = json.loads((root / "attempt.json").read_text())["attempt"]
    service = Lattice(LatticeStore(LatticeConfig(data_root=root / "ledger", axisvi_root=None)))
    current = service.store.get_attempt(attempt)
    provider, model, mode = (parameters[key] for key in ("provider", "model", "mode"))
    report = {**parameters, "invocation": invocation, "attempt": attempt, "state": current["state"],
              "failure_kind": current.get("failure_kind")}
    if current["state"] == "succeeded":
        inspected = service.inspect(invocation)
        report["canary"] = "Juniper-581" in inspected["output_block"]["content"]
        report["exact_compiled_contains_reply"] = REPLY in inspected["compiled_prompt"]
        if mode == "native":
            turns = inspected["manifest"]["provider_boundary"]["assistant_history"]["turns"]
            report["original_author_verified"] = len(turns) == 1 and (turns[0]["author_provider"], turns[0]["author_model"]) == ("openai", SOURCE_MODEL)
        else:
            report["original_author_verified"] = f"model: {SOURCE_MODEL}" in inspected["compiled_prompt"]
        journal_request = json.loads((Path(current["journal_path"]) / "request.json").read_text())
        metadata = journal_request["metadata"]
        report["harness"] = {key: metadata[key] for key in ("cli_version", "binary_sha256")}
        if provider == "anthropic":
            report["captured_requests"] = evidence(root / "requests", mode)
            report["wire_model_matches"] = all(item["model"] == model for item in report["captured_requests"])
        report["presentation_passed"] = (report["canary"] and report["original_author_verified"]
            and report["exact_compiled_contains_reply"] == (mode == "attributed")
            and (provider != "anthropic" or report["wire_model_matches"]))
    return report


def write_json(path, value):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, indent=2)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("root", type=Path)
    parser.add_argument("provider", nargs="?", choices=HARNESSES)
    parser.add_argument("model", nargs="?")
    parser.add_argument("mode", nargs="?", choices=("native", "attributed"))
    parser.add_argument("--effort", default="low")
    parser.add_argument("--inspect", action="store_true", help="Read a retained case without sending a provider request")
    args = parser.parse_args()
    os.umask(0o077)
    args.root = args.root.resolve()
    if args.inspect:
        result = inspect(args.root)
    else:
        if not (args.provider and args.model and args.mode):
            parser.error("provider, exact model ID and mode are required to execute")
        if args.mode == "native" and args.provider != "anthropic":
            parser.error("this route has no native assistant presentation")
        revision = subprocess.check_output(["git", "rev-parse", "HEAD"],
            cwd=Path(__file__).resolve().parents[1], text=True).strip()
        args.root.mkdir(mode=0o700)
        write_json(args.root / "input.json", {"provider": args.provider, "model": args.model, "mode": args.mode,
            "effort": args.effort, "source_base_revision": revision, "runner_sha256": sha256_bytes(Path(__file__).read_bytes()),
            "fixture": {"question": FIRST, "reply": REPLY, "follow_up": FOLLOWUP}})
        if args.provider == "anthropic":
            with observe_claude(args.root / "requests"):
                result = asyncio.run(run(args.root, args.provider, args.model, args.mode, args.effort))
        else:
            result = asyncio.run(run(args.root, args.provider, args.model, args.mode, args.effort))
        write_json(args.root / "report.json", result)
    print(json.dumps(result), flush=True)
    return 0 if result.get("presentation_passed") else 1


if __name__ == "__main__":
    raise SystemExit(main())
