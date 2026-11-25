"""Codex provider-specific execution boundary."""

from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
from pathlib import Path
import platform
from queue import Queue
import shutil
import subprocess
import sys
from typing import Any

CODEX_DISABLED_FEATURES = ("hooks", "apps", "plugins", "memories", "multi_agent", "multi_agent_v2")
CODEX_REQUIRED_EXEC_OPTIONS = (
    "--strict-config", "--ignore-user-config", "--ignore-rules", "--output-schema",
    "--output-last-message", "--ephemeral", "--json",
)

INQUIRY_CAPABILITY_ENV = 'LATTICE_INQUIRY_CAPABILITY'
INQUIRY_TOOLS = ('assignment', 'conversation_read', 'observations_read', 'diagnostics', 'act')
INQUIRY_DISABLED_FEATURES = ('view_image', 'image_generation', 'computer_use', 'browser_use',
    'in_app_browser', 'skill_search', 'skill_mcp_dependency_install', 'workspace_dependencies',
    'code_mode')


def _allowance_window(value: Any) -> dict[str, int | None] | None:
    if value is None:
        return None
    if not isinstance(value, dict) or type(value.get("usedPercent")) is not int:
        raise RuntimeError("Codex returned a malformed subscription window")
    duration, reset = value.get("windowDurationMins"), value.get("resetsAt")
    if any(item is not None and type(item) is not int for item in (duration, reset)):
        raise RuntimeError("Codex returned a malformed subscription window")
    return {"used_percent": value["usedPercent"], "duration_minutes": duration, "resets_at_epoch": reset}


def _allowance_summary(result: dict[str, Any]) -> dict[str, Any]:
    allowed = result.get("ordinaryUsageAllowed")
    if allowed is not None and type(allowed) is not bool:
        raise RuntimeError("Codex returned a malformed ordinary usage flag")
    legacy = result.get("rateLimits")
    meters = result.get("rateLimitsByLimitId")
    if not isinstance(legacy, dict) or (meters is not None and not isinstance(meters, dict)):
        raise RuntimeError("Codex returned malformed subscription meters")
    bucket = (meters or {}).get("codex")
    if bucket is None:
        bucket = legacy if legacy.get("limitId") == "codex" else {}
    if not isinstance(bucket, dict) or bucket.get("limitId") not in (None, "codex"):
        raise RuntimeError("Codex returned a mismatched subscription meter")
    credits = bucket.get("credits")
    has_credits = credits.get("hasCredits") if isinstance(credits, dict) else None
    return {
        "source": "codex-app-server:account/rateLimits/read",
        "observed_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "ordinary_usage_allowed": allowed,
        "primary_window": _allowance_window(bucket.get("primary")),
        "secondary_window": _allowance_window(bucket.get("secondary")),
        "provider_credits_available": has_credits if type(has_credits) is bool else None,
    }


def read_subscription_allowance() -> dict[str, Any]:
    """Observe included usage on the local official ChatGPT subscription route."""
    from ...canonical import strict_json_loads
    from ..adapters import subscription_environment
    from ..process import ProcessOutputLimit, run_bounded

    environment = subscription_environment()
    environment.pop("CLAUDE_CODE_OAUTH_TOKEN", None)
    binary = shutil.which("codex", path=environment.get("PATH"))
    if not binary:
        raise RuntimeError("the local official Codex CLI is unavailable")
    inputs: Queue[bytes | None] = Queue()
    pending = bytearray()
    expected_id = 1
    summary = None

    def send(message: dict[str, Any]) -> None:
        inputs.put((json.dumps(message, separators=(",", ":")) + "\n").encode("utf-8"))

    def receive(channel: str, raw: bytes) -> None:
        nonlocal expected_id, summary
        if channel != "stdout":
            return
        pending.extend(raw)
        while (end := pending.find(b"\n")) >= 0:
            line = bytes(pending[:end])
            del pending[:end + 1]
            try:
                message = strict_json_loads(line)
            except ValueError:
                raise RuntimeError("Codex sent a malformed app-server message") from None
            if not isinstance(message, dict):
                raise RuntimeError("Codex sent a malformed app-server message")
            if "id" not in message and isinstance(message.get("method"), str):
                if expected_id >= 3 and message["method"] == "account/updated":
                    raise RuntimeError("the Codex account changed during the allowance check")
                continue
            if type(message.get("id")) is not int or message["id"] != expected_id or expected_id > 3:
                raise RuntimeError("Codex sent an unexpected app-server response")
            result = message.get("result")
            if "error" in message or not isinstance(result, dict):
                raise RuntimeError("Codex refused the read-only account check")
            if expected_id == 1:
                send({"method": "initialized"})
                send({"id": 2, "method": "account/read", "params": {"refreshToken": False}})
            elif expected_id == 2:
                account = result.get("account")
                if not isinstance(account, dict) or account.get("type") != "chatgpt":
                    raise RuntimeError("the local Codex CLI is not signed in to ChatGPT")
                send({"id": 3, "method": "account/rateLimits/read"})
            else:
                summary = _allowance_summary(result)
                inputs.put(None)
            expected_id += 1

    send({"id": 1, "method": "initialize",
          "params": {"clientInfo": {"name": "lattice", "version": "1.0"}}})
    try:
        process = run_bounded(
            [binary, "app-server", "--listen", "stdio://", "-c", "analytics.enabled=false"],
            timeout=20, input_messages=inputs, cwd=Path.home(), env=environment, on_chunk=receive,
            max_input_bytes=4096, max_output_bytes=256 * 1024,
        )
    except subprocess.TimeoutExpired:
        raise RuntimeError("the Codex allowance check timed out") from None
    except ProcessOutputLimit:
        raise RuntimeError("the Codex allowance response exceeded its byte limit") from None
    except OSError as error:
        if isinstance(error.__cause__, RuntimeError):
            raise error.__cause__ from None
        raise RuntimeError("the local Codex allowance process was unavailable") from None
    if process.returncode != 0 or summary is None or pending:
        raise RuntimeError("the Codex allowance process ended without a complete observation")
    return summary


def confined_native_executable(binary: str) -> Path:
    """Resolve the exact executable that the qualified Linux launcher re-enters."""
    if sys.platform != 'linux' or platform.machine() != 'x86_64':
        raise RuntimeError('workspace-confined requires the qualified Linux x86_64 route')
    native = Path(binary).resolve(strict=True)
    if native.suffix == '.js':
        # Match the inspected official npm launcher's createRequire/vendor rule.
        query = ('const {createRequire}=require("node:module"),p=require("node:path");'
                 'const r=createRequire(process.argv[1]);let vendor;'
                 'try{vendor=p.join(p.dirname(r.resolve("@openai/codex-linux-x64/package.json")),"vendor");}'
                 'catch(e){if(e.code!=="MODULE_NOT_FOUND")throw e;vendor=p.join(p.dirname(process.argv[1]),"..","vendor");}'
                 'console.log(p.join(vendor,"x86_64-unknown-linux-musl","bin","codex"));')
        resolved = subprocess.run(['node', '-e', query, str(native)], capture_output=True,
                                  text=True, timeout=20, check=True)
        native = Path(resolved.stdout.strip()).resolve(strict=True)
    if not native.is_file():
        raise RuntimeError('workspace-confined requires a concrete native Codex executable')
    return native


def confined_workspace_configuration(binary: str, isolated: Path) -> list[str]:
    """Compile the exercised Linux profile, without editing user configuration.

    The sandbox grants the exact native program file and attempt scratch. The
    provider home, credentials and shared temporary directories stay outside it.
    """
    native = confined_native_executable(binary)
    # TMPDIR is rebound by the executor to isolated/tmp before CLI startup.
    # Denying :tmpdir here would deny that very private scratch directory too.
    filesystem = {':root': 'deny', ':minimal': 'read', ':tmpdir': 'write', ':slash_tmp': 'deny',
                  str(native): 'read', str(isolated.resolve()): 'write'}
    # A single TOML value avoids treating quoted dotted-path segments literally.
    grants = ','.join(json.dumps(key) + '=' + json.dumps(value) for key, value in filesystem.items())
    profile = '{extends=":workspace",filesystem={' + grants + '},network={enabled=false}}'
    return ['--config', 'default_permissions="lattice-workspace-confined"', '--config',
            'permissions.lattice-workspace-confined=' + profile]


@dataclass(frozen=True)
class InquiryTools:
    endpoint: str
    capability: str = field(repr=False)
    inquiry_id: str
    round_id: str
    attempt_id: str

    def __post_init__(self):
        from ...http_boundary import canonical_origin
        from urllib.parse import urlsplit
        origin = canonical_origin(self.endpoint, origin_only=True)
        parsed = urlsplit(origin)
        if parsed.scheme != 'http' or parsed.hostname not in {'127.0.0.1', 'localhost'} or not self.capability:
            raise ValueError('inquiry tools require a scoped capability and loopback HTTP endpoint')

    def configuration(self):
        # Launch the exact executor package, independent of cwd, user site and
        # PYTHONPATH. Only the scoped capability is forwarded by the MCP client.
        package_root = str(Path(__file__).resolve().parents[3])
        launcher = f'import runpy,sys;sys.path.insert(0,{package_root!r});runpy.run_module("lattice.inquiry_mcp",run_name="__main__")'
        fields = [f'command={json.dumps(sys.executable)}',
            f'args={json.dumps(["-I", "-c", launcher, "--endpoint", self.endpoint])}',
            f'env_vars={json.dumps([INQUIRY_CAPABILITY_ENV])}',
            f'enabled_tools={json.dumps(INQUIRY_TOOLS)}',
            'required=true', 'startup_readiness="connection"',
            # These exact gateway tools already carry the owner's scoped grant.
            # Native "auto" can require a prompt, which approval_policy=never
            # correctly refuses. This server-only grant exposes no extra tools.
            'startup_timeout_sec=20', 'tool_timeout_sec=100', 'default_tools_approval_mode="approve"']
        return 'mcp_servers={lattice_inquiry={' + ','.join(fields) + '}}'

    def public_scope(self):
        return dict(inquiry_id=self.inquiry_id, round_id=self.round_id, attempt_id=self.attempt_id)


def parse_native_text(stdout: str, output_path: Path) -> str:
    """Bind native prose to the single successful CLI turn, never a tool result.

    The official exec JSONL protocol reports completed agent messages followed
    by turn.completed. The output-last-message sidecar is the response source;
    the stream independently binds it to the last completed agent message.
    """
    terminal = None
    answer = None
    for line in stdout.split('\n'):
        if not line.strip():
            continue
        try:
            event = json.loads(line)
        except ValueError as error:
            raise ValueError('Codex native output contains invalid JSONL') from error
        if not isinstance(event, dict) or not isinstance(event.get('type'), str):
            raise ValueError('Codex native output contains an invalid event')
        if terminal is not None:
            raise ValueError('Codex native output continued after its terminal event')
        if event['type'] in {'error', 'turn.failed'}:
            raise ValueError('Codex native turn reported failure')
        if event['type'] == 'item.completed':
            item = event.get('item')
            if isinstance(item, dict) and item.get('type') == 'agent_message':
                if not isinstance(item.get('text'), str):
                    raise ValueError('Codex native agent message has no text')
                answer = item['text']
        elif event['type'] == 'turn.completed':
            terminal = event
    if terminal is None or answer is None:
        raise ValueError('Codex native output lacks a completed turn and agent message')
    try:
        text = output_path.read_bytes().decode('utf-8', errors='strict')
    except (OSError, UnicodeDecodeError) as error:
        raise ValueError('Codex native final-message file is unavailable or invalid UTF-8') from error
    if not text.strip() or text not in (answer, answer + '\n'):
        raise ValueError('Codex native final-message file disagrees with the terminal agent message')
    return text


def _json_type(value: Any) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, float):
        return "number"
    if isinstance(value, str):
        return "string"
    if isinstance(value, list):
        return "array"
    if isinstance(value, dict):
        return "object"
    raise TypeError(f"unsupported JSON value type: {type(value).__name__}")


def provider_schema(schema: dict[str, Any]) -> dict[str, Any]:
    """Compile valid Draft 2020-12 constants for Codex's stricter schema subset.

    Codex requires every property schema to declare ``type`` even when a
    ``const`` or homogeneous ``enum`` already determines it. The added type is
    semantically redundant, so Lattice can preserve the caller's canonical
    contract while sending provider-compatible transport bytes.
    """

    compiled = deepcopy(schema)
    stack: list[Any] = [compiled]
    while stack:
        node = stack.pop()
        if isinstance(node, list):
            stack.extend(node)
            continue
        if not isinstance(node, dict):
            continue
        constant = node.get("const")
        if isinstance(constant, list):
            node.pop("const")
            node["type"] = "array"
            node["minItems"] = len(constant)
            node["maxItems"] = len(constant)
            if not constant:
                node["items"] = {"type": "string"}
            else:
                item_types = {_json_type(value) for value in constant}
                if len(item_types) == 1:
                    item_type = item_types.pop()
                    item_schema: dict[str, Any] = {"type": item_type}
                    if item_type in {"null", "boolean", "integer", "number", "string"}:
                        item_schema["enum"] = list(dict.fromkeys(constant))
                    node["items"] = item_schema
        if "type" not in node:
            if "const" in node:
                node["type"] = _json_type(node["const"])
            elif isinstance(node.get("enum"), list) and node["enum"]:
                inferred = {_json_type(value) for value in node["enum"]}
                if len(inferred) == 1:
                    node["type"] = inferred.pop()
        stack.extend(node.values())
    return compiled
