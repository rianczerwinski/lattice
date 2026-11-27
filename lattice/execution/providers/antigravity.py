"""Qualified Google subscription execution through the Antigravity CLI."""

from __future__ import annotations

import json
import base64
import hashlib
import os
import re
import shutil
import stat
import subprocess
import tempfile
import uuid
from pathlib import Path
from typing import Any

from ...canonical import strict_json_loads
from ..process import run_bounded, SidecarOutputLimit
from ..journal import write_all


MINIMUM_VERSION = (1, 1, 10)
SUBSCRIPTION_STATE_FILES = (
    "google_accounts.json",
    "state.json",
    "oauth_creds.json",
    "antigravity/antigravity_state.pbtxt",
    "antigravity-cli/installation_id",
    "antigravity-cli/jetski_state.pbtxt",
)
ANSI = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")


class AntigravityBoundaryError(RuntimeError):
    pass


class TranscriptCapture:
    """Observe two rendered logs, never discover or archive a provider home.

    The app-data root is corroborated by native2's server.go:313 driver record.
    The binary documents both transcript paths. Only the first complete init
    frame in this invocation's already-synced stdout supplies the UUID. No
    fallback search or global conversation lookup is permitted.
    """

    names = ("transcript.jsonl", "transcript_full.jsonl")

    def __init__(self, isolated: Path, journal: Path):
        self.isolated = isolated
        self.journal = journal
        self.conversation_id = None
        self.states = {}
        self.status_path = journal / "native-transcript-capture.jsonl"
        self.status_path.touch(mode=0o600, exist_ok=False)
        self.record("binding", "awaiting-init", snapshot_contract="AntigravityTranscriptSnapshot/1.0")

    def record(self, name, state, **facts):
        value = {"file": name, "state": state, "conversation_id": self.conversation_id,
                 "consumed_bytes": 0, "produced_bytes": 0, "dropped_bytes": 0,
                 "dropped_reason": None, **facts}
        if self.states.get(name) == value:
            return
        raw = (json.dumps(value, sort_keys=True) + "\n").encode()
        descriptor = os.open(self.status_path, os.O_WRONLY | os.O_APPEND | os.O_NOFOLLOW)
        try:
            write_all(descriptor, raw)
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
        self.states[name] = value

    def bind(self):
        if self.conversation_id is not None:
            return
        # The runner syncs stdout before any observer. Bound this read by its
        # existing transport ceiling; a partial init never supplies identity.
        from ..process import MAX_MODEL_OUTPUT_BYTES
        with (self.journal / "stdout.log").open("rb") as source:
            line = source.readline(MAX_MODEL_OUTPUT_BYTES + 1)
        if not line.endswith(b"\n"):
            raise FileNotFoundError("native init not yet complete")
        try:
            frame = strict_json_loads(line.decode("utf-8", errors="strict"))
            identity = frame.get("conversation_id") if isinstance(frame, dict) else None
            if frame.get("event") != "init" or not isinstance(identity, str) or str(uuid.UUID(identity)) != identity:
                raise ValueError("first native frame must be init with a canonical UUID")
        except (ValueError, AttributeError) as error:
            self.record("binding", "invalid-init")
            # Lack of a safe transcript identity cannot change the terminal
            # parser's accepted stream contract. Preserve the stream and report
            # unavailable capture; never salvage a UUID from another event.
            raise FileNotFoundError("cannot scope native transcripts to this invocation") from error
        self.conversation_id = identity
        self.record("binding", "bound", app_data_relative="home/.gemini/antigravity-cli")

    def sidecars(self):
        # Keep status last so each scan admits the outcomes of both openers.
        return {**{f"native-{name}": _TranscriptFile(self, name) for name in self.names},
                "native-transcript-capture.jsonl": self.status_path}


class _TranscriptFile:
    """Read-only sidecar opener using descriptor-relative no-follow traversal."""

    def __init__(self, capture: TranscriptCapture, name: str):
        if name not in capture.names:
            raise ValueError("unapproved transcript filename")
        self.capture = capture
        self.name = name
        self.digest = None
        self.source_identity = None
        self.spool = capture.isolated / (name + ".snapshots.jsonl")
        self.spool.touch(mode=0o600, exist_ok=False)

    def __str__(self):
        return str(self.spool)

    @property
    def evidence_metadata(self):
        return {"encoding": "AntigravityTranscriptSnapshot/1.0",
                "native_source_template": str(self.capture.isolated / "home/.gemini/antigravity-cli/brain/<native-init-uuid>/.system_generated/logs" / self.name),
                "native_source_continuity": "observed-versions"}

    def open_spool(self, *, append=False):
        descriptor = os.open(self.spool, (os.O_WRONLY | os.O_APPEND if append else os.O_RDONLY) | os.O_NOFOLLOW | os.O_NONBLOCK)
        metadata = os.fstat(descriptor)
        if not stat.S_ISREG(metadata.st_mode) or metadata.st_nlink != 1:
            os.close(descriptor)
            raise OSError("native transcript spool changed")
        return os.fdopen(descriptor, "ab" if append else "rb")

    def open(self, mode="rb"):
        raise ValueError("native transcript staging requires shared runner credit; use open_budgeted")

    def open_budgeted(self, reserve):
        """Stage one exact snapshot after reservation; never buffer a full file.

        The provider can rewrite steps. Hash a finite observed extent first,
        then stream base64 in 48 KiB (three-byte-aligned) chunks. The second
        digest and descriptor stat detect a changing source before exposure.
        The existing append-only snapshot schema needs no new storage engine.
        """
        capture = self.capture
        capture.bind()
        descriptor = None
        try:
            descriptor = os.open(capture.isolated, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            for component in ("home", ".gemini", "antigravity-cli", "brain", capture.conversation_id, ".system_generated", "logs"):
                child = os.open(component, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=descriptor)
                os.close(descriptor)
                descriptor = child
            child = os.open(self.name, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=descriptor)
            os.close(descriptor)
            descriptor = child
            metadata = os.fstat(descriptor)
            if not stat.S_ISREG(metadata.st_mode) or metadata.st_nlink != 1 or metadata.st_uid != os.getuid():
                raise OSError("native transcript is not an owned, unlinked regular file")
            identity = {"device": metadata.st_dev, "inode": metadata.st_ino}
            def stamp(value):
                return (value.st_size, value.st_mtime_ns, value.st_ctime_ns)

            def changed(consumed, produced=0):
                capture.record(self.name, "changed-during-read", consumed_bytes=consumed,
                               produced_bytes=produced, dropped_bytes=metadata.st_size,
                               dropped_reason="unstable-source", source_identity=identity)

            with os.fdopen(descriptor, "rb") as source:
                descriptor = None
                digest = hashlib.sha256()
                remaining = metadata.st_size
                consumed = 0
                while remaining:
                    part = source.read(min(49152, remaining))
                    if not part:
                        changed(consumed)
                        return self.open_spool()
                    digest.update(part)
                    consumed += len(part)
                    remaining -= len(part)
                if stamp(metadata) != stamp(os.fstat(source.fileno())):
                    changed(consumed)
                    return self.open_spool()
                digest = digest.hexdigest()
                if self.digest == digest and self.source_identity == identity:
                    capture.record(self.name, "available", byte_count=metadata.st_size, sha256=digest,
                                   source_identity=identity, consumed_bytes=consumed, produced_bytes=0,
                                   dropped_bytes=metadata.st_size, dropped_reason="unchanged-version")
                    return self.open_spool()
                snapshot = {"contract_version": "AntigravityTranscriptSnapshot/1.0",
                            "conversation_id": capture.conversation_id, "file": self.name,
                            "sha256": digest, "byte_count": metadata.st_size,
                            "source_identity": identity}
                prefix = json.dumps(snapshot, sort_keys=True).encode()[:-1] + b', "content_base64": "'
                suffix = b'"}\n'
                transport_bytes = len(prefix) + 4 * ((metadata.st_size + 2) // 3) + len(suffix)
                try:
                    reserve(transport_bytes)
                except SidecarOutputLimit as refusal:
                    capture.record(self.name, "budget-exhausted", sha256=digest, byte_count=metadata.st_size,
                                   source_identity=identity, consumed_bytes=consumed, produced_bytes=0,
                                   dropped_bytes=metadata.st_size, dropped_reason="shared-output-budget",
                                   required_transport_bytes=transport_bytes, remaining_credit=refusal.available)
                    raise
                source.seek(0)
                check = hashlib.sha256()
                remaining = metadata.st_size
                produced = 0
                with self.open_spool(append=True) as saved:
                    write_all(saved.fileno(), prefix)
                    produced += len(prefix)
                    while remaining:
                        part = source.read(min(49152, remaining))
                        if not part:
                            changed(consumed, produced)
                            raise OSError("native transcript truncated while staging reserved snapshot")
                        check.update(part)
                        consumed += len(part)
                        remaining -= len(part)
                        encoded = base64.b64encode(part)
                        write_all(saved.fileno(), encoded)
                        produced += len(encoded)
                    if check.hexdigest() != digest or stamp(metadata) != stamp(os.fstat(source.fileno())):
                        changed(consumed, produced)
                        raise OSError("native transcript changed while staging reserved snapshot")
                    write_all(saved.fileno(), suffix)
                    os.fsync(saved.fileno())
                self.digest = digest
                self.source_identity = identity
            capture.record(self.name, "available", byte_count=metadata.st_size, sha256=digest,
                           source_identity=identity, consumed_bytes=consumed, produced_bytes=transport_bytes,
                           dropped_bytes=0, dropped_reason=None)
            return self.open_spool()
        except FileNotFoundError:
            capture.record(self.name, "absent")
            raise
        except OSError as error:
            capture.record(self.name, "unavailable", errno=error.errno)
            raise
        finally:
            if descriptor is not None:
                os.close(descriptor)


def _settings(*, allow_web: bool) -> dict[str, Any]:
    denied = [
        "read_file(*)",
        "write_file(*)",
        "command(*)",
        "mcp(*)",
        "execute_url(*)",
    ]
    if not allow_web:
        denied.insert(0, "read_url(*)")
    return {
        "permissions": {
            "allow": ["read_url(*)"] if allow_web else [],
            "deny": denied,
            "ask": [],
        },
        "allowNonWorkspaceAccess": False,
        "enableTerminalSandbox": True,
        "useG1Credits": False,
        "enableTelemetry": False,
        "showTips": False,
        "showFeedbackSurvey": False,
    }


def isolated_home(root: Path, *, allow_web: bool) -> tuple[Path, dict[str, str]]:
    source_root = Path.home() / ".gemini"
    home = root / "home"
    gemini_root = home / ".gemini"
    settings_root = gemini_root / "antigravity-cli"
    settings_root.mkdir(parents=True, exist_ok=True)
    system_keychain = Path.home() / "Library" / "Keychains"
    if system_keychain.is_dir():
        keychain_parent = home / "Library"
        keychain_parent.mkdir(parents=True, exist_ok=True)
        (keychain_parent / "Keychains").symlink_to(system_keychain, target_is_directory=True)
    for relative in SUBSCRIPTION_STATE_FILES:
        source = source_root / relative
        if not source.is_file():
            continue
        target = gemini_root / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, target)
        os.chmod(target, 0o600)
    settings = settings_root / "settings.json"
    settings.write_text(json.dumps(_settings(allow_web=allow_web), ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.chmod(settings, 0o600)
    environment = {
        key: value
        for key, value in os.environ.items()
        if key in {"PATH", "TMPDIR", "LANG", "LC_ALL", "USER", "LOGNAME", "SHELL", "DBUS_SESSION_BUS_ADDRESS", "XDG_RUNTIME_DIR"}
    }
    environment.update(
        HOME=str(home),
        AGY_CLI_HIDE_ACCOUNT_INFO="1",
        AGY_CLI_DISABLE_LATEX="1",
        NO_COLOR="1",
        PYTHONDONTWRITEBYTECODE="1",
    )
    return home, environment


def _version_tuple(text: str) -> tuple[int, int, int]:
    match = re.search(r"(?:^|\s)v?(\d+)\.(\d+)\.(\d+)(?:\s|$)", text.strip())
    if not match:
        raise AntigravityBoundaryError(f"cannot parse Antigravity CLI version: {text.strip()!r}")
    return tuple(int(part) for part in match.groups())


def _effective_model(stdout: str) -> str:
    for line in stdout.splitlines():
        token = line.split("\t", 1)[0].strip()
        if token and " " not in token:
            return token
    return ""


def capability_probe(binary: str, *, model: str, effort: str, allow_web: bool) -> tuple[bool, str]:
    try:
        version = run_bounded([binary, "--version"], timeout=10)
        if version.returncode != 0 or _version_tuple(version.stdout + "\n" + version.stderr) < MINIMUM_VERSION:
            return False, "Antigravity 1.1.10+ is required for effective model selection and permission isolation"
        help_result = run_bounded([binary, "--help"], timeout=10)
        required = {"--print", "--model", "--effort", "--sandbox", "--log-file", "--json-schema", "--output-format", "--disable-slash-commands"}
        if help_result.returncode != 0 or not required.issubset(set(re.findall(r"--[a-z-]+", help_result.stdout + "\n" + help_result.stderr))):
            return False, "Antigravity does not expose every qualified isolation control"
        with tempfile.TemporaryDirectory(prefix="lattice-antigravity-probe-") as temporary:
            root = Path(temporary)
            _, environment = isolated_home(root, allow_web=allow_web)
            models = run_bounded([binary, "models"], timeout=30, cwd=root, env=environment)
            if models.returncode != 0 or model not in {_effective_model(line) for line in models.stdout.splitlines()}:
                return False, f"subscription model {model!r} is unavailable"
            # Model identities can encode an effort variant. Catalogue probing
            # must not override it with the generic probe effort; generation
            # still receives the caller's exact effort in prepare().
            selected = run_bounded([binary, "--model", model, "-p", "/model"], timeout=30, cwd=root, env=environment)
            effective = _effective_model(selected.stdout)
            if selected.returncode != 0 or effective != model:
                return False, f"requested model {model!r} would execute as {effective or 'unreported'!r}"
        return True, "Antigravity subscription and exact model selection observed; isolation flags available, permissions configured; tool execution and enforcement not exercised"
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        return False, str(error)


def augmented_schema(schema: dict[str, Any]) -> str:
    """Pass the caller contract through without adding agy's private fields.

    Antigravity builds its ``finish`` tool around the supplied schema. Adding
    the CLI's own ``toolSummary`` or ``toolAction`` fields duplicates entries
    in that generated contract and prevents execution. Exact pass-through also
    prevents Lattice from deleting legitimate caller fields with those names.
    """

    return json.dumps(schema, ensure_ascii=False, separators=(",", ":"))


def parse_output(text: str) -> dict[str, Any]:
    """Read legacy final envelopes; new invocations use parse_stream_output."""
    body = ANSI.sub("", text).strip()
    fenced = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", body, flags=re.DOTALL | re.IGNORECASE)
    candidates = [fenced.group(1)] if fenced else [body]
    candidates.extend(body[index:] for index, character in enumerate(body) if character == "{")
    decoder = json.JSONDecoder()
    for candidate in candidates:
        try:
            value, _end = decoder.raw_decode(candidate.lstrip())
        except json.JSONDecodeError:
            continue
        if not isinstance(value, dict):
            continue
        is_cli_envelope = {"conversation_id", "status", "response"}.issubset(value)
        if not is_cli_envelope:
            return value
        if value.get("error"):
            raise AntigravityBoundaryError(f"Antigravity reported an error: {value['error']}")
        structured = value.get("structured_output")
        if isinstance(structured, dict):
            return structured
        response = value.get("response")
        if isinstance(response, dict):
            return response
        if isinstance(response, str):
            return parse_output(response)
    raise AntigravityBoundaryError("Antigravity response did not contain one JSON object")


def web_observations(frame: dict[str, Any]) -> list[dict[str, Any]]:
    """Expose native web progress without interpreting it as authority or delivery."""
    event = frame.get("event")
    if event == "init":
        session, details = frame.get("conversation_id"), frame.get("init")
        if isinstance(session, str) and session and isinstance(details, dict):
            model, tools = details.get("model"), details.get("tools")
            if isinstance(model, str) and model and isinstance(tools, list) and all(isinstance(tool, str) for tool in tools):
                return [{"kind": "session", "session_id": session, "model": model, "advertised_tools": tools}]
        return []
    step = frame.get("step_update")
    if event != "step_update" or not isinstance(step, dict) or step.get("step_type") != "tool":
        return []
    session, index = step.get("conversation_id"), step.get("step_index")
    name, state, info = step.get("tool_name"), step.get("state"), step.get("tool_info")
    if (not isinstance(session, str) or not session or type(index) is not int or index < 0
            or name not in ("search_web", "read_url", "read_url_content") or state not in ("ACTIVE", "DONE")
            or not isinstance(info, dict) or info.get("name") != name):
        return []
    arguments = info.get("parameters")
    target = arguments.get("query" if name == "search_web" else "url") if isinstance(arguments, dict) else None
    if not isinstance(target, str) or not target.strip():
        return []
    return [{"kind": "tool-progress", "id": f"{session}:{index}", "name": name, "native_state": state,
             "arguments": arguments, "output_exposed": "output" in info and info["output"] is not None}]


def parse_stream_output(raw: bytes) -> dict[str, Any]:
    """Accept the single successful native result, never a step's JSON content.

    The CLI emits LF-delimited StreamEvent objects: event=init/step_update/
    result, with JSONOutput nested under result. Parse the journal's exact
    bytes so replacement decoding cannot hide invalid UTF-8 in earlier steps.
    Unknown event kinds remain raw evidence; they cannot supply an answer.
    """
    terminal = None
    conversation_id = None
    try:
        text = raw.decode("utf-8", errors="strict")
        for line in text.split("\n"):
            if not line.strip():
                continue
            frame = strict_json_loads(line)
            if not isinstance(frame, dict) or not isinstance(frame.get("event"), str) or not frame["event"]:
                raise ValueError("stream frame is not a native event object")
            if terminal is not None:
                raise ValueError("stream contains data after its terminal result")
            observed_id = frame.get("conversation_id")
            if observed_id is not None:
                if not isinstance(observed_id, str) or not observed_id:
                    raise ValueError("stream conversation identity is invalid")
                if conversation_id is not None and conversation_id != observed_id:
                    raise ValueError("stream conversation identity changed")
                conversation_id = observed_id
            if frame["event"] == "result":
                terminal = frame.get("result")
                if not isinstance(terminal, dict) or not {"conversation_id", "status", "response"}.issubset(terminal):
                    raise ValueError("native result envelope is missing")
                if not isinstance(terminal["conversation_id"], str) or not terminal["conversation_id"]:
                    raise ValueError("native result conversation identity is invalid")
                if conversation_id is not None and terminal["conversation_id"] != conversation_id:
                    raise ValueError("native result conversation identity changed")
        if terminal is None:
            raise ValueError("stream contains no terminal result")
        if terminal["status"] != "SUCCESS" or terminal.get("error"):
            raise ValueError("native result did not report success")
        structured = terminal.get("structured_output")
        if structured is None:
            response = terminal["response"]
            if not isinstance(response, str):
                raise ValueError("native result response is not text")
            fenced = re.fullmatch(r"```(?:json)?\s*(\{.*\})\s*```", response.strip(), flags=re.DOTALL | re.IGNORECASE)
            structured = strict_json_loads(fenced.group(1) if fenced else response)
        if not isinstance(structured, dict):
            raise ValueError("native terminal payload is not a JSON object")
        return structured
    except (UnicodeDecodeError, ValueError, RecursionError) as error:
        raise AntigravityBoundaryError(f"Invalid Antigravity native stream: {error}") from error


def prepare(
    *,
    binary: str,
    root: Path,
    model: str,
    effort: str,
    prompt: str,
    schema: dict[str, Any],
    allow_web: bool,
    timeout: float,
    log_path: Path,
) -> tuple[list[str], str | None, Path, dict[str, str], dict[str, Path]]:
    native_root = root / "native-state"
    native_root.mkdir()
    _, environment = isolated_home(native_root, allow_web=allow_web)
    workspace = native_root / "workspace"
    workspace.mkdir()
    schema_path = native_root / "response.schema.json"
    schema_path.write_text(augmented_schema(schema), encoding="utf-8")
    os.chmod(schema_path, 0o600)
    command = [
        binary,
        "--model",
        model,
        "--effort",
        effort,
        "--sandbox",
        "--disable-slash-commands",
        "--json-schema",
        str(schema_path),
        "--output-format",
        "stream-json",
        "--print-timeout",
        f"{max(1, int(timeout))}s",
        "--log-file",
        str(log_path),
    ]
    return command, prompt, workspace, environment, {"driver.log": log_path}
