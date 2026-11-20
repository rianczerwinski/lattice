"""Provider journal membership and local input admission, before dependent work.

Committed input records prove local acceptance for attempted delivery only. They
do not prove enqueue, pipe delivery, provider consumption or applied effects and
must never drive automatic replay.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path

from .journal import write_all


CONTRACT = "lattice-provider-evidence/1"


def channel_declarations(root: Path, provider: str, sidecars: dict, *, has_input: bool) -> dict:
    def declare(channel, role, parser, **extra):
        return {"stream_id": f"{root.name}:{channel}", "role": role, "parser": parser, **extra}

    channels = {
        "stdout": declare("stdout", "provider-output", "provider-jsonl" if provider in {"anthropic", "openai", "google", "meta"} else "opaque"),
        "stderr": declare("stderr", "diagnostic", "opaque"),
    }
    if has_input:
        channels["stdin"] = declare("stdin", "transport-input", "opaque", delivery="unresolved", replay="never")
    for name, path in sidecars.items():
        channel = f"sidecar:{name}"
        channels[channel] = declare(channel, "provider-output", "opaque", source_path=str(path), continuity="observed-prefix", **getattr(path, "evidence_metadata", {}))
    return channels


def initial_membership(root: Path, blobs) -> dict:
    """Publish required controls; the caller commits the returned event before dispatch."""
    files = {}
    raw = {}
    absent = []
    for name in ("request.json", "start.json", "prompt.txt", "provider-prompt.txt", "system-prompt.txt", "checkpoint.json"):
        path = root / name
        if name in {"provider-prompt.txt", "system-prompt.txt"} and not path.exists():
            absent.append(name)
            continue
        if path.is_symlink() or not path.is_file():
            raise OSError(f"missing regular initial provider control: {name}")
        raw[name] = path.read_bytes()
        digest = blobs.put(raw[name])
        files[name] = {"ref": f"lattice:blob/{digest}", "sha256": digest, "byte_count": len(raw[name])}
    request = json.loads(raw["request.json"])
    start = json.loads(raw['start.json'])
    checkpoint = json.loads(raw['checkpoint.json'])
    if (request['invocation_id'] != root.name or start['invocation_id'] != root.name
            or checkpoint['run_id'] != root.name or checkpoint['request_sha256'] != files['request.json']['sha256']):
        raise ValueError('initial provider journal identity or checkpoint binding disagrees')
    for field, name in (("prompt", "prompt.txt"), ("provider_prompt", "provider-prompt.txt"), ("system_prompt", "system-prompt.txt")):
        content = raw.get(name)
        digest = hashlib.sha256(content).hexdigest() if content is not None else None
        if request[field] != (name if content is not None else None) or request[field + "_sha256"] != digest:
            raise ValueError(f"initial provider {field} binding disagrees with exact bytes")
    channels = request["metadata"]["evidence_channels"]
    return {"evidence_contract": CONTRACT, "journal_id": root.name, "path": str(root),
            "request_ref": files["request.json"]["ref"], "files": files,
            "optional_absences": absent, "channels": channels}


def append_input(root: Path, offset: int, raw: bytes, callback=None) -> None:
    """A failed append/commit leaves a diagnostic tail and stops the caller."""
    descriptor = os.open(root / "stdin.accepted.log", os.O_APPEND | os.O_WRONLY | getattr(os, "O_NOFOLLOW", 0))
    try:
        if os.fstat(descriptor).st_size != offset:
            raise OSError("input journal contains an unadmitted tail")
        write_all(descriptor, raw)
        os.fsync(descriptor)
    finally:
        os.close(descriptor)
    if callback is not None:
        callback(offset, raw)
