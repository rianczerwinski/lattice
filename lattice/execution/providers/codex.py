"""Codex provider-specific execution boundary."""

from __future__ import annotations

from copy import deepcopy
import json
from pathlib import Path
from typing import Any

CODEX_DISABLED_FEATURES = ("hooks", "apps", "plugins", "memories", "multi_agent", "multi_agent_v2")
CODEX_REQUIRED_EXEC_OPTIONS = (
    "--strict-config", "--ignore-user-config", "--ignore-rules", "--output-schema",
    "--output-last-message", "--ephemeral", "--json",
)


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
