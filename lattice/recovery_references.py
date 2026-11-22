"""Read recovery CAS membership from a caller-owned SQLite snapshot.

Only known structured roots are decoded. A reference found inside one of those
objects retains its target bytes; it does not turn arbitrary payload into another
metadata document. Native proofs follow the journal fields read by
``native_recovery_proof._journal``, without interpreting the journals themselves.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from pathlib import Path
from typing import Any, Iterator

from .canonical import strict_json_loads
from .snapshot_index import DEFAULT_LIMITS, InventoryLimits, SnapshotIndex, SnapshotResourceRefusal, read_bounded_document


BLOB_PREFIXES = ("lattice:blob/", "loom:blob/")


def collect_blob_refs(value: Any, refs: set[str]) -> None:
    if isinstance(value, str):
        for prefix in BLOB_PREFIXES:
            if value.startswith(prefix):
                digest = value[len(prefix):]
                if len(digest) == 64 and all(char in "0123456789abcdef" for char in digest):
                    refs.add(digest)
                return
    elif isinstance(value, dict):
        for child in value.values():
            collect_blob_refs(child, refs)
    elif isinstance(value, list):
        for child in value:
            collect_blob_refs(child, refs)


def _structured_blob(blobs: Path, digest: str, limits: InventoryLimits = DEFAULT_LIMITS, resolver=None, *, cas=None) -> Any:
    if len(digest) != 64 or any(char not in "0123456789abcdef" for char in digest):
        raise OSError(f"invalid structured Lattice blob identity: {digest}")
    try:
        if cas is None:
            path = resolver(digest) if resolver else blobs / digest[:2] / digest
            if path.is_symlink() or not path.is_file():
                raise OSError(f"missing blob required by Lattice state: {digest}")
            raw = read_bounded_document(path, limits)
        else:
            from .snapshot_verification import _read_cas_object
            raw = _read_cas_object(blobs.parent, digest, limits, cas=cas)
    except FileNotFoundError as error:
        raise OSError(f"missing blob required by Lattice state: {digest}") from error
    # Hash the exact bytes we interpret, before trusting any dependency they name.
    if hashlib.sha256(raw).hexdigest() != digest:
        raise OSError(f"Lattice blob bytes do not match identity: {digest}")
    try:
        return strict_json_loads(raw)
    except (ValueError, UnicodeDecodeError) as error:
        raise OSError(f"structured Lattice blob is not valid JSON: {digest}") from error


DIRECT_COLUMNS = (
        ("context_blocks", "content_sha256"),
        ("invocations", "compiled_prompt_sha256"),
        ("attempts", "output_sha256"),
        ("artifacts", "content_sha256"),
        ("workflow_commands", "result_sha256"),
        ("conversation_imports", "result_sha256"),
        ("workflow_transitions", "payload_sha256"),
        ("workflow_instances", "pack_definition_sha256"),
)

JSON_COLUMNS = (
        ("invocations", "manifest_json"),
        ("artifacts", "generated_json"),
        ("context_blocks", "transformation_json"),
        ("workflow_commands", "receipt_json"),
        ("workflow_commands", "arguments_json"),
        ("attempts", "runtime_receipt_json"),
        ("runs", "declaration_json"),
        ("runs", "authority_json"),
        ("run_attempts", "request_json"),
        ("run_attempts", "executor_binding_json"),
        ("run_units", "declaration_json"),
        ("events", "payload_json"),
        ("conversation_rounds", "request_json"),
        ("conversation_executions", "recovery_json"),
        ("conversation_checkpoints", "content_json"),
        ("provider_qualifications", "receipt_json"),
)

def _blob_refs(value: Any) -> Iterator[str]:
    # Decoded documents are byte/structure admitted before this bounded-depth walk.
    if isinstance(value, str):
        for prefix in BLOB_PREFIXES:
            if value.startswith(prefix):
                digest = value[len(prefix):]
                if len(digest) == 64 and all(c in "0123456789abcdef" for c in digest):
                    yield digest
                return
    elif isinstance(value, dict):
        for child in value.values():
            yield from _blob_refs(child)
    elif isinstance(value, list):
        for child in value:
            yield from _blob_refs(child)


def _admitted_values(connection, table, column, limits, where=""):
    # octet_length uses SQLite record metadata (Column P5=192 on the exercised
    # runtime); CASE prevents fetching an oversized value into either adapter.
    # CASE prevents Python's SQLite adapter from allocating an oversized value.
    query = f'SELECT octet_length("{column}"), CASE WHEN octet_length("{column}")<=? THEN "{column}" END FROM "{table}" WHERE "{column}" IS NOT NULL {where}'
    for size, value in connection.execute(query, (limits.document_bytes,)):
        if size > limits.document_bytes:
            raise SnapshotResourceRefusal(f"snapshot SQLite document exceeds byte limit: {table}.{column}")
        yield value


def iter_referenced_blob_digests(connection: sqlite3.Connection, blobs: Path, *,
                                 limits: InventoryLimits = DEFAULT_LIMITS,
                                 spool_directory: Path | None = None, blob_resolver=None,
                                 index_path: Path | None = None, cas=None) -> Iterator[str]:
    """Bounded deduplicated closure from a caller-owned sealed SQLite connection.

    Only recognized structured roots are interpreted. Exhaust before relying on
    closure. This disposable reference spool does not modify the source database.
    """
    if cas is not None and blob_resolver is not None:
        raise ValueError('archive CAS reader and local resolver cannot be combined')

    def present(table):
        return connection.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone() is not None

    with SnapshotIndex(directory=spool_directory, limits=limits, work_path=index_path) as index:
        db = index.connection
        db.execute("CREATE TABLE refs(digest TEXT PRIMARY KEY, structured INTEGER DEFAULT 0, native INTEGER DEFAULT 0)")
        def add(digest, structured=0, native=0):
            if not isinstance(digest, str) or len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
                raise OSError("invalid recovery blob identity")
            db.execute("INSERT INTO refs VALUES(?,?,?) ON CONFLICT(digest) DO UPDATE SET structured=max(structured,excluded.structured),native=max(native,excluded.native)", (digest, structured, native))
        def collect(value, native=0):
            for digest in _blob_refs(value):
                add(digest, native=native)
        for table, column in DIRECT_COLUMNS:
            if present(table):
                for value in _admitted_values(connection, table, column, limits):
                    add(value, structured=int(table in {"workflow_commands", "conversation_imports", "workflow_transitions"}))
        for table, column in JSON_COLUMNS:
            if not present(table):
                continue
            for raw in _admitted_values(connection, table, column, limits):
                value = strict_json_loads(raw)
                collect(value)
                if table == "provider_qualifications" and isinstance(value, dict) and value.get("contract_version") == "ConversationRecoveryQualification/1.0":
                    evidence = value.get("evidence_refs", {})
                    if isinstance(evidence, dict):
                        for boundary in ("completed", "interrupted"):
                            proof = evidence.get(boundary)
                            if isinstance(proof, str):
                                collect(proof, native=1)
        from .historical_restore import receipt_blob_dependencies
        for digest in receipt_blob_dependencies(connection, blobs, limits=limits, blob_resolver=blob_resolver, cas=cas):
            add(digest)
        if present("workflow_triggers"):
            for value in _admitted_values(connection, "workflow_triggers", "result_ref", limits):
                collect(value)
        if present("run_artifacts"):
            for column in ("storage_locator", "record_json", "regeneration_json"):
                for raw in _admitted_values(connection, "run_artifacts", column, limits, "AND state='present'"):
                    collect(raw if column == "storage_locator" else strict_json_loads(raw))
        for digest, structured, native in db.execute("SELECT digest,structured,native FROM refs WHERE structured=1 OR native=1 ORDER BY digest"):
            value = _structured_blob(blobs, digest, limits, blob_resolver, cas=cas)
            if structured:
                collect(value)
            if native:
                if not isinstance(value, dict):
                    raise OSError(f"structured Lattice native proof is not an object: {digest}")
                for part in ("first", "continued"):
                    journal = value.get(part, {})
                    if not isinstance(journal, dict):
                        raise OSError(f"structured Lattice native proof journal is not an object: {digest}/{part}")
                    for channel in ("request", "prompt", "stdout", "terminal", "checkpoint"):
                        leaf = journal.get(channel)
                        if isinstance(leaf, str):
                            collect(leaf)
        for row in db.execute("SELECT digest FROM refs ORDER BY digest"):
            yield row[0]


def referenced_blob_digests(connection: sqlite3.Connection, blobs: Path) -> set[str]:
    """Unbounded compatibility result; online capture uses the iterator directly."""
    return set(iter_referenced_blob_digests(connection, blobs))
