"""Read-only diagnostics over canonical or restored Lattice state."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import tempfile
from contextlib import closing
from pathlib import Path
from typing import Any

from .snapshot_index import check_resources, current_resources, job_connect, SnapshotIndex, DEFAULT_LIMITS, read_bounded_document, SnapshotResourceRefusal
from .execution import load_checkpoint

from .canonical import canonical_bytes
from .recovery_references import referenced_blob_digests, iter_referenced_blob_digests
from .snapshot import materialized_snapshot_database, verify_snapshot
from .store import CHANGE_TABLES, LatticeStore, SCHEMA_VERSION


def _connect_read_only(database: Path) -> sqlite3.Connection:
    connection = job_connect(f"file:{database.resolve(strict=True)}?mode=ro", uri=True)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA foreign_keys=ON")
    return connection


def _begin_read_snapshot(connection: sqlite3.Connection) -> None:
    """Pin one SQLite snapshot for every read that follows on this connection.

    Without an explicit transaction a read-only connection under WAL takes a new
    snapshot per statement, so a ledger scan and the count that follows it can
    observe different committed states while a writer is active and the verifier
    reports a false divergence. A deferred BEGIN is the store's own pattern for
    reads that must not mix snapshots (LatticeStore._project_invocation_activity,
    LatticeStore.get_invocation). Under WAL the pinned reader never blocks writers;
    it only holds the checkpoint mark until the caller rolls back.
    """

    connection.execute("BEGIN")
    if not connection.in_transaction:
        raise OSError("Lattice diagnostics could not open a read snapshot")


def _state_digest(connection: sqlite3.Connection, tables: tuple[str, ...]) -> str:
    digest = hashlib.sha256()

    def bind(value: Any) -> None:
        check_resources()
        encoded = canonical_bytes(value)
        digest.update(len(encoded).to_bytes(8, "big"))
        digest.update(encoded)

    bind({"kind": "LatticeStateDigest", "version": 2})
    for table in tables:
        _columns, primary = LatticeStore._table_contract(connection, table)
        order = ",".join(f'"{name}"' for name in primary)
        bind({"stream": "current-view", "table": table})
        for row in connection.execute(f'SELECT * FROM "{table}" ORDER BY {order}'):
            bind(dict(row))
    for name, query in (
        ("events", "SELECT * FROM events ORDER BY seq"),
        ("ledger-changes", "SELECT * FROM ledger_changes ORDER BY seq"),
        ("append-integrity", "SELECT * FROM append_integrity ORDER BY seq"),
    ):
        bind({"stream": name})
        for row in connection.execute(query):
            bind(dict(row))
    return digest.hexdigest()


def _tracked_tables(connection: sqlite3.Connection) -> tuple[str, ...]:
    tables = tuple(sorted(str(row[0]) for row in connection.execute("SELECT tbl_name FROM sqlite_master WHERE type='trigger' AND name LIKE 'ledger_%_insert'")))
    unknown = sorted(set(tables) - set(CHANGE_TABLES))
    if unknown:
        raise OSError(f"Lattice database declares unknown change-ledger tables: {unknown}")
    if not tables:
        raise OSError("Lattice database has no installed change-ledger table contracts")
    return tables


def _referenced_blobs(connection: sqlite3.Connection, blobs: Path) -> set[str]:
    return referenced_blob_digests(connection, blobs)


def _verify_blob(path: Path, expected: str) -> int:
    if path.is_symlink() or not path.is_file():
        raise OSError(f"missing blob required by Lattice state: {expected}")
    digest = hashlib.sha256()
    byte_count = 0
    with path.open("rb") as handle:
        while chunk := handle.read(1024 * 1024):
            check_resources()
            digest.update(chunk)
            byte_count += len(chunk)
    check_resources()
    if digest.hexdigest() != expected:
        raise OSError(f"Lattice blob bytes do not match identity: {expected}")
    return byte_count


def _read_json_object(path: Path, *, limits=DEFAULT_LIMITS) -> dict[str, Any]:
    try:
        value = json.loads(read_bounded_document(path, limits))
    except (FileNotFoundError, json.JSONDecodeError, UnicodeDecodeError) as error:
        raise OSError(f"invalid model-run journal JSON: {path}") from error
    if not isinstance(value, dict):
        raise OSError(f"model-run journal JSON is not an object: {path}")
    return value


def _run_directories(root):
    with os.scandir(root) as entries:
        for entry in entries:
            check_resources()
            yield Path(entry.path)


def _admitted_journals(connection: sqlite3.Connection, journals: sqlite3.Connection) -> None:
    """Spool admission membership from the same pinned read as the ledger checks."""
    journals.execute('CREATE TABLE admitted_journals(id TEXT PRIMARY KEY)')

    def admit(path):
        if not isinstance(path, str) or not path:
            raise OSError('admitted model-run journal has no path identity')
        journals.execute('INSERT OR IGNORE INTO admitted_journals VALUES(?)', (Path(path).name,))

    for (path,) in connection.execute('SELECT journal_path FROM attempts WHERE journal_path IS NOT NULL'):
        check_resources()
        admit(path)
    for (raw,) in connection.execute("SELECT payload_json FROM events WHERE event_type='attempt.journal'"):
        check_resources()
        try:
            membership = json.loads(raw)
        except (json.JSONDecodeError, TypeError) as error:
            raise OSError('invalid admitted model-run journal membership') from error
        if not isinstance(membership, dict):
            raise OSError('invalid admitted model-run journal membership')
        admit(membership.get('path'))
        if membership.get('journal_id') is not None:
            admit(membership['journal_id'])


def _unadmitted_initializer(run_root: Path, start: dict[str, Any], streams: tuple[Path, ...], *, limits) -> bool:
    """Recognize retained setup diagnostics, never a resumable/completed attempt.

    bind_request writes request/prompt before generating the first checkpoint.
    A packaging or process failure in that window must not prevent preservation
    of unrelated admitted work. Empty streams alone do not establish admission
    absence: the caller must also check the complete pinned ledger census.
    """
    if any(path.stat().st_size for path in streams):
        return False
    if any((run_root/name).exists() for name in ('checkpoint.json', 'continuation.json', 'terminal.json')):
        return False
    request = _read_json_object(run_root/'request.json', limits=limits)
    if request.get('version') != 1 or start.get('version') != 2:
        return False
    if any(request.get(key) != start.get(key) for key in ('invocation_id', 'driver', 'subject', 'model', 'effort')):
        return False
    allowed = {'start.json', 'request.json', 'stdout.log', 'stderr.log', 'progress.jsonl'}
    if streams != tuple(run_root/name for name in ('stdout.log', 'stderr.log', 'progress.jsonl')):
        return False
    for key, filename in (('prompt', 'prompt.txt'), ('provider_prompt', 'provider-prompt.txt'), ('system_prompt', 'system-prompt.txt')):
        name, digest = request.get(key), request.get(key+'_sha256')
        if name is None and key != 'prompt':
            if digest is not None:
                return False
            continue
        if name != filename or not isinstance(digest, str):
            return False
        path = run_root/name
        if path.is_symlink() or not path.is_file() or hashlib.sha256(read_bounded_document(path, limits)).hexdigest() != digest:
            return False
        allowed.add(name)
    return all(path.name in allowed and path.is_file() and not path.is_symlink() for path in _run_directories(run_root))


def _assess_one_model_run(run_root: Path, *, limits=DEFAULT_LIMITS,
                          historical_journals=None, admitted_journals=None) -> str:
    """Interpret one journal after the caller establishes its file membership."""
    if historical_journals is not None and historical_journals.execute(
        'SELECT 1 FROM diagnostic_journals WHERE id=?', (run_root.name,)
    ).fetchone() is not None:
        # Only declared membership whose admitted CAS ancestry was verified
        # may retain an incomplete raw diagnostic tail.
        return 'historical'
    start = _read_json_object(run_root / "start.json", limits=limits)
    if start.get("event") != "start" or start.get("invocation_id") != run_root.name:
        raise OSError(f"model-run start record disagrees with its directory identity: {run_root}")
    stdout = run_root / str(start.get("stdout", "stdout.log"))
    stderr = run_root / str(start.get("stderr", "stderr.log"))
    progress = run_root / str(start.get("progress", "progress.jsonl"))
    if any(path.is_symlink() or not path.is_file() for path in (stdout, stderr, progress)):
        raise OSError(f"model-run journal is missing a required raw stream: {run_root}")
    with progress.open('rb') as lines:
        line_number = 0
        while line := lines.readline(limits.document_bytes + 1):
            line_number += 1
            if len(line) > limits.document_bytes:
                raise SnapshotResourceRefusal('model-run progress row exceeds byte limit')
            check_resources()
            try:
                event = json.loads(line)
            except (json.JSONDecodeError, UnicodeDecodeError) as error:
                raise OSError(f"model-run progress journal has invalid JSON at {progress}:{line_number}") from error
            if not isinstance(event, dict) or event.get("channel") not in {"stdout", "stderr"} and not str(event.get("channel", "")).startswith("sidecar-"):
                raise OSError(f"model-run progress journal has an invalid event at {progress}:{line_number}")
    request = run_root / "request.json"
    checkpoint_path = run_root / "checkpoint.json"
    if request.exists() or checkpoint_path.exists():
        if (request.is_file() and not request.is_symlink() and admitted_journals is not None
            and admitted_journals.execute('SELECT 1 FROM admitted_journals WHERE id=?', (run_root.name,)).fetchone() is None
            and _unadmitted_initializer(run_root, start, (stdout, stderr, progress), limits=limits)):
            return 'initializer'
        if request.is_symlink() or checkpoint_path.is_symlink() or not request.is_file() or not checkpoint_path.is_file():
            raise OSError(f"model-run checkpoint pair is incomplete: {run_root}")
        try:
            # The loader preserves checkpoint identity checks; admit its
            # input documents before it decodes them.
            for name in ('request.json', 'checkpoint.json'):
                read_bounded_document(run_root/name, limits)
            checkpoint = load_checkpoint(run_root)
        except (FileNotFoundError, KeyError, TypeError, ValueError, json.JSONDecodeError) as error:
            raise OSError(f"model-run checkpoint binding failed: {run_root}") from error
        observed = checkpoint.get("observed")
        if not isinstance(observed, dict) or observed.get("stdout_bytes") != stdout.stat().st_size or observed.get("stderr_bytes") != stderr.stat().st_size:
            raise OSError(f"model-run checkpoint stream counts disagree with raw journals: {run_root}")
        continuation_path = run_root / "continuation.json"
        continuation = _read_json_object(continuation_path, limits=limits)
        binding = continuation.get("generated_object", {}).get("binding") if isinstance(continuation.get("generated_object"), dict) else None
        checkpoint_bytes = (json.dumps(checkpoint, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
        if not isinstance(binding, dict) or binding.get("artifact_id") != checkpoint.get("generated_object", {}).get("artifact_id") or binding.get("sha256") != hashlib.sha256(checkpoint_bytes).hexdigest():
            raise OSError(f"model-run continuation is not bound to the current checkpoint: {run_root}")
    terminal_path = run_root / "terminal.json"
    if terminal_path.exists():
        terminal = _read_json_object(terminal_path, limits=limits)
        if terminal.get("event") != "finish" or terminal.get("invocation_id") != run_root.name or terminal.get("stdout_bytes") != stdout.stat().st_size or terminal.get("stderr_bytes") != stderr.stat().st_size:
            raise OSError(f"model-run terminal receipt disagrees with raw journals: {run_root}")
        return 'terminal'
    return 'ordinary'


def _assess_model_runs(runs_root: Path, *, limits=DEFAULT_LIMITS, historical_journals: sqlite3.Connection | None = None,
                       admitted_journals: sqlite3.Connection | None = None) -> dict[str, int]:
    if not runs_root.exists():
        return {"run_count": 0, "terminal_count": 0, "journal_bytes": 0, "historical_diagnostic_count": 0, "unadmitted_initializer_count": 0}
    if runs_root.is_symlink() or not runs_root.is_dir():
        raise OSError(f"model-run journal root is not a real directory: {runs_root}")
    run_count = 0
    terminal_count = 0
    journal_bytes = 0
    historical_count = 0
    initializer_count = 0
    for run_root in _run_directories(runs_root):
        check_resources()
        if run_root.is_symlink() or not run_root.is_dir():
            raise OSError(f"model-run journal entry is not a real directory: {run_root}")
        with SnapshotIndex(limits=limits) as index:
            for relative, kind in index.walk(run_root):
                if kind == 'file':
                    journal_bytes += (run_root/relative).stat().st_size
        result = _assess_one_model_run(run_root, limits=limits, historical_journals=historical_journals,
                                       admitted_journals=admitted_journals)
        historical_count += result == 'historical'
        initializer_count += result == 'initializer'
        terminal_count += result == 'terminal'
        run_count += 1
    return {"run_count": run_count, "terminal_count": terminal_count, "journal_bytes": journal_bytes, "historical_diagnostic_count": historical_count, "unadmitted_initializer_count": initializer_count}


_LOCAL_HISTORY_POINTER = object()


def _historical_journals(connection: sqlite3.Connection, data_root: Path, journals: sqlite3.Connection, *, limits=DEFAULT_LIMITS, cas=None,
                         pointer_bytes=_LOCAL_HISTORY_POINTER, spool_directory=None) -> bool:
    """Validate admitted ancestry on this read snapshot, allowing later work.

    HistoricalReceipts checks the publication frontier against retained CAS and
    immutable ledger prefixes. The strict initial-publication verifier would
    reject legitimate subsequent commits, so it is not the runtime assessor.
    """
    from . import snapshot_verification as verifier
    journals.execute('CREATE TABLE diagnostic_journals(id TEXT PRIMARY KEY)')
    pointer = data_root / 'acceptance/historical-restore.json'
    present = connection.execute('SELECT 1 FROM events WHERE event_type=? LIMIT 1', (verifier.RESTORE_EVENT,)).fetchone()
    if present is None:
        has_pointer = pointer.exists() if pointer_bytes is _LOCAL_HISTORY_POINTER else pointer_bytes is not None
        if has_pointer:
            raise OSError('historical receipt pointer has no ledger authority')
        return False
    if pointer_bytes is None:
        raise OSError('historical receipt pointer missing')
    job = current_resources()
    limits = verifier.ValidationLimits(document_bytes=limits.document_bytes,
        row_bytes=limits.row_bytes, path_bytes=limits.path_bytes, path_depth=limits.path_depth,
        spool_bytes=job.max_spool_bytes if job is not None else verifier.ValidationLimits().spool_bytes)
    if spool_directory is None and job is not None:
        spool_directory = job.directory
    with tempfile.TemporaryDirectory(prefix='lattice-diagnostic-history-', dir=spool_directory) as temporary, closing(verifier.validation_spool(Path(temporary)/'history.sqlite3', limits)) as spool:
        history = verifier.HistoricalReceipts(connection, data_root, spool, temporary, limits, cas=cas).validate()
    if pointer_bytes is _LOCAL_HISTORY_POINTER:
        try:
            raw = verifier.document(pointer, limits)
        except FileNotFoundError as error:
            raise OSError('historical receipt pointer missing') from error
    else:
        raw = pointer_bytes
    if canonical_bytes(history['latest_receipt']) != raw:
        raise OSError('historical receipt pointer missing/rebound')
    body = verifier.receipt_body(data_root, history['latest_receipt'], limits, cas=cas)
    for event in verifier.bounded_rows(connection, 'events', limits, 'WHERE seq<=? AND event_type=? ORDER BY seq', (body['through_seq'], 'attempt.journal')):
        membership = json.loads(event['payload_json'])
        if membership.get('evidence_contract') != 'lattice-provider-evidence/1':
            # Legacy path/request_ref membership does not declare admitted
            # controls or extents. Keep its ordinary raw-journal validation.
            continue
        journal = verifier.path_name(membership.get('journal_id'), limits)
        if '/' in journal or Path(membership.get('path', '')).name != journal:
            raise OSError('historical provider journal identity differs')
        journals.execute('INSERT OR IGNORE INTO diagnostic_journals VALUES(?)', (journal,))
    return journals.execute('SELECT 1 FROM diagnostic_journals LIMIT 1').fetchone() is not None


def assess_database(connection: sqlite3.Connection, *, limits=DEFAULT_LIMITS) -> dict[str, Any]:
    """Assess application SQL state on the caller's pinned read snapshot.

    This is the SAME database half of ordinary root diagnostics. It accepts a
    separately recovered image without any original root/blob/journal access.
    A caller still owes complete CAS, journal and historical-receipt evidence;
    this result alone cannot attest application recoverability.
    """
    if not connection.in_transaction:
        raise OSError('database assessment requires a pinned read snapshot')
    # Check record sizes in SQLite before legacy integrity code decodes row
    # images. The CASE-based reference iterator separately bounds documents.
    for (table,) in connection.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"):
        quote = lambda name: '"' + name.replace('"', '""') + '"'
        columns = [row[1] for row in connection.execute('PRAGMA table_info('+quote(table)+')')]
        size = '+'.join('coalesce(length(CAST('+quote(c)+' AS BLOB)),0)' for c in columns)
        if connection.execute('SELECT 1 FROM '+quote(table)+' WHERE ('+size+')>? LIMIT 1', (limits.document_bytes,)).fetchone():
            raise SnapshotResourceRefusal('diagnostic SQLite row exceeds byte limit: '+table)
    integrity = connection.execute("PRAGMA integrity_check").fetchone()[0]
    if integrity != "ok":
        raise OSError(f"SQLite integrity check failed: {integrity}")
    foreign_keys = connection.execute("PRAGMA foreign_key_check").fetchmany(5)
    if foreign_keys:
        raise OSError(f"SQLite foreign-key check failed: {foreign_keys[:5]}")
    LatticeStore._verify_integrity_chain(connection)
    schema_version = int(connection.execute("SELECT COALESCE(MAX(version),0) FROM schema_migrations").fetchone()[0])
    tracked_tables = _tracked_tables(connection)
    if schema_version >= SCHEMA_VERSION and set(tracked_tables) != set(CHANGE_TABLES):
        raise OSError(f"current Lattice schema is missing change-ledger contracts: {sorted(set(CHANGE_TABLES) - set(tracked_tables))}")
    LatticeStore._verify_current_views_against_change_ledger(connection, tracked_tables)
    state_digest = _state_digest(connection, tracked_tables)
    present_tables = {str(row[0]) for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    durable_runs = {
        "total": int(connection.execute("SELECT COUNT(*) FROM runs").fetchone()[0]) if "runs" in present_tables else 0,
        "active": int(connection.execute("SELECT COUNT(*) FROM runs WHERE state IN ('running','waiting','stopping')").fetchone()[0]) if "runs" in present_tables else 0,
        "units": int(connection.execute("SELECT COUNT(*) FROM run_units").fetchone()[0]) if "run_units" in present_tables else 0,
        "present_artifact_bytes": int(connection.execute("SELECT COALESCE(SUM(byte_count),0) FROM run_artifacts WHERE state='present'").fetchone()[0]) if "run_artifacts" in present_tables else 0,
    }
    active_work = {
        "attempts": int(connection.execute("SELECT COUNT(*) FROM attempts WHERE state IN ('leased','running')").fetchone()[0]),
        "runs": durable_runs["active"],
        "commands": int(connection.execute("SELECT COUNT(*) FROM workflow_commands WHERE state='running'").fetchone()[0]),
        "imports": int(connection.execute("SELECT COUNT(*) FROM conversation_imports WHERE state='running'").fetchone()[0]),
        "leases": int(connection.execute("SELECT COUNT(*) FROM leases WHERE state='active'").fetchone()[0]),
    }
    return {
        'schema_version': schema_version,
        'expected_schema_version': SCHEMA_VERSION,
        'state_digest': state_digest,
        'tracked_table_count': len(tracked_tables),
        'durable_runs': durable_runs,
        'active_work': active_work,
    }


def assess_data_root(data_root: Path, *, database_path: Path | None = None, limits=DEFAULT_LIMITS) -> dict[str, Any]:
    with SnapshotIndex(limits=limits) as index:
        data_root = data_root.expanduser().resolve(strict=True)
        database = database_path or data_root / "lattice.sqlite3"
        connection = _connect_read_only(database)
        try:
            _begin_read_snapshot(connection)
            sql_assessment = assess_database(connection, limits=limits)
            historical = _historical_journals(connection, data_root, index.connection, limits=limits)
            _admitted_journals(connection, index.connection)
            index.connection.execute('CREATE TABLE diagnostic_refs(digest TEXT PRIMARY KEY)')
            for digest in iter_referenced_blob_digests(connection, data_root / 'blobs', limits=limits):
                index.connection.execute('INSERT INTO diagnostic_refs VALUES(?)', (digest,))
        finally:
            # Release the pinned snapshot as soon as the last SQL read is done. The blob
            # and model-run journal hashing below is filesystem work that can take many
            # minutes on a live root and must not hold the WAL checkpoint mark.
            if connection.in_transaction:
                connection.rollback()
            connection.close()
        blob_count = blob_bytes = 0
        for (digest,) in index.connection.execute('SELECT digest FROM diagnostic_refs ORDER BY digest'):
            blob_bytes += _verify_blob(data_root/'blobs'/digest[:2]/digest, digest)
            blob_count += 1
        model_runs = _assess_model_runs(data_root / "model-runs", limits=limits,
            historical_journals=index.connection if historical else None, admitted_journals=index.connection)
        return {
            "data_root": str(data_root),
            "database": str(database),
            **sql_assessment,
            "referenced_blob_count": blob_count,
            "referenced_blob_bytes": blob_bytes,
            "model_runs": model_runs,
        }


def latest_backup(backups: Path) -> Path | None:
    if not backups.is_dir():
        return None
    candidates = sorted((path for path in backups.iterdir() if not path.name.startswith(".") and path.is_dir() and (path / "snapshot.json").is_file()), reverse=True)
    return candidates[0] if candidates else None


def assess_backup(snapshot_root: Path, *, limits=None) -> dict[str, Any]:
    limits = limits or DEFAULT_LIMITS
    manifest = verify_snapshot(snapshot_root, materialize_inventory=False, limits=limits)
    with materialized_snapshot_database(snapshot_root, manifest) as database:
        data = assess_data_root(snapshot_root, database_path=database, limits=limits)
    data["database"] = str(snapshot_root / manifest.get("database", {}).get("path", "lattice.sqlite3"))
    expected = manifest.get("state_digest")
    if expected is not None and data["state_digest"] != expected:
        raise OSError(f"snapshot logical state changed: expected {expected}, got {data['state_digest']}")
    return {"snapshot_root": str(snapshot_root.resolve()), "generated_at": manifest["generated_object"]["generated_at"], "artifact_id": manifest["generated_object"]["artifact_id"], **data}
