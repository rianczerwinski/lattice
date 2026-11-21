#!/usr/bin/env python3
"""Custody: every durable store, one encrypted restic repository, one job.

A store is registered once in stores.json with its kind, and this job applies
the procedure that kind needs:

  tree    freeze included files with APFS clones and hash their exact bytes.
  sqlite  a consistent copy is staged through SQLite's online backup API,
          verified immutable with SQLite checks, snapshotted uncompressed
          (restic's rolling-hash chunker shares almost every chunk with the
          previous copy; a .zst would be a different byte stream each time and
          would deduplicate against nothing), then deleted.

Every run: gate on the metered-network verdict (netgate, fails closed), refuse
the first bulk upload until an explicit go marker exists, snapshot every
enabled tree store, snapshot each sqlite store whose interval has elapsed,
apply proof-protected retention grouped by tag, prune weekly, and independently
restore each store at least monthly. Restic's sampled check is supplementary. State
lands in state/status.json. Nothing here is a read path: local stays canonical
and the repository is a restore source, exercised by `custody drill`.
"""

from __future__ import annotations

import argparse
import fcntl
import json
import logging
import os
import re
import selectors
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import uuid
from collections.abc import Callable
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path

import snapshot_evidence as evidence
import receipt_store

# Deferred local-maintenance imports must use this operation's lock descriptor,
# including when launchd executes this file as __main__ rather than importing it.
sys.modules.setdefault('custody', sys.modules[__name__])

LOADED_SOURCE_SHA256 = evidence.sha256(Path(__file__))

TOOL = Path(__file__).resolve().parent
ROOT = TOOL.parents[2]
sys.path.insert(0, str(TOOL.parent / "storage"))
import storage as capacity

MANIFEST_PATH = TOOL / "stores.json"
STATE_DIR = TOOL / "state"
STATUS_PATH = STATE_DIR / "status.json"
GO_MARKER = STATE_DIR / "go"
STAGING_DIR = STATE_DIR / "staging"
LOG_PATH = STATE_DIR / "custody.log"
NETGATE = ROOT / "axis" / "tools" / "netgate"
EXTRA_PATH = ("/opt/homebrew/bin", "/usr/local/bin")

KINDS = ("tree", "sqlite")
PRUNE_INTERVAL_SECONDS = 7 * 24 * 3600
CHECK_INTERVAL_SECONDS = 30 * 24 * 3600
CHECK_SUBSET = "5%"
BACKUP_TIMEOUT_SECONDS = 12 * 3600
STALL_SECONDS = 15 * 60
PROGRESS_REPORT_SECONDS = 30.0

log = logging.getLogger("custody")
_LOCK_FD: int | None = None
_DISK_FDS: tuple[int, ...] = ()


@contextmanager
def exclusive_run():
    """One owner for staging, status and retention, including surviving children.

    flock is released by the kernel on exit. Passing its descriptor to restic
    keeps a killed Python parent from admitting cleanup over a live upload.
    The lock file is never unlinked (that would allow two lock identities).
    """
    global _LOCK_FD
    path = STATUS_PATH.with_suffix(".lock")
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        _LOCK_FD = fd
        yield
    finally:
        if _LOCK_FD == fd:
            _LOCK_FD = None
        os.close(fd)


def child_lock_fds() -> tuple[int, ...]:
    return _DISK_FDS + (() if _LOCK_FD is None else (_LOCK_FD,))


class ManifestError(ValueError):
    """stores.json does not describe a set of stores this job can custody."""


@dataclass(frozen=True)
class Store:
    name: str
    kind: str
    path: Path
    tag: str
    owner: str
    excludes: tuple[str, ...] = ()
    interval_seconds: int = 0
    reserve_bytes: int = 0
    enabled: bool = True
    source_proof: str | None = None

    def resolved_excludes(self) -> list[str]:
        """Path-shaped excludes are relative to the store; patterns pass through."""
        resolved = []
        for entry in self.excludes:
            if "/" in entry and not any(ch in entry for ch in "*?["):
                resolved.append(str(self.path / entry))
            else:
                resolved.append(entry)
        return resolved


@dataclass(frozen=True)
class Manifest:
    stores: tuple[Store, ...]
    keep_within: str
    keep_weekly: str

    def enabled(self, only: set[str] | None = None) -> list[Store]:
        return [s for s in self.stores if s.enabled and (only is None or s.name in only)]


def load_manifest(path: Path | None = None, root: Path | None = None) -> Manifest:
    path = path or MANIFEST_PATH
    root = root or ROOT
    try:
        raw = json.loads(path.read_text())
    except OSError as err:
        raise ManifestError(f"cannot read {path}: {err}") from err
    except json.JSONDecodeError as err:
        raise ManifestError(f"{path} is not valid JSON: {err}") from err

    retention = raw.get("retention") or {}
    keep_within = retention.get("keep_within")
    keep_weekly = retention.get("keep_weekly")
    if not isinstance(keep_within, str) or not isinstance(keep_weekly, str):
        raise ManifestError("retention.keep_within and retention.keep_weekly must be strings")

    entries = raw.get("stores")
    if not isinstance(entries, list) or not entries:
        raise ManifestError("stores must be a non-empty list")

    stores: list[Store] = []
    names: set[str] = set()
    tags: set[str] = set()
    root = root.resolve()
    for index, entry in enumerate(entries):
        if not isinstance(entry, dict):
            raise ManifestError(f"stores[{index}] must be an object")
        name = entry.get("name")
        kind = entry.get("kind")
        rel = entry.get("path")
        tag = entry.get("tag")
        owner = entry.get("owner")
        for field, value in (("name", name), ("kind", kind), ("path", rel), ("tag", tag), ("owner", owner)):
            if not isinstance(value, str) or not value:
                raise ManifestError(f"stores[{index}].{field} must be a non-empty string")
        if kind not in KINDS:
            raise ManifestError(f"store {name!r}: kind {kind!r} is not one of {KINDS}")
        if name in names:
            raise ManifestError(f"store name {name!r} is declared twice")
        if tag in tags:
            raise ManifestError(f"store {name!r}: tag {tag!r} is already used; retention groups by tag")
        if Path(rel).is_absolute():
            raise ManifestError(f"store {name!r}: path must be relative to the AXISVI root")
        absolute = (root / rel).resolve()
        if root not in absolute.parents:
            raise ManifestError(f"store {name!r}: path {rel!r} escapes the AXISVI root")
        excludes = entry.get("excludes", [])
        if not isinstance(excludes, list) or not all(isinstance(e, str) and e for e in excludes):
            raise ManifestError(f"store {name!r}: excludes must be a list of non-empty strings")
        if any('/' in entry and (Path(entry).is_absolute() or '..' in Path(entry).parts
               or any(char in entry for char in '*?[')) for entry in excludes):
            raise ManifestError(f"store {name!r}: path excludes must be literal relative paths")
        interval = entry.get("interval_seconds", 0)
        reserve = entry.get("reserve_bytes", 0)
        if not isinstance(interval, int) or interval < 0 or not isinstance(reserve, int) or reserve < 0:
            raise ManifestError(f"store {name!r}: interval_seconds and reserve_bytes must be non-negative integers")
        if kind == "sqlite" and interval <= 0:
            raise ManifestError(f"store {name!r}: a sqlite store needs interval_seconds > 0")
        enabled = entry.get("enabled", True)
        if not isinstance(enabled, bool):
            raise ManifestError(f"store {name!r}: enabled must be a boolean")
        source_proof = entry.get("source_proof")
        if source_proof not in (None, "octopus-native-prefixes") or (source_proof and kind != 'tree'):
            raise ManifestError(f"store {name!r}: unsupported source proof")
        names.add(name)
        tags.add(tag)
        stores.append(Store(
            name=name, kind=kind, path=absolute, tag=tag, owner=owner,
            excludes=tuple(excludes), interval_seconds=interval,
            reserve_bytes=reserve, enabled=enabled,
            source_proof=source_proof,
        ))
    return Manifest(stores=tuple(stores), keep_within=keep_within, keep_weekly=keep_weekly)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _atomic_json(path: Path, payload: dict) -> None:
    evidence.atomic_json(path, payload)


def read_status(path: Path | None = None) -> dict:
    try:
        status = json.loads((path or STATUS_PATH).read_text())
    except FileNotFoundError:
        return {}
    if not isinstance(status, dict) or any(
        not isinstance(status.get(key, {}), dict) for key in ('stores', 'drills')
    ):
        raise ValueError('custody status is malformed; retained unchanged')
    return status


def configure_logging(log_path: Path | None) -> None:
    root_logger = logging.getLogger()
    root_logger.setLevel(logging.INFO)
    formatter = logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s")
    if log_path is not None:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        handler: logging.Handler = RotatingFileHandler(log_path, maxBytes=5 * 1024 * 1024, backupCount=3)
    else:
        handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(formatter)
    root_logger.handlers[:] = [handler]


def metered_reason() -> str | None:
    """The netgate verdict, or a reason the gate itself could not answer."""
    if str(NETGATE) not in sys.path:
        sys.path.insert(0, str(NETGATE))
    try:
        import netgate
    except ImportError:
        if os.environ.get("NETGATE_ALLOW_METERED") == "1":
            return None
        return "gate-unavailable (netgate shim not importable)"
    return netgate.metered_reason()


def find_restic() -> str | None:
    search = os.environ.get("PATH", "") + os.pathsep + os.pathsep.join(EXTRA_PATH)
    return shutil.which("restic", path=search)


def run_restic(restic: str, args: list[str], *, timeout: int = 6 * 3600) -> tuple[dict, str]:
    cmd = [restic, *args]
    log.info("restic %s", " ".join(args))
    started = time.monotonic()
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout,
                          pass_fds=child_lock_fds())
    result: dict = {
        "args": args,
        "exit": proc.returncode,
        "seconds": round(time.monotonic() - started, 1),
    }
    for line in proc.stderr.splitlines():
        if line.strip():
            log.info("restic: %s", line.strip()[:400])
    if proc.returncode != 0:
        result["error"] = "\n".join(l for l in proc.stderr.splitlines() if l.strip())[-800:]
        log.error("restic %s exited %d", args[0], proc.returncode)
    return result, proc.stdout


def progress_summary(event: dict) -> dict:
    restore = any(key in event for key in ('bytes_restored','files_restored','bytes_skipped','files_skipped'))
    done = ((event.get('bytes_restored',0) or 0) + (event.get('bytes_skipped',0) or 0)) if restore else event.get('bytes_done')
    files = ((event.get('files_restored',0) or 0) + (event.get('files_skipped',0) or 0)) if restore else event.get('files_done')
    # Restic AddSkippedFile excludes skipped items from its Total counters:
    # https://github.com/restic/restic/blob/v0.19.1/internal/ui/restore/progress.go
    total_bytes=((event.get('total_bytes',0) or 0)+(event.get('bytes_skipped',0) or 0)) if restore else event.get('total_bytes')
    total_files=((event.get('total_files',0) or 0)+(event.get('files_skipped',0) or 0)) if restore else event.get('total_files')
    percent = (min(1.0,done/total_bytes) if total_bytes else None) if restore else event.get('percent_done')
    return {
        "percent_done": percent,
        "bytes_done": done,
        "total_bytes": total_bytes,
        "files_done": files,
        "total_files": total_files,
        "seconds_remaining": event.get("seconds_remaining"),
        "at": _now(),
    }


def run_restic_backup(
    restic: str,
    args: list[str],
    *,
    on_progress: Callable[[dict], None] | None = None,
    timeout: float = BACKUP_TIMEOUT_SECONDS,
    stall_seconds: float = STALL_SECONDS,
    report_seconds: float = PROGRESS_REPORT_SECONDS,
) -> tuple[dict, str]:
    """Watch native backup or restore JSON progress through bounded deadlines.

    Deadlines use the wall clock on purpose: the monotonic clock stops while
    the machine sleeps, and a connection that died across an overnight sleep
    once left an upload idle at 0% CPU for nine hours under a monotonic
    timeout, holding the hourly schedule. A stream that reports no new bytes
    for stall_seconds is killed and recorded as stalled; progress is handed
    to on_progress every report_seconds so it is visible from outside.
    """
    cmd = [restic, *args]
    log.info("restic %s", " ".join(args))
    started = time.time()
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            pass_fds=child_lock_fds())
    assert proc.stdout is not None
    fd = proc.stdout.fileno()
    sel = selectors.DefaultSelector()
    sel.register(fd, selectors.EVENT_READ)
    events: list[str] = []
    buffer = b""
    last_completed: tuple | None = None
    last_change = started
    last_report = 0.0
    error: str | None = None

    def handle(raw: bytes) -> None:
        nonlocal last_completed, last_change, last_report
        line = raw.decode("utf-8", "replace").strip()
        if not line:
            return
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            log.info("restic: %s", line[:400])
            return
        if event.get("message_type") == "status":
            normalized=progress_summary(event)
            completed=(normalized['bytes_done'],normalized['files_done'])
            if completed != last_completed:
                last_completed = completed
                last_change = time.time()
            if on_progress is not None and time.time() - last_report >= report_seconds:
                last_report = time.time()
                on_progress(progress_summary(event))
            return
        events.append(line)
        if event.get("message_type") == "error":
            log.error("restic: %s", line[:400])

    try:
        while True:
            now = time.time()
            if now - started > timeout:
                error = f"timeout after {int(now - started)}s"
                proc.kill()
                break
            if now - last_change > stall_seconds:
                error = f"stalled: no progress for {int(now - last_change)}s"
                proc.kill()
                break
            if sel.select(timeout=1.0):
                chunk = os.read(fd, 65536)
                if not chunk:
                    break
                buffer += chunk
                while b"\n" in buffer:
                    raw, buffer = buffer.split(b"\n", 1)
                    handle(raw)
            elif proc.poll() is not None:
                break
        if buffer:
            handle(buffer)
    finally:
        sel.close()
        proc.stdout.close()
        proc.wait(timeout=60)

    result: dict = {
        "args": args,
        "exit": proc.returncode if error is None else (proc.returncode or 1),
        "seconds": round(time.time() - started, 1),
    }
    if error is not None:
        result["error"] = error
        log.error("restic %s: %s", args[0], error)
    elif proc.returncode != 0:
        result["error"] = "\n".join(events)[-800:]
        log.error("restic %s exited %d", args[0], proc.returncode)
    return result, "\n".join(events)


def summarize_backup(stdout: str) -> dict:
    """Pull restic's final summary out of its --json event stream."""
    for line in reversed(stdout.splitlines()):
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        if event.get("message_type") == "summary":
            return {
                "files_new": event.get("files_new"),
                "files_changed": event.get("files_changed"),
                "data_added": event.get("data_added"),
                "total_files": event.get("total_files_processed"),
                "total_bytes": event.get("total_bytes_processed"),
                "snapshot": event.get("snapshot_id"),
            }
    return {}


def repository_has_snapshots(restic: str) -> bool | None:
    """True/False, or None when the repository cannot be read at all."""
    result, stdout = run_restic(restic, ["snapshots", "--json"], timeout=300)
    if result["exit"] != 0:
        return None
    try:
        return bool(json.loads(stdout or "[]"))
    except json.JSONDecodeError:
        return None


def stage_database_copy(source: Path, staging: Path, prefix: str = "database") -> Path:
    """A consistent, closed, verified copy of a live database.

    Uses SQLite's online backup API, which is safe against the live writer,
    then reopens the copy immutable so verification cannot manufacture WAL
    sidecars beside a file that is supposed to be a single artifact.
    """
    staging.mkdir(parents=True, exist_ok=True, mode=0o700)
    target = staging / f"{prefix}-{datetime.now(timezone.utc):%Y%m%dT%H%M%S}-{uuid.uuid4().hex}.db"
    source_conn = sqlite3.connect(f"file:{source}?mode=ro", uri=True)
    destination = sqlite3.connect(target)
    try:
        source_conn.backup(destination)
    finally:
        destination.close()
        source_conn.close()
    os.chmod(target, 0o600)

    conn = sqlite3.connect(f"file:{target}?mode=ro&immutable=1", uri=True)
    try:
        row = conn.execute("PRAGMA quick_check").fetchone()
        if not row or row[0] != "ok":
            raise RuntimeError(f"staged database failed quick_check: {row}")
    finally:
        conn.close()
    evidence.sqlite_identity(target)
    return target


def due(status: dict, key: str, interval: float, now: float) -> bool:
    last = status.get(key)
    return not isinstance(last, (int, float)) or (now - last) >= interval


def snapshot_due(store: Store, store_status: dict, now: float) -> bool:
    if store.kind == "tree":
        return True
    return due(store_status, "last_snapshot_epoch", store.interval_seconds, now)


def snapshot_tree(
    restic: str, store: Store, common: list[str],
    on_progress: Callable[[dict], None] | None = None,
) -> dict:
    if "--dry-run" in common:
        return {"exit": 0, "dry_run": True, "source": str(store.path)}
    return snapshot_frozen(restic, store, common, STAGING_DIR, on_progress)


def snapshot_sqlite(
    restic: str, store: Store, common: list[str], staging: Path,
    on_progress: Callable[[dict], None] | None = None,
) -> dict:
    free = shutil.disk_usage(staging.parent if staging.parent.exists() else ROOT).free
    need = store.path.stat().st_size + store.reserve_bytes
    if free < need:
        log.error("%s: staging skipped, %d free, %d required", store.name, free, need)
        return {"exit": 1, "skipped": "insufficient free space", "free_bytes": free, "required_bytes": need}
    if "--dry-run" in common:
        return {"exit": 0, "dry_run": True, "required_bytes": need}
    return snapshot_frozen(restic, store, common, staging, on_progress)


def repository_id(restic: str) -> str:
    result, output = run_restic(restic, ["cat", "config"], timeout=300)
    identifier = json.loads(output).get("id") if result["exit"] == 0 else None
    if not isinstance(identifier, str) or not re.fullmatch(r"[0-9a-f]{64}", identifier):
        raise ValueError("repository identity is unavailable")
    return identifier


def resolve_snapshot(restic: str, store: Store, requested: str) -> dict:
    args = ["snapshots", "--json", "--tag", store.tag]
    if requested != "latest":
        if not re.fullmatch(r"[0-9a-f]{64}", requested):
            raise ValueError("an exact 64-character snapshot ID is required")
        args.append(requested)
    result, output = run_restic(restic, args, timeout=300)
    if result["exit"] != 0:
        raise ValueError("snapshot inventory is unavailable")
    snapshots = json.loads(output)
    if not isinstance(snapshots, list) or not snapshots:
        raise ValueError("no snapshot exists for this store")
    for snapshot in snapshots:
        if (not re.fullmatch(r"[0-9a-f]{64}", str(snapshot.get("id", "")))
                or store.tag not in snapshot.get("tags", [])):
            raise ValueError("snapshot identity or store tag is invalid")
    if requested != "latest" and (len(snapshots) != 1 or snapshots[0]["id"] != requested):
        raise ValueError("snapshot identity is ambiguous or substituted")
    return max(snapshots, key=lambda row: (row["time"], row["id"]))


def receipt_path(snapshot: str) -> Path:
    if not re.fullmatch(r"[0-9a-f]{64}", snapshot):
        raise ValueError("invalid snapshot identity")
    plain = STATE_DIR / "receipts" / f"{snapshot}.json"
    compressed = plain.with_suffix('.json.gz')
    return compressed if compressed.exists() or compressed.is_symlink() else plain


def staged_tree_bytes(source: Path, patterns: tuple[str, ...]) -> int:
    """Use the actual frozen-tree exclusion contract for disk admission."""
    total = 0
    for directory, dirs, files in os.walk(source, followlinks=False, onerror=lambda error: (_ for _ in ()).throw(error)):
        for name in [*dirs, *files]:
            path = Path(directory) / name
            if evidence.excluded(path.relative_to(source), patterns):
                if name in dirs:
                    dirs.remove(name)
                continue
            if path.is_file() and not path.is_symlink():
                total += path.stat().st_size
    return total


def snapshot_frozen(restic, store, common, staging, on_progress=None) -> dict:
    global _DISK_FDS
    planned = staged_tree_bytes(store.path, store.excludes) if store.kind == "tree" else store.path.stat().st_size
    try:
        with capacity.reservation(staging, planned, owner=f"custody:{store.name}", reserve_bytes=max(capacity.OPERATING_RESERVE, store.reserve_bytes)) as fd:
            previous = _DISK_FDS
            _DISK_FDS = (*previous, fd)
            try:
                return _snapshot_frozen(restic, store, common, staging, on_progress)
            finally:
                _DISK_FDS = previous
    except capacity.InsufficientSpace as error:
        return {"exit": 0, "deferred": str(error)}


def _snapshot_frozen(restic, store, common, staging, on_progress=None) -> dict:
    started = time.time()
    staging.mkdir(parents=True, exist_ok=True, mode=0o700)
    work = Path(tempfile.mkdtemp(prefix=f"{store.name}-", dir=staging))
    payload = work / "payload"
    # These are owned, recomputable staging bytes, not quarantine or source.
    # Retain failed attempts for diagnosis; successful upload receipts carry
    # their exact census into the archive before staging can be retired.
    try:
        source_prefixes = None
        if store.source_proof == "octopus-native-prefixes":
            output = work / 'source-prefixes.json'
            octopus = ROOT / 'axis' / 'soma' / 'octopus'
            process = subprocess.run([
                str(octopus / '.venv' / 'bin' / 'python'), '-B', '-m',
                'packages.ingest.source_reconciliation', '--custody-cutoff-only', str(store.path),
                '--output', str(output),
            ], cwd=octopus, capture_output=True, text=True, timeout=600, pass_fds=child_lock_fds())
            if process.returncode != 0:
                raise ValueError(f'native custody census failed: {process.stderr[-500:]}')
            source_prefixes = json.loads(output.read_text())
        if store.kind == "tree":
            omissions = evidence.freeze_tree(store.path, payload, store.excludes)
        else:
            payload.mkdir(mode=0o700)
            staged = stage_database_copy(store.path, payload, prefix=store.name)
            staged.rename(payload / "database.db")
            omissions = {}
        proof = evidence.manifest(store, payload, started=started, exclusions=omissions, on_progress=on_progress)
        if source_prefixes is not None:
            proof['sourcePrefixes'] = source_prefixes
            proof['sourceCoverage'] = evidence.source_coverage(payload, source_prefixes)
        manifest_path = work / "custody-manifest.json"
        _atomic_json(manifest_path, proof)
        repo = repository_id(restic)
        result, output = run_restic_backup(restic, [
            "backup", str(work), "--tag", store.tag, *common,
        ], on_progress=on_progress)
        result.update(summarize_backup(output))
        if result["exit"] != 0:
            return {**result, "staging": str(work)}
        snapshot = result.get("snapshot")
        if not isinstance(snapshot, str) or not re.fullmatch(r"[0-9a-f]{64}", snapshot):
            raise ValueError("backup exited successfully without an exact snapshot receipt")
        resolved = resolve_snapshot(restic, store, snapshot)
        if str(work) not in resolved.get("paths", []):
            raise ValueError("snapshot receipt names another source path")
        receipt = {"schemaVersion": 1, "snapshot": snapshot, "repositoryId": repo,
                   "store": store.name, "manifestPath": str(manifest_path),
                   "manifestSha256": evidence.sha256(manifest_path), "manifest": proof,
                   "staging": {"path": str(work), "disposition": "disposable-after-upload",
                               "reason": "exact source census and bytes retained in named snapshot"}}
        receipt_target = receipt_store.publish(receipt_path(snapshot), (json.dumps(receipt, indent=2, sort_keys=True) + '\n').encode())
        shutil.rmtree(work)  # Exact mkdtemp-owned tree, never inherited staging.
        return {**result, "receipt": str(receipt_target), "restoreVerified": False}
    except (sqlite3.Error, OSError, RuntimeError, ValueError, subprocess.TimeoutExpired) as error:
        log.error("%s snapshot failed: %s", store.name, error)
        return {"exit": 1, "error": str(error), "staging": str(work)}


def protected_snapshot(entry: dict, repository: str) -> str | None:
    """Only an exact-restore attestation supplies the retention floor."""
    verified = entry.get("lastVerifiedDrill")
    if not isinstance(verified, dict) or verified.get("verified") is not True:
        return None
    identifier = verified.get("snapshot")
    receipt = receipt_store.read(receipt_path(identifier))
    attestation = json.loads(Path(verified["attestation"]).read_text())
    envelope = attestation.get("generated_object", {})
    result = attestation.get('verification', {})
    if (attestation.get("snapshot") != identifier or attestation.get("repositoryId") != repository
            or receipt.get("repositoryId") != repository or envelope.get("result") != "pass"
            or result.get('verified') is not True or result.get('exit') != 0
            or result.get('snapshot') != identifier or result.get('repositoryId') != repository
            or envelope.get("binding") != {
                "artifact_id": receipt["manifest"]["generated_object"]["artifact_id"],
                "sha256": receipt["manifestSha256"],
            }):
        raise ValueError("retention proof identity mismatch")
    if result.get('sourceCoverage', {}).get('complete') is False:
        return None
    return identifier


def retain_verified(restic: str, manifest: Manifest, status: dict) -> dict:
    """Preview normal policy, then remove explicit IDs minus the verified floor."""
    repo = repository_id(restic)
    protected = {}
    for store in manifest.enabled():
        identifier = protected_snapshot(status["stores"][store.name], repo)
        if identifier is None:
            return {"exit": 0, "deferred": f"no exact-restore proof for {store.name}"}
        resolve_snapshot(restic, store, identifier)  # Missing proof target forbids deletion.
        protected[store.name] = identifier
    import stage_retention
    for name, (store_name, identifier) in stage_retention.retention_roots(manifest, repo).items():
        store = next(item for item in manifest.stores if item.name == store_name)
        resolve_snapshot(restic, store, identifier)
        protected[f'history:{name}'] = identifier
    import restore_state
    for name,(store_name,identifier) in restore_state.roots(manifest,repo).items():
        store=next(item for item in manifest.stores if item.name==store_name)
        resolve_snapshot(restic,store,identifier)
        protected[f'restore:{name}']=identifier
    removals = []
    for store in manifest.enabled():
        result, output = run_restic(restic, [
            "forget", "--dry-run", "--json", "--tag", store.tag,
            "--keep-within", manifest.keep_within, "--keep-weekly", manifest.keep_weekly,
            "--group-by", "tags",
        ], timeout=1800)
        if result["exit"] != 0:
            return result
        groups = json.loads(output)
        if not isinstance(groups, list):
            raise ValueError("retention preview is malformed")
        for group in groups:
            for snapshot in group.get("remove", []) or []:
                identifier = snapshot.get("id")
                if not re.fullmatch(r"[0-9a-f]{64}", str(identifier)) or store.tag not in snapshot.get("tags", []):
                    raise ValueError("retention preview contains an invalid target")
                if identifier not in protected.values():
                    removals.append(identifier)
    if not removals:
        return {"exit": 0, "removed": [], "protected": protected}
    result, _ = run_restic(restic, ["forget", *sorted(set(removals))], timeout=1800)
    return {**result, "removed": removals if result["exit"] == 0 else [], "protected": protected}


def reconcile_receipts(restic: str, status: dict) -> dict:
    repo = repository_id(restic)
    result, output = run_restic(restic, ['snapshots', '--json'], timeout=300)
    if result['exit'] != 0:
        raise ValueError('complete snapshot census unavailable; receipt retirement refused')
    protected = set()
    import stage_retention
    protected.update(identifier for _store, identifier in stage_retention.retention_roots(load_manifest(), repo).values())
    import restore_state
    protected.update(identifier for _store,identifier in restore_state.roots(load_manifest(),repo).values())
    for entry in status.get('stores', {}).values():
        for identifier in (entry.get('last_snapshot'), (entry.get('lastVerifiedDrill') or {}).get('snapshot')):
            if identifier:
                protected.add(identifier)
    return receipt_store.retire_absent(STATE_DIR / 'receipts', repo, json.loads(output), protected,
                                      STATE_DIR / 'receipt-retirement.jsonl')


def run(args: argparse.Namespace, manifest_path: Path) -> int:
    now = time.time()
    prior = read_status()
    status: dict = {
        "state": "running",
        "repository": os.environ.get("RESTIC_REPOSITORY"),
        "dry_run": args.dry_run,
        "started": _now(),
        "finished": None,
        "stores": dict(prior.get("stores", {})),
        "drills": prior.get("drills", {}),
        "last_prune_epoch": prior.get("last_prune_epoch"),
        "last_check_epoch": prior.get("last_check_epoch"),
    }
    _atomic_json(STATUS_PATH, status)

    def finish(state: str, **extra) -> int:
        status.update(state=state, finished=_now(), **extra)
        _atomic_json(STATUS_PATH, status)
        return 1 if state == "failed" else 0

    try:
        manifest = load_manifest(manifest_path)
    except ManifestError as err:
        log.error("manifest rejected: %s", err)
        return finish("not-configured", reason=str(err))

    prior_stores = prior.get("stores", {})
    for store in manifest.stores:
        status["stores"][store.name] = {
            **(prior_stores.get(store.name) or {}),
            "kind": store.kind,
            "tag": store.tag,
            "enabled": store.enabled,
            "last_snapshot_epoch": (prior_stores.get(store.name) or {}).get("last_snapshot_epoch"),
        }

    if not args.dry_run:
        _atomic_json(STATUS_PATH, status)  # Preserve prior proofs before any lengthy maintenance.
        status['receiptEncoding'] = receipt_store.compact(
            STATE_DIR / 'receipts', STATE_DIR / 'receipt-compaction.jsonl',
        )
        status['stagingHistory'] = archive_pending_staging(manifest)
        _atomic_json(STATUS_PATH, status)

    reason = metered_reason()
    if reason is not None:
        log.warning("deferred: %s", reason)
        return finish("deferred-metered", reason=reason)

    restic = find_restic()
    if restic is None:
        return finish("not-configured", reason="restic not installed")
    if not status["repository"]:
        return finish("not-configured", reason="RESTIC_REPOSITORY is unset")

    present = repository_has_snapshots(restic)
    if present is None:
        return finish("not-configured", reason="restic repository unreadable (not initialized?)")
    if not present and not (args.go or GO_MARKER.exists()):
        log.warning("awaiting go: first snapshot is a bulk upload; create %s", GO_MARKER)
        return finish("awaiting-go", reason=f"first bulk snapshot needs {GO_MARKER} or --go")

    only = set(args.only) if args.only else None
    unknown = (only or set()) - {s.name for s in manifest.stores}
    if unknown:
        return finish("not-configured", reason=f"unknown store(s): {sorted(unknown)}")

    # A name or age is not proof of abandonment. Earlier versions left no
    # ownership receipt, so inherited staging is retained for reconciliation.
    inherited = sorted(p.name for p in STAGING_DIR.iterdir()) if STAGING_DIR.exists() else []
    if inherited:
        status["staging_needs_reconciliation"] = inherited

    failed = False
    deferred_stores = []
    common = ["--json"] + (["--dry-run"] if args.dry_run else [])
    import restore_state
    pending_restores = {}
    if not args.dry_run:
        for store in manifest.enabled(only):
            entry=status['stores'][store.name]
            record=restore_state.pending(store)
            legacy=entry.get('verification') or {}
            if record is None and legacy.get('target') and Path(legacy['target']).exists() and not legacy.get('disposableRestoreRemoved'):
                if not legacy.get('snapshot') or legacy.get('exit') is None:
                    raise ValueError('unfinished legacy verification lacks a pinned source; no new restore allocated')
                record=restore_state.adopt_legacy(store,legacy,receipt_store.read(receipt_path(legacy['snapshot'])))
            if record is not None:
                pending_restores[store.name]=record
    for store in manifest.enabled(only):
        entry = status["stores"][store.name]
        if getattr(args,'verify_only',False) or store.name in pending_restores:
            entry['phase']={'skipped':'complete pending verification before collecting another generation'}
            continue
        if any(name.startswith(store.name + '-') for name in status.get('stagingHistory', {}).get('remaining', [])):
            entry['phase'] = {'deferred': 'prior failed stage still requires verified local archival'}
            deferred_stores.append(store.name)
            _atomic_json(STATUS_PATH, status)
            continue
        if store.kind == "sqlite" and args.skip_sqlite:
            entry["phase"] = {"skipped": "--skip-sqlite"}
            continue
        if not snapshot_due(store, entry, now):
            entry["phase"] = {"skipped": "not due"}
            continue

        def on_progress(progress: dict, _entry: dict = entry) -> None:
            _entry["progress"] = progress
            _atomic_json(STATUS_PATH, status)

        entry["phase"] = {"running": True, "started": _now()}
        entry.pop('progress', None)  # Prior upload progress is not this snapshot's progress.
        _atomic_json(STATUS_PATH, status)
        if store.kind == "tree":
            result = snapshot_tree(restic, store, common, on_progress)
        else:
            result = snapshot_sqlite(restic, store, common, STAGING_DIR, on_progress)
        entry["phase"] = result
        if result.get("exit") == 0 and not result.get("deferred") and not args.dry_run:
            entry["last_snapshot_epoch"] = now
            entry["last_snapshot"] = result.get("snapshot")
        if result.get("deferred"):
            deferred_stores.append(store.name)
        failed = failed or result.get("exit") != 0
        _atomic_json(STATUS_PATH, status)

    if not args.dry_run:
        # A killed backup — including one this job killed for stalling — leaves
        # its lock behind; restic's plain `unlock` removes only stale locks, so
        # retention never fails on our own debris and never touches a live one.
        result, _ = run_restic(restic, ["unlock"], timeout=300)
        status["unlock"] = result
        failed = failed or result["exit"] != 0

        import restore_state
        import stage_retention
        for store in manifest.enabled(only):
            entry = status["stores"][store.name]
            previous = entry.get("lastVerifiedDrill") or {}
            record=pending_restores.get(store.name)
            if (entry.get("last_snapshot") and not failed
                    and (record is not None or due(previous, "verifiedAt", CHECK_INTERVAL_SECONDS, now)
                         or stage_retention.needs_restore(restic,store,entry))):
                target = Path(record['target']) if record else Path(tempfile.gettempdir()) / f"custody-drill-{store.name}-{uuid.uuid4().hex}"
                requested=record['snapshot'] if record else entry['last_snapshot']
                entry["verification"] = {"state": "running", "target": str(target)}
                _atomic_json(STATUS_PATH, status)
                try:
                    report = perform_drill(restic, store, requested, target, resume=record is not None,intent='scheduled-disposable',
                        on_progress=lambda update: (entry.update(progress=update),_atomic_json(STATUS_PATH,status)))
                except (OSError, ValueError, sqlite3.Error, subprocess.TimeoutExpired) as error:
                    report = {"exit": 1, "verified": False, "error": str(error), "target": str(target)}
                entry["verification"] = report
                if report.get("verified"):
                    completed=restore_state.load(target)
                    entry["lastVerifiedDrill"] = {**report, "verifiedAt": completed['completedAt']}
                    _atomic_json(STATUS_PATH,status)  # Admit the durable proof before retiring its cache.
                    # Exact restore proved; this owned duplicate is reproducible
                    # from the pinned snapshot and is not the retained evidence.
                    restore_state.retire(store,report)
                    entry["verification"]["disposableRestoreRemoved"] = True
                    entry.pop('progress',None)
                if report.get('deferred'):
                    deferred_stores.append(store.name)
                failed = failed or report.get("exit") != 0
                _atomic_json(STATUS_PATH, status)

        try:
            if not failed:
                import stage_retention
                status['historyRetention'] = stage_retention.reconcile(restic, manifest, status)
                _atomic_json(STATUS_PATH, status)
            result = ({"exit": 0, "deferred": "a backup or restore failed"} if failed
                      else retain_verified(restic, manifest, status))
        except (OSError, ValueError, KeyError, TypeError, subprocess.TimeoutExpired) as error:
            result = {'exit': 1, 'error': f'retention proof unavailable: {error}'}
        status["retention"] = result
        failed = failed or result["exit"] != 0
        if not failed and not result.get('deferred'):
            try:
                status['receiptRetention'] = reconcile_receipts(restic, status)
            except (OSError, ValueError, KeyError, TypeError, subprocess.TimeoutExpired) as error:
                status['receiptRetention'] = {'exit': 1, 'error': str(error)}
                failed = True

        if not failed and not result.get("deferred") and due(status, "last_prune_epoch", PRUNE_INTERVAL_SECONDS, now):
            result, _ = run_restic(restic, ["prune"], timeout=4 * 3600)
            status["prune"] = result
            if result["exit"] == 0:
                status["last_prune_epoch"] = now
            failed = failed or result["exit"] != 0

        if not failed and due(status, "last_check_epoch", CHECK_INTERVAL_SECONDS, now):
            result, _ = run_restic(restic, ["check", f"--read-data-subset={CHECK_SUBSET}"], timeout=4 * 3600)
            status["check"] = result
            if result["exit"] == 0:
                status["last_check_epoch"] = now
            failed = failed or result["exit"] != 0

    return finish("failed" if failed else "deferred-staging" if deferred_stores else "ok",
                  deferredStores=deferred_stores)


def archive_pending_staging(manifest: Manifest) -> dict:
    """Encode prior failed stages before another run can accumulate duplicates."""
    if not STAGING_DIR.exists():
        return {'archived': [], 'remaining': []}
    candidates = [path for path in STAGING_DIR.iterdir() if path.is_dir() and not path.is_symlink()
                  and (path / 'payload').is_dir()
                  and any(path.name.startswith(store.name + '-') for store in manifest.stores)]
    if not candidates:
        return {'archived': [], 'remaining': [p.name for p in STAGING_DIR.iterdir()]}
    import staging_archive
    restic = find_restic()
    if not restic:
        return {'archived': [], 'remaining': [p.name for p in candidates], 'deferred': 'local Restic unavailable'}
    repository = STATE_DIR / 'stage-history-restic'
    if not (repository / 'config').exists():
        result, _ = run_restic(restic, ['-r', str(repository), 'init'])
        if result['exit'] != 0:
            return {'archived': [], 'remaining': [p.name for p in candidates], 'deferred': 'local history repository unavailable'}
    archived, remaining = [], []
    for path in sorted(candidates):
        try:
            result = staging_archive.archive_stage(restic, path, repository, STATE_DIR / 'stage-history-records')
            (archived if result.get('phase') == 'complete' else remaining).append(path.name)
        except (OSError, ValueError, sqlite3.Error, subprocess.TimeoutExpired) as error:
            log.warning('failed stage retained for reconciliation: %s: %s', path.name, error)
            remaining.append(path.name)
    return {'archived': archived, 'remaining': remaining}


def verify_restored(store: Store, target: Path, receipt: dict | None = None, *, on_progress=None) -> dict:
    """Compare against pre-upload bytes, never just non-emptiness or valid SQLite."""
    if receipt is None:
        return {"verified": False, "error": "legacy snapshot has no frozen byte manifest"}
    if receipt.get("store") != store.name:
        raise ValueError("restore receipt belongs to another store")
    if target.is_symlink():
        raise ValueError("restored proof path escapes target")
    target = target.resolve()
    proof = receipt["manifest"]
    restored_manifest = target / Path(receipt["manifestPath"]).relative_to('/')
    payload = target / Path(proof["payload"]).relative_to('/')
    if not restored_manifest.resolve().is_relative_to(target) or not payload.resolve().is_relative_to(target):
        raise ValueError("restored proof path escapes target")
    if restored_manifest.is_symlink() or evidence.sha256(restored_manifest) != receipt["manifestSha256"]:
        raise ValueError("restored byte manifest differs from the upload receipt")
    if json.loads(restored_manifest.read_text()) != proof:
        raise ValueError("receipt manifest was substituted")
    return evidence.verify(payload, proof,on_progress=on_progress)


def perform_drill(restic: str, store: Store, requested: str, target: Path, *, resume: bool = False,
                  intent: str = 'manual-inspection', on_progress=None) -> dict:
    """Resolve latest once; every subsequent operation names its immutable ID."""
    if target.is_symlink() or (target.exists() and not resume):
        raise ValueError("restore target must be new and outside the working repository")
    # Resolve parent aliases before both admission and containment checks. On
    # macOS /var names /private/var; comparing resolved children to that spelling
    # rejects legitimate scheduled restores and misses aliased workspace paths.
    target = target.resolve()
    if target == ROOT or ROOT in target.parents:
        raise ValueError("restore target must be new and outside the working repository")
    import restore_state
    if resume:
        existing=restore_state.load(target)
        if requested not in ('latest',existing['snapshot']):
            raise ValueError('restore resume cannot substitute another snapshot')
        receipt=receipt_store.read(receipt_path(existing['snapshot']))
        if any(existing.get(key)!=value for key,value in restore_state.binding(store,target,receipt,intent=intent).items()):
            raise ValueError('restore resume binding differs')
        if existing['phase']=='complete':
            report=existing['report']
            if protected_snapshot({'lastVerifiedDrill':report},receipt['repositoryId'])!=receipt['snapshot']:
                raise ValueError('completed restore proof differs')
            return report
        requested=existing['snapshot']
    reason = metered_reason()
    if reason:
        return {"exit": 0, "verified": False, "deferred": reason}
    snapshot = resolve_snapshot(restic, store, requested)
    identifier = snapshot["id"]
    path = receipt_path(identifier)
    if not path.exists():
        return {"exit": 1, "verified": False, "snapshot": identifier,
                "error": "legacy snapshot has no frozen byte manifest; cannot certify exact restoration"}
    receipt = receipt_store.read(path)
    if receipt.get("snapshot") != identifier or receipt.get("repositoryId") != repository_id(restic):
        raise ValueError("restore receipt or repository identity was substituted")
    planned = restore_state.remaining_bytes(target,receipt) if resume and target.exists() else receipt['manifest']['totalBytes']+1024**2
    need = planned + max(store.reserve_bytes, 10 * 1024**3)
    parent = target.parent
    if not parent.is_dir():
        raise ValueError("restore target parent must already exist")
    free = shutil.disk_usage(parent).free
    if free < need:
        return {"exit": 0, "verified": False, "deferred": "insufficient restore reserve",
                "freeBytes": free, "requiredBytes": need, "snapshot": identifier}
    global _DISK_FDS
    try:
        with capacity.reservation(parent, planned, owner=f'custody-restore:{store.name}', reserve_bytes=max(store.reserve_bytes, capacity.OPERATING_RESERVE)) as fd:
            previous = _DISK_FDS
            _DISK_FDS = (*previous, fd)
            try:
                return _restore_and_verify(restic, store, identifier, target, receipt, resume=resume, intent=intent, on_progress=on_progress)
            finally:
                _DISK_FDS = previous
    except capacity.InsufficientSpace as error:
        return {'exit': 0, 'verified': False, 'deferred': str(error), 'snapshot': identifier}


def _restore_and_verify(restic: str, store: Store, identifier: str, target: Path, receipt: dict, *, resume=False, intent='manual-inspection', on_progress=None) -> dict:
    import restore_state
    record=restore_state.begin(store,target,receipt,resume=resume,intent=intent,restic=restic)
    def progress(update):
        restore_state.checkpoint(record,'restoring',progress=update)
        if on_progress:
            on_progress(update)
    try:
        result, _ = run_restic_backup(restic, ["restore", identifier, "--target", str(target), '--overwrite','always','--json'],
                                      timeout=6 * 3600,on_progress=progress)
    except BaseException as error:
        restore_state.checkpoint(record,'failed',reason=repr(error))
        raise
    report = {"when": _now(), "snapshot": identifier, "repositoryId": receipt["repositoryId"],
              "target": str(target), **result}
    if result["exit"] != 0:
        restore_state.checkpoint(record,'failed',report=report)
        return report
    restore_state.checkpoint(record,'verifying',nativeResult=report)
    def hashing(update):
        restore_state.checkpoint(record,'verifying',progress=update)
        if on_progress:
            on_progress(update)
    try:
        restore_state.check_tree(target,receipt,complete=True)
        report.update(verify_restored(store, target, receipt,on_progress=hashing))
    except BaseException as error:
        restore_state.checkpoint(record,'failed',reason=repr(error))
        raise
    proof = receipt["manifest"]
    attestation = {
        "schemaVersion": 1, "snapshot": identifier, "repositoryId": receipt["repositoryId"],
        "store": store.name, "verification": report,
        "producerSha256": LOADED_SOURCE_SHA256,
        "validatorSha256": evidence.LOADED_SOURCE_SHA256,
        "generated_object": {
            "contract_version": 1, "role": "attestation", "kind": "custody.restore-attestation",
            "schema": {"name": "custody.restore-attestation", "version": 1},
            "artifact_id": f"artifact:{uuid.uuid4()}",
            "generated_at": time.strftime('%Y%m%dT%H%M%S', time.gmtime()),
            "subject": proof['generated_object']['artifact_id'],
            "producer": {"name": "custody-drill", "version": "1.0.0"},
            "binding": {"artifact_id": proof["generated_object"]["artifact_id"], "sha256": receipt["manifestSha256"]},
            "validator": {"name": "custody-exact-restore", "version": "1.0.0"},
            "result": "pass",
        },
    }
    output = STATE_DIR / "attestations" / f"{identifier}-{uuid.uuid4().hex}.json"
    _atomic_json(output, attestation)
    report={**report,"attestation":str(output)}
    restore_state.checkpoint(record,'complete',report=report)
    return report


def drill(args: argparse.Namespace, manifest_path: Path) -> int:
    status = read_status()  # Corrupt evidence blocks work before any transfer.
    manifest = load_manifest(manifest_path)
    store = next((s for s in manifest.stores if s.name == args.store), None)
    if store is None:
        log.error("unknown store %r", args.store)
        return 2
    target = Path(args.target) if args.target else Path(tempfile.gettempdir()) / (
        f"custody-drill-{store.name}-{datetime.now(timezone.utc):%Y%m%dT%H%M%S}-{uuid.uuid4().hex}"
    )
    if getattr(args,'resume',False) and not args.target:
        log.error('--resume requires the exact --target of the retained inspection cache')
        return 2
    if target.is_symlink() or (target.exists() and not getattr(args,'resume',False)):
        log.error("restore target already exists: %s", target)
        return 2
    target = target.resolve()
    if ROOT in target.parents or target == ROOT:
        log.error("drill target %s is inside the repository tree; restore elsewhere", target)
        return 2
    restic = find_restic()
    if restic is None or not os.environ.get("RESTIC_REPOSITORY"):
        log.error("restic or RESTIC_REPOSITORY unavailable")
        return 2
    try:
        report = perform_drill(restic, store, args.snapshot, target,resume=getattr(args,'resume',False))
    except (OSError, ValueError, sqlite3.Error, subprocess.TimeoutExpired) as error:
        report = {"exit": 1, "verified": False, "target": str(target), "error": str(error)}
    status.setdefault("drills", {})[store.name] = report
    if report.get('verified'):
        entry = status.setdefault('stores', {}).setdefault(store.name, {})
        import restore_state
        entry['lastVerifiedDrill'] = {**report, 'verifiedAt': restore_state.load(target)['completedAt']}
    _atomic_json(STATUS_PATH, status)
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report.get("verified") or report.get("deferred") else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="custody", description=__doc__.splitlines()[0])
    parser.add_argument("--manifest", type=Path, default=None, help=f"stores manifest (default {MANIFEST_PATH})")
    parser.add_argument("--log", type=Path, default=None, help="log file (default stderr; the plist sets state/custody.log)")
    sub = parser.add_subparsers(dest="command")

    run_p = sub.add_parser("run", help="snapshot every due store, then apply retention")
    run_p.add_argument("--go", action="store_true", help="authorize the first (bulk) snapshot without the marker file")
    run_p.add_argument("--dry-run", action="store_true", help="let restic report without writing")
    run_p.add_argument("--skip-sqlite", action="store_true", help="tree stores only")
    run_p.add_argument("--only", action="append", metavar="STORE", help="limit to the named store(s)")
    run_p.add_argument('--verify-only',action='store_true',help='complete existing verification work without collecting another generation')

    sub.add_parser("status", help="print state/status.json")
    sub.add_parser("stores", help="list the registered stores")
    compact_p = sub.add_parser('compact-receipts', help='losslessly encode legacy receipts; no network access')
    compact_p.add_argument('--journal', type=Path, default=None)
    sub.add_parser('reconcile-receipts', help='retire only receipts for absent remote snapshots, preserving compact history')
    history_p = sub.add_parser('reconcile-history', help='retire exact duplicate failed-stage encodings behind independently restored remote roots')
    history_p.add_argument('--stage', action='append', default=None, help='exact historical unit; default checks all units')

    drill_p = sub.add_parser("drill", help="restore a store outside the repository and verify it")
    drill_p.add_argument("store")
    drill_p.add_argument("--snapshot", default="latest")
    drill_p.add_argument("--target", default=None, help="restore directory (default: a fresh temp dir)")
    drill_p.add_argument('--resume',action='store_true',help='resume the exact retained --target against its original snapshot')
    return parser


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    if not any(a in ("run", "status", "stores", "drill", "compact-receipts", "reconcile-receipts", "reconcile-history") for a in argv):
        argv = ["run", *argv]
    args = build_parser().parse_args(argv)
    manifest_path = args.manifest or MANIFEST_PATH
    configure_logging(args.log)

    if args.command == "status":
        try:
            print(json.dumps(read_status(), indent=2, sort_keys=True))
            return 0
        except (OSError, ValueError) as error:
            print(json.dumps({'state': 'failed', 'error': f'status-unavailable: {error}'}))
            return 1
    if args.command == "stores":
        manifest = load_manifest(manifest_path)
        for store in manifest.stores:
            flag = "" if store.enabled else " (disabled)"
            print(f"{store.name:14} {store.kind:6} {store.tag:14} {store.path.relative_to(ROOT)}{flag}")
        return 0
    try:
        with exclusive_run():
            if args.command == 'reconcile-history':
                reason = metered_reason()
                if reason:
                    print(json.dumps({'deferred':reason}))
                    return 0
                restic = find_restic()
                if not restic or not os.environ.get('RESTIC_REPOSITORY'):
                    raise ValueError('Restic repository unavailable')
                import stage_retention
                result = stage_retention.reconcile(restic, load_manifest(manifest_path), read_status(), args.stage,
                    on_progress=lambda update: print(json.dumps(update),flush=True))
                print(json.dumps(result),flush=True)
                return 0
            if args.command == 'reconcile-receipts':
                reason = metered_reason()
                if reason:
                    print(json.dumps({'deferred': reason}))
                    return 0
                restic = find_restic()
                if not restic or not os.environ.get('RESTIC_REPOSITORY'):
                    raise ValueError('Restic repository unavailable')
                print(json.dumps(reconcile_receipts(restic, read_status())))
                return 0
            if args.command == 'compact-receipts':
                result = receipt_store.compact(STATE_DIR / 'receipts', args.journal or STATE_DIR / 'receipt-compaction.jsonl',
                    on_result=lambda result: print(json.dumps({'converted': result['source'], 'beforeBytes': result['beforeBytes'], 'afterBytes': result['afterBytes']}), flush=True))
                print(json.dumps(result), flush=True)
                return 0
            if args.command == "drill":
                return drill(args, manifest_path)
            return run(args, manifest_path)
    except BlockingIOError:
        # Do not overwrite the active owner's status with a competing run.
        log.info("deferred: another custody operation is still active")
        return 0
    except (OSError, ValueError, sqlite3.Error, subprocess.TimeoutExpired) as error:
        log.error('custody failed; existing evidence retained: %s', error)
        return 1


if __name__ == "__main__":
    sys.exit(main())
