"""SQLite-consistent, inventory-bound Lattice snapshots and off-path restores."""

from __future__ import annotations

import ctypes
import errno
import fcntl
import gzip
import hashlib
import os
import resource
import shutil
import sqlite3
import stat
import sys
import tempfile
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterable, Iterator

from .canonical import canonical_bytes, generated_object, sha256_bytes, stamp, strict_json_loads, validate_generated_object_envelope
from .durability import sync_checkpoint as _sync_checkpoint
from .durability import sync_directory as _sync_directory
from .durability import sync_file as _sync_file
from .durability import sync_tree_directories as _sync_tree_directories
from .durability import sync_volume as _sync_volume
from .run_journal import DURABLE_RUNS_DIRECTORY, journal_capture_guard
from .snapshot_index import DEFAULT_LIMITS, InventoryLimits, SnapshotIndex, SnapshotResourceRefusal, checked_item, read_bounded_document, check_resources, current_resources, resource_file, job_connect


SNAPSHOT_MANIFEST = "snapshot.json"
SNAPSHOT_INVENTORY = "inventory.jsonl"
SNAPSHOT_DATABASE = "lattice.sqlite3"
COMPRESSED_SNAPSHOT_DATABASE = "lattice.sqlite3.gz"
SNAPSHOT_CONTENT_ROOTS = ("acceptance", "blobs", "model-runs", DURABLE_RUNS_DIRECTORY)
SNAPSHOT_CONTENT_FILES = (SNAPSHOT_DATABASE, "operator-token")


def _sha256_file(path: Path) -> tuple[str, int]:
    check_resources()
    before = path.stat()
    digest = hashlib.sha256()
    byte_count = 0
    with path.open("rb") as handle:
        while chunk := handle.read(1024 * 1024):
            check_resources()
            digest.update(chunk)
            byte_count += len(chunk)
    check_resources()
    after = path.stat()
    if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns) != (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns) or byte_count != after.st_size:
        raise OSError(f"snapshot source changed while hashing: {path}")
    return digest.hexdigest(), byte_count


def _try_clone_regular(source: Path, destination: Path) -> bool:
    """Use APFS copy-on-write when available, with ordinary copy as fallback."""

    if sys.platform != "darwin":
        return False
    clonefile = ctypes.CDLL(None, use_errno=True).clonefile
    clonefile.argtypes = (ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint32)
    clonefile.restype = ctypes.c_int
    if clonefile(os.fsencode(source), os.fsencode(destination), 0) == 0:
        return True
    error = ctypes.get_errno()
    if error in {errno.EACCES, errno.EPERM, errno.EXDEV, errno.EINVAL, errno.ENOTSUP, errno.ENOSYS}:
        return False
    raise OSError(error, os.strerror(error), destination)


def _copy_regular(source: Path, destination: Path, *, durable: bool = True, prove_bytes: bool = True) -> None:
    """Place one regular file's exact bytes.

    By default both sides are hashed here, which is the complete proof restore,
    rebuild, and compression callers rely on. Snapshot capture passes
    prove_bytes=False because it already hashed the source once under the write
    guard and proves the staged bytes against that digest in the inventory pass,
    after the guard releases. The stat comparison below is only a change
    detector; it is never treated as byte identity.
    """

    if source.is_symlink():
        raise OSError(f"snapshot source is a symlink: {source}")
    source = source.resolve(strict=True)
    if not source.is_file():
        raise OSError(f"snapshot source is not a regular non-symlink file: {source}")
    before = source.stat()
    destination.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    cloned = _try_clone_regular(source, destination)
    if not cloned:
        with source.open("rb") as input_handle, destination.open("xb") as output_handle:
            while chunk := input_handle.read(1024 * 1024):
                check_resources()
                output_handle.write(chunk)
            output_handle.flush()
            if durable:
                _sync_file(output_handle.fileno())
    os.chmod(destination, 0o600)
    if cloned and durable:
        with destination.open("rb") as output_handle:
            _sync_file(output_handle.fileno())
    after = source.stat()
    if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns) != (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns):
        raise OSError(f"snapshot source changed while copying: {source}")
    if not prove_bytes:
        return
    source_sha, source_size = _sha256_file(source)
    destination_sha, destination_size = _sha256_file(destination)
    if (source_sha, source_size) != (destination_sha, destination_size):
        raise OSError(f"snapshot copy changed bytes: {source}")


def copy_exact_tree(source: Path, destination: Path, *, capture=None, deferred_blobs=None) -> None:
    if source.is_symlink():
        raise OSError(f"snapshot source directory is a symlink: {source}")
    destination.mkdir(parents=True, exist_ok=capture is not None, mode=0o700)
    with SnapshotIndex() as index:
        for relative_name, kind in index.walk(source, ordered=True):
            relative = Path(relative_name)
            child = source / relative
            target = destination / relative
            if kind == "directory":
                target.mkdir(parents=True, exist_ok=True, mode=0o700)
            elif (deferred_blobs is not None and len(relative.parts) == 2
                    and len(child.name) == 64 and all(c in "0123456789abcdef" for c in child.name)
                    and relative.parts[0] == child.name[:2]):
                deferred_blobs.execute('INSERT INTO deferred VALUES(?,?)', (str(child),str(target)))
            elif capture is None:
                _copy_regular(child, target)
            else:
                capture.copy(child, target)


class _CaptureProgress:
    """Recoverable unpublished copies; a checkpoint amortizes drive-cache flushes."""

    def __init__(self, staging: Path, source: Path, *, work=None):
        self.staging = staging
        self.path = staging.with_name(staging.name + ".progress.json")
        if self.path.exists():
            previous = strict_json_loads(self.path.read_bytes())
            history = staging.with_name(staging.name + ".attempts.jsonl")
            with history.open("ab") as handle:
                os.chmod(history, 0o600)
                handle.write(canonical_bytes(previous) + b"\n")
                handle.flush()
                _sync_file(handle.fileno())
        self.started = time.monotonic()
        self.last_checkpoint = self.started
        self.directories: set[Path] = {staging, staging.parent}
        # The operation-local index is rebuilt on each attempt, never trusted
        # as recovery evidence. Compatibility helpers may supply no index.
        self.work = work
        self.source_hashes: dict[str, tuple[str, int]] = {}
        if work is not None:
            work.execute('CREATE TABLE source_hashes(path TEXT PRIMARY KEY,sha TEXT,size INTEGER)')
            work.execute('CREATE TABLE deferred(source TEXT PRIMARY KEY,target TEXT)')
        self.volume_sync = _sync_volume(staging)
        self.state = {"source_data_root": str(source), "staging": str(staging), "pid": os.getpid(),
                      "started_at": stamp(), "phase": "capturing", "completed_files": 0,
                      "reused_files": 0, "completed_bytes": 0, "active": None,
                      "producer_sha256": sha256_bytes(Path(__file__).read_bytes() + Path(__file__).with_name("durability.py").read_bytes()),
                      "synchronization": "volume-fullsync-wait" if self.volume_sync else "file-fsync-grouped-fullsync"}
        self.checkpoint()

    def checkpoint(self, **changes):
        self.state.update(changes, updated_at=stamp(), elapsed_seconds=time.monotonic() - self.started)
        elapsed = self.state["elapsed_seconds"]
        rate = self.state["completed_files"] / elapsed if elapsed > 0 else 0
        total = self.state.get("total_files")
        remaining = max(0, total - self.state["completed_files"]) if total is not None else None
        self.state.update(remaining_files=remaining, files_per_second=rate,
                          estimated_copy_seconds_remaining=remaining / rate if remaining is not None and rate else None,
                          eta_basis="current attempt's copy/revalidation rate; excludes final verification",
                          cpu_seconds=time.process_time(), peak_rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                          peak_rss_unit="bytes" if sys.platform == "darwin" else "KiB",
                          free_disk_bytes=shutil.disk_usage(self.path.parent).free)
        if self.volume_sync:
            if not _sync_volume(self.path.parent):
                raise OSError("volume synchronization became unavailable during capture")
        else:
            for path in sorted(self.directories, key=lambda p: len(p.parts), reverse=True):
                _sync_directory(path)
        self.directories.clear()
        temporary = self.path.with_suffix(".tmp")
        with temporary.open("wb") as handle:
            os.chmod(temporary, 0o600)
            handle.write(canonical_bytes(self.state))
            handle.flush()
            # The native volume barrier or fallback file+directory fsyncs
            # precede publishing this checkpoint. F_FULLFSYNC flushes buffered drive data:
            # https://developer.apple.com/library/archive/documentation/System/Conceptual/ManPages_iPhoneOS/man2/fcntl.2.html
            _sync_file(handle.fileno())
        os.replace(temporary, self.path)
        _sync_directory(self.path.parent)
        self.last_checkpoint = time.monotonic()

    def copy(self, source: Path, target: Path, *, expected_sha: str | None = None):
        relative = source.relative_to(Path(self.state["source_data_root"])).as_posix()
        self.state["active"] = relative
        if source.is_symlink():
            raise OSError(f"snapshot source is a symlink: {source}")
        if target.is_symlink():
            raise OSError(f"snapshot destination is a symlink: {target}")
        # Exactly one source hash per file while writers are excluded. The staged
        # bytes are proven equal to this digest by prove_staged() after the guard
        # releases, so clonefile semantics, size, and mtime are never the proof.
        identity = _sha256_file(source)
        if expected_sha is not None and identity[0] != expected_sha:
            raise OSError(f"content-addressed snapshot blob changed: {source}")
        # A retained unit from an interrupted attempt is reused only when its
        # bytes equal this generation's source; that costs one target hash on
        # resume and none on a fresh capture.
        reused = target.is_file() and _sha256_file(target) == identity
        if not reused:
            # Unpublished partial bytes are reproducible from the guarded source.
            # A killed copy is repaired by exact comparison on the next attempt.
            target.unlink(missing_ok=True)
            _copy_regular(source, target, durable=False, prove_bytes=False)
        if self.work is None:
            self.source_hashes[relative] = identity
        else:
            self.work.execute('INSERT INTO source_hashes VALUES(?,?,?)', (relative,*identity))
        os.chmod(target, 0o600)
        if not self.volume_sync:
            with target.open("rb") as handle:
                os.fsync(handle.fileno())
        parent = target.parent
        while parent != self.staging.parent:
            self.directories.add(parent)
            parent = parent.parent
        self.state["completed_files"] += 1
        self.state["reused_files"] += int(reused)
        self.state["completed_bytes"] += target.stat().st_size
        if self.state["completed_files"] % 64 == 0 or time.monotonic() - self.last_checkpoint >= 1:
            self.checkpoint()

    def prove_staged(self, inventory: Iterable[dict[str, Any]]) -> None:
        """Every captured file's staged bytes must equal the source digest taken under the guard.

        The inventory pass already hashes each staged file outside the lock; this
        comparison turns that pass into the byte proof the copy step no longer
        performs. Missing, tampered, or torn staged files all fail here.
        """

        for _item in self.iter_proven(inventory):
            pass

    def iter_proven(self, inventory):
        proven = 0
        work = getattr(self, 'work', None)
        for item in inventory:
            identity = (work.execute('SELECT sha,size FROM source_hashes WHERE path=?', (item['path'],)).fetchone()
                        if work is not None else self.source_hashes.get(item['path']))
            if identity is not None:
                if (item["sha256"], item["byte_count"]) != identity:
                    raise OSError(f"snapshot staged bytes disagree with the locked source: {item['path']}")
                proven += 1
            yield item
        # Inventory rows come from unique filesystem paths. Avoid building a
        # second archive-sized mapping merely to prove membership.
        expected = work.execute('SELECT count(*) FROM source_hashes').fetchone()[0] if work is not None else len(self.source_hashes)
        if proven != expected:
            raise OSError("snapshot staged bytes disagree with the locked source: missing file")


def iter_snapshot_files(root: Path, *, limits: InventoryLimits = DEFAULT_LIMITS, ordered: bool = False) -> Iterator[Path]:
    """Bounded retained-tree census; rejects symlinks and special objects."""
    metadata = {SNAPSHOT_MANIFEST, SNAPSHOT_INVENTORY}
    with SnapshotIndex(limits=limits) as index:
        for relative, kind in index.walk(root, ordered=ordered):
            if kind == "file" and relative not in metadata:
                yield root / relative


def iter_inventory(root: Path, *, limits: InventoryLimits = DEFAULT_LIMITS) -> Iterator[dict[str, Any]]:
    """Hash retained files in legacy order using a disk-backed sort."""
    for path in iter_snapshot_files(root, limits=limits, ordered=True):
        digest, byte_count = _sha256_file(path)
        yield {"path": path.relative_to(root).as_posix(), "sha256": digest, "byte_count": byte_count, "mode": stat.S_IMODE(path.stat().st_mode)}


def _write_inventory(root: Path, items: Iterable[dict[str, Any]], *, limits: InventoryLimits = DEFAULT_LIMITS) -> dict[str, Any]:
    """Write canonical bounded rows; accepts a streaming producer."""
    path = root / SNAPSHOT_INVENTORY
    digest = hashlib.sha256()
    byte_count = 0
    item_count = 0
    with resource_file(path), path.open("xb") as handle:
        os.chmod(path, 0o600)
        for item in items:
            check_resources()
            checked_item(item, limits)
            row = canonical_bytes(item) + b"\n"
            if len(row) > limits.row_bytes:
                raise SnapshotResourceRefusal("snapshot inventory row exceeds byte limit")
            handle.write(row)
            digest.update(row)
            byte_count += len(row)
            item_count += 1
        handle.flush()
        _sync_file(handle.fileno())
    return {"path": SNAPSHOT_INVENTORY, "encoding": "canonical-jsonl-v1", "sha256": digest.hexdigest(), "byte_count": byte_count, "item_count": item_count}


def iter_snapshot_inventory(snapshot_root: Path, manifest: dict[str, Any] | None = None, *, limits: InventoryLimits = DEFAULT_LIMITS) -> Iterator[dict[str, Any]]:
    """Stream validated unique rows; exhaust before trusting stream descriptors.

    Backup/1–3 retain their inline-array format and bounded document admission.
    Duplicate detection uses disposable disk state, never a Python path set.
    """
    with SnapshotIndex(limits=limits) as index:
        for item in _iter_inventory_rows(snapshot_root, manifest, limits=limits):
            index.add("declared", item)
            yield item


def _iter_inventory_rows(snapshot_root: Path, manifest: dict[str, Any] | None = None, *, limits: InventoryLimits = DEFAULT_LIMITS) -> Iterator[dict[str, Any]]:
    """Iterate Backup/1–4 rows with bounded reads and exact stream checks.

    Exhaust the iterator before trusting its descriptor hash/count. Legacy
    Backup/1–3 arrays are already materialized by their manifest format and are
    subject to the document byte limit when loaded here.
    """
    if manifest is None:
        manifest = strict_json_loads(read_bounded_document(snapshot_root / SNAPSHOT_MANIFEST, limits))
    if not isinstance(manifest, dict):
        raise OSError("Lattice snapshot manifest is malformed")
    if manifest.get("contract_version") not in {"LatticeBackup/1.0", "LatticeBackup/2.0", "LatticeBackup/3.0", "LatticeBackup/4.0", "LatticeBackup/5.0"}:
        raise OSError("Lattice snapshot inventory uses an unsupported backup format")
    value = manifest.get("inventory")
    if manifest.get("contract_version") not in {"LatticeBackup/4.0", "LatticeBackup/5.0"}:
        if not isinstance(value, list) or not value:
            raise OSError("Lattice snapshot inventory is missing")
        for item in value:
            yield checked_item(item, limits)
        return
    required = {"path", "encoding", "sha256", "byte_count", "item_count"}
    if (
        not isinstance(value, dict) or set(value) != required
        or value.get("path") != SNAPSHOT_INVENTORY
        or value.get("encoding") != "canonical-jsonl-v1"
        or not isinstance(value.get("sha256"), str) or len(value["sha256"]) != 64
        or any(c not in "0123456789abcdef" for c in value["sha256"])
        or type(value.get("byte_count")) is not int or value["byte_count"] <= 0
        or type(value.get("item_count")) is not int or value["item_count"] <= 0
    ):
        raise OSError("Lattice snapshot inventory descriptor is malformed")
    path = snapshot_root / SNAPSHOT_INVENTORY
    if path.is_symlink() or not path.is_file():
        raise OSError("Lattice snapshot inventory stream is missing or escaped its root")
    digest = hashlib.sha256()
    byte_count = 0
    item_count = 0
    with path.open("rb") as handle:
        if os.fstat(handle.fileno()).st_size != value["byte_count"]:
            raise OSError("Lattice snapshot inventory stream disagrees with its descriptor")
        while raw := handle.readline(limits.row_bytes + 1):
            check_resources()
            if len(raw) > limits.row_bytes:
                raise SnapshotResourceRefusal("snapshot inventory row exceeds byte limit")
            if not raw.endswith(b"\n"):
                raise OSError("Lattice snapshot inventory stream has an unterminated row")
            digest.update(raw)
            byte_count += len(raw)
            item_count += 1
            if byte_count > value["byte_count"] or item_count > value["item_count"]:
                raise OSError("Lattice snapshot inventory stream disagrees with its descriptor")
            try:
                item = strict_json_loads(raw[:-1])
                encoded = canonical_bytes(item) + b"\n"
            except (ValueError, UnicodeError) as error:
                raise OSError("Lattice snapshot inventory stream contains invalid canonical JSON") from error
            if encoded != raw:
                raise OSError("Lattice snapshot inventory stream contains a noncanonical row")
            yield checked_item(item, limits)
    if byte_count != value["byte_count"] or digest.hexdigest() != value["sha256"]:
        raise OSError("Lattice snapshot inventory stream disagrees with its descriptor")
    if item_count != value["item_count"]:
        raise OSError("Lattice snapshot inventory stream item count differs")


def _active_work(connection: sqlite3.Connection) -> dict[str, int]:
    tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    checks = {
        "attempts": ("attempts", "SELECT COUNT(*) FROM attempts WHERE state IN ('leased','running')"),
        "runs": ("runs", "SELECT COUNT(*) FROM runs WHERE state IN ('running','waiting','stopping')"),
        "commands": ("workflow_commands", "SELECT COUNT(*) FROM workflow_commands WHERE state='running'"),
        "imports": ("conversation_imports", "SELECT COUNT(*) FROM conversation_imports WHERE state='running'"),
        "leases": ("leases", "SELECT COUNT(*) FROM leases WHERE state='active'"),
    }
    return {name: int(connection.execute(query).fetchone()[0]) if table in tables else 0 for name, (table, query) in checks.items()}


@contextmanager
def _snapshot_guard(data_root: Path, source: Path, *, require_idle: bool) -> Iterator[dict[str, int]]:
    """Hold the write reservation while capturing the database and mutable files."""

    with journal_capture_guard(data_root, blocking=not require_idle):
        guard = sqlite3.connect(source, timeout=30, isolation_level=None)
        guard.execute("PRAGMA busy_timeout=30000")
        guard.execute("BEGIN IMMEDIATE")
        try:
            active = _active_work(guard)
            if require_idle and any(active.values()):
                raise RuntimeError(f"cannot snapshot while durable work is active: {active}")
            yield active
        finally:
            guard.rollback()
            guard.close()


def _backup_database(source: Path, destination: Path) -> None:
    """Back up through a reader separate from the write-reserving guard."""

    reader = job_connect(source, timeout=30)
    target = job_connect(destination)
    try:
        reader.backup(target, pages=128, progress=lambda *_: check_resources())
        target.commit()
    finally:
        target.close()
        reader.close()
    os.chmod(destination, 0o600)
    with destination.open("rb") as handle:
        _sync_file(handle.fileno())


def _validate_database_integrity(database: Path) -> None:
    check = job_connect(f"file:{database}?mode=ro", uri=True)
    try:
        result = check.execute("PRAGMA integrity_check").fetchone()[0]
        if result != "ok":
            raise OSError(f"snapshot SQLite integrity check failed: {result}")
    finally:
        check.close()


def _compress_database(source: Path, destination: Path, *, reuse_root: Path | None = None) -> dict[str, Any]:
    """Compress a consistent SQLite copy while retaining its logical identity."""

    if reuse_root is not None:
        from .snapshot_reuse import reuse_database

        descriptor = reuse_database(source, destination, reuse_root, copy_file=_copy_regular, source_identity=_sha256_file)
        if descriptor is not None:
            return descriptor
    digest = hashlib.sha256()
    byte_count = 0
    with source.open("rb") as input_handle, destination.open("xb") as raw_output:
        os.chmod(destination, 0o600)
        with gzip.GzipFile(filename="", mode="wb", compresslevel=1, fileobj=raw_output, mtime=0) as output:
            while chunk := input_handle.read(1024 * 1024):
                digest.update(chunk)
                byte_count += len(chunk)
                output.write(chunk)
        raw_output.flush()
        _sync_file(raw_output.fileno())
    return {
        "path": COMPRESSED_SNAPSHOT_DATABASE,
        "encoding": "gzip",
        "sha256": digest.hexdigest(),
        "byte_count": byte_count,
    }


def _decompress_database(source: Path, destination: Path, descriptor: dict[str, Any]) -> None:
    expected_sha = descriptor.get("sha256")
    expected_bytes = descriptor.get("byte_count")
    if not isinstance(expected_sha, str) or len(expected_sha) != 64 or not isinstance(expected_bytes, int) or expected_bytes <= 0:
        raise OSError("compressed snapshot database identity is malformed")
    digest = hashlib.sha256()
    byte_count = 0
    with resource_file(destination), gzip.open(source, "rb") as input_handle, destination.open("xb") as output_handle:
        os.chmod(destination, 0o600)
        while chunk := input_handle.read(1024 * 1024):
            check_resources()
            byte_count += len(chunk)
            if byte_count > expected_bytes:
                raise OSError("compressed snapshot database exceeds its declared size")
            digest.update(chunk)
            output_handle.write(chunk)
        output_handle.flush()
        _sync_file(output_handle.fileno())
    if byte_count != expected_bytes or digest.hexdigest() != expected_sha:
        raise OSError("compressed snapshot database disagrees with its logical identity")


@contextmanager
def materialized_snapshot_database(snapshot_root: Path, manifest: dict[str, Any]) -> Iterator[Path]:
    """Yield a private readable SQLite image without opening published bytes.

    SQLite mode=ro can create or rewrite WAL/SHM files beside a WAL-header
    database. Legacy inventories may also declare WAL state: copy it with the
    database rather than silently reading only checkpointed pages. This is an
    isolated clone/copy, not an immutable assertion about a live database.
    """

    if manifest.get("contract_version") not in {"LatticeBackup/3.0", "LatticeBackup/4.0"}:
        inventory = manifest.get("inventory", [])
        declared = {item["path"] for item in inventory} if isinstance(inventory, list) else set()
        with recovery_temporary_directory(prefix="lattice-snapshot-database-", dir=current_resources().directory if current_resources() else None) as temporary_root:
            database = Path(temporary_root) / SNAPSHOT_DATABASE
            with resource_file(database, sqlite=True):
                _copy_regular(snapshot_root / SNAPSHOT_DATABASE, database, durable=False)
                for suffix in ("-wal", "-shm", "-journal"):
                    name = SNAPSHOT_DATABASE + suffix
                    source = snapshot_root / name
                    if name in declared:
                        _copy_regular(source, database.with_name(name), durable=False)
                    elif source.exists() or source.is_symlink():
                        raise OSError(f"snapshot has an undeclared database sidecar: {name}")
                yield database
        return
    descriptor = manifest.get("database")
    if not isinstance(descriptor, dict) or set(descriptor) != {"path", "encoding", "sha256", "byte_count"} or descriptor.get("path") != COMPRESSED_SNAPSHOT_DATABASE or descriptor.get("encoding") != "gzip":
        raise OSError("compressed snapshot database descriptor is malformed")
    with recovery_temporary_directory(prefix="lattice-snapshot-database-", dir=current_resources().directory if current_resources() else None) as temporary_root:
        database = Path(temporary_root) / SNAPSHOT_DATABASE
        with resource_file(database, sqlite=True):
            _decompress_database(snapshot_root / COMPRESSED_SNAPSHOT_DATABASE, database, descriptor)
            yield database


def create_snapshot(
    data_root: Path,
    *,
    backup_root: Path | None = None,
    reason: str,
    source_revision: str | None,
    schema_version: int | None,
    state_digest: str | None,
    require_idle: bool = True,
    resume: Path | None = None,
    limits: InventoryLimits | None = None,
) -> Path:
    """Serialize captures; resume retained copies without trusting their old state."""
    if limits is None:
        if current_resources() is not None:
            from .migration_permit import current_preparation_limits
            limits = InventoryLimits(document_bytes=current_preparation_limits().row_bytes)
        else:
            limits = DEFAULT_LIMITS
    data_root = data_root.expanduser().resolve(strict=True)
    descriptor = os.open(data_root / "snapshot-maintenance.lock", os.O_RDWR | os.O_CREAT, 0o600)
    try:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise RuntimeError("another snapshot is active; inspect backups/*.progress.json") from error
        return _create_snapshot(data_root, backup_root=backup_root, reason=reason,
                                source_revision=source_revision, schema_version=schema_version,
                                state_digest=state_digest, require_idle=require_idle, resume=resume, limits=limits)
    finally:
        os.close(descriptor)


def _create_snapshot(data_root: Path, *, backup_root: Path | None, reason: str,
                     source_revision: str | None, schema_version: int | None,
                     state_digest: str | None, require_idle: bool, resume: Path | None, limits: InventoryLimits) -> Path:
    """Publish one complete snapshot only after its database and file inventory verify."""

    data_root = data_root.expanduser().resolve(strict=True)
    database = data_root / "lattice.sqlite3"
    if not database.is_file() or database.is_symlink():
        raise FileNotFoundError(database)
    backup_candidate = (backup_root or data_root / "backups").expanduser()
    if backup_candidate.is_symlink():
        raise OSError(f"backup root is a symlink: {backup_candidate}")
    backup_root = backup_candidate.resolve()
    protected_roots = tuple((data_root / name).resolve() for name in SNAPSHOT_CONTENT_ROOTS)
    if any(backup_root == protected or backup_root.is_relative_to(protected) for protected in protected_roots):
        raise OSError("backup root cannot live inside snapshot content")
    backup_root.mkdir(parents=True, exist_ok=True, mode=0o700)
    artifact_id = f"artifact:{uuid.uuid4()}"
    created_at = stamp()
    final = backup_root / f"{created_at}-{artifact_id.removeprefix('artifact:')[:12]}"
    if final.exists():
        raise FileExistsError(final)
    if resume is None:
        # Only our source-bound progress records authorize automatic reuse.
        # Legacy partial captures require an explicit --resume path.
        for record in sorted(backup_root.glob(".lattice-snapshot-*.progress.json")):
            saved = strict_json_loads(record.read_bytes())
            if saved.get("source_data_root") == str(data_root) and saved.get("phase") != "complete":
                candidate = Path(saved["staging"])
                if candidate.exists():
                    resume = candidate
                    break
    if resume is not None:
        if resume.is_symlink():
            raise OSError("snapshot resume path is a symlink")
        staging = resume.expanduser().resolve(strict=True)
        if staging.parent != backup_root or not staging.name.startswith(".lattice-snapshot-") or not staging.is_dir():
            raise OSError("resume requires an unpublished capture inside the backup root")
        known = {*SNAPSHOT_CONTENT_ROOTS, *SNAPSHOT_CONTENT_FILES, COMPRESSED_SNAPSHOT_DATABASE, SNAPSHOT_INVENTORY, SNAPSHOT_MANIFEST,
                 ".capture-database", ".capture-database-journal", ".capture-database-wal", ".capture-database-shm",
                 "lattice.sqlite3-wal", "lattice.sqlite3-shm"}
        with SnapshotIndex() as census:
            for relative, _kind in census.walk(staging):
                if relative.split("/", 1)[0] not in known:
                    raise OSError(f"unrecognized or redirected resumed snapshot entry: {relative}")
    else:
        staging = Path(tempfile.mkdtemp(prefix=".lattice-snapshot-", dir=backup_root))
    os.chmod(staging, 0o700)
    work_index = SnapshotIndex(limits=limits)
    try:
        progress = _CaptureProgress(staging, data_root, work=work_index.connection)
    except BaseException:
        work_index.close()
        raise
    try:
        with _snapshot_guard(data_root, database, require_idle=require_idle) as active_work:
            capture_started = time.monotonic()
            # A resumed capture gets one new consistent database generation.
            # Earlier file units are retained only when they still match it.
            # Metadata in an unpublished capture is disposable/recomputed. Even
            # a torn final manifest must not trap otherwise reusable file units.
            for name in (".capture-database", ".capture-database-journal", ".capture-database-wal", ".capture-database-shm", "lattice.sqlite3-wal", "lattice.sqlite3-shm", COMPRESSED_SNAPSHOT_DATABASE, SNAPSHOT_INVENTORY, SNAPSHOT_MANIFEST):
                (staging / name).unlink(missing_ok=True)
            total = sum((data_root / name).is_file() for name in SNAPSHOT_CONTENT_FILES[1:])
            with SnapshotIndex() as census:
                for name in SNAPSHOT_CONTENT_ROOTS:
                    source = data_root / name
                    if source.exists() or source.is_symlink():
                        total += sum(kind == "file" for _, kind in census.walk(source))
            progress.checkpoint(total_files=total, active=SNAPSHOT_DATABASE)
            _backup_database(database, staging / ".capture-database")
            os.replace(staging / ".capture-database", staging / SNAPSHOT_DATABASE)
            for path in iter_snapshot_files(staging):
                relative = path.relative_to(staging)
                if relative.parts[0] in {*SNAPSHOT_CONTENT_ROOTS, *SNAPSHOT_CONTENT_FILES[1:]} and not (data_root / relative).exists():
                    path.unlink()
            for name in SNAPSHOT_CONTENT_FILES[1:]:
                source = data_root / name
                if source.exists():
                    progress.copy(source, staging / name)
            for name in SNAPSHOT_CONTENT_ROOTS:
                source = data_root / name
                if source.exists():
                    if not source.is_dir():
                        raise OSError(f"snapshot content root is not a directory: {source}")
                    copy_exact_tree(source, staging / name, capture=progress,
                                    deferred_blobs=work_index.connection if name == "blobs" else None)
        progress.checkpoint(phase="copying-immutable-blobs", active=None, writer_reservation_seconds=time.monotonic() - capture_started)
        # The captured database and mutable journals now belong to one generation.
        # BlobStore publishes immutable SHA-addressed files; their names bind the
        # remaining bytes independently of later live writes. Keep the locked
        # census fixed, and reject missing/changed blobs rather than mixing data.
        for source, target in work_index.connection.execute('SELECT source,target FROM deferred ORDER BY source'):
            source, target = Path(source), Path(target)
            progress.copy(source, target, expected_sha=source.name)
        progress.checkpoint(phase="validating", active=None)
        # Integrity scans and compression also run outside the live write lock.
        if state_digest is not None or source_revision is None:
            from .diagnostics import assess_data_root

            captured = assess_data_root(staging, limits=limits)
            if source_revision is None or source_revision == state_digest:
                source_revision = captured["state_digest"]
            schema_version = captured["schema_version"]
            state_digest = captured["state_digest"]
        else:
            _validate_database_integrity(staging / SNAPSHOT_DATABASE)
        progress.checkpoint(phase="compressing")
        database_descriptor = _compress_database(
            staging / SNAPSHOT_DATABASE,
            staging / COMPRESSED_SNAPSHOT_DATABASE,
            reuse_root=backup_root,
        )
        (staging / SNAPSHOT_DATABASE).unlink()
        progress.checkpoint(phase="inventory")
        # Exhaust the source-proof stream before a manifest can be published.
        inventory_descriptor = _write_inventory(staging, progress.iter_proven(iter_inventory(staging, limits=limits)), limits=limits)
        manifest = {
            "generated_object": generated_object(
                kind="lattice-backup",
                schema_name="lattice-backup",
                schema_version=4,
                subject="lattice:canonical-runtime-state",
                sources=[{"ref": f"lattice:data-root:{data_root}", "revision": source_revision, "sha256": None}],
                role="snapshot",
                artifact_id=artifact_id,
                generated_at=created_at,
            ),
            "contract_version": "LatticeBackup/4.0",
            "reason": reason,
            "source_data_root": str(data_root),
            "schema_version": schema_version,
            "state_digest": state_digest,
            "active_work": active_work,
            "database": database_descriptor,
            "inventory": inventory_descriptor,
        }
        raw = canonical_bytes(manifest)
        manifest_path = staging / SNAPSHOT_MANIFEST
        with manifest_path.open("xb") as handle:
            os.chmod(manifest_path, 0o600)
            handle.write(raw)
            handle.flush()
            _sync_file(handle.fileno())
        verify_snapshot(staging, materialize_inventory=False, limits=limits)
        _sync_tree_directories(staging)
        with manifest_path.open("rb") as handle:
            _sync_file(handle.fileno())
        os.replace(staging, final)
        _sync_directory(backup_root)
        progress.directories.clear()
        progress.checkpoint(phase="complete", snapshot=str(final), active=None)
        return final
    except BaseException as error:
        try:
            progress.checkpoint(phase="failed", error=f"{type(error).__name__}: {error}")
        except Exception as checkpoint_error:
            error.add_note(f"Failure status could not be persisted: {checkpoint_error}")
        error.add_note(f"Completed copies retained at {staging}; resume with lattice backup --resume '{staging}'")
        raise
    finally:
        work_index.close()


def snapshot_header_identity(snapshot_root: Path, *, limits: InventoryLimits = DEFAULT_LIMITS) -> tuple[str | None, str]:
    """Read only the bounded header for dispatch, with a byte identity to verify later."""
    raw = read_bounded_document(snapshot_root / SNAPSHOT_MANIFEST, limits)
    manifest = strict_json_loads(raw)
    contract = manifest.get("contract_version") if isinstance(manifest, dict) else None
    return contract if isinstance(contract, str) else None, sha256_bytes(raw)


def verify_snapshot(
    snapshot_root: Path, *, materialize_inventory: bool = True, limits: InventoryLimits = DEFAULT_LIMITS,
    expected_header_sha256: str | None = None,
) -> dict[str, Any]:
    """Verify via bounded spool joins; default result preserves the legacy list.

    Pass materialize_inventory=False for bounded Backup/4 verification and the
    original descriptor result. Backup/1–3 manifests contain inline arrays.
    """
    snapshot_root = snapshot_root.expanduser().resolve(strict=True)
    manifest_path = snapshot_root / SNAPSHOT_MANIFEST
    raw = read_bounded_document(manifest_path, limits)
    if expected_header_sha256 is not None and sha256_bytes(raw) != expected_header_sha256:
        raise OSError("snapshot header changed after restore selection")
    manifest = strict_json_loads(raw)
    contract_version = manifest.get("contract_version") if isinstance(manifest, dict) else None
    if contract_version == "LatticeBackup/5.0":
        from .snapshot_capture import verify_online_snapshot
        result = verify_online_snapshot(snapshot_root, manifest, limits=limits)
        # Backup/5 is descriptor-returning even for legacy default callers.
        # Restore/startup receipts require a separately qualified consumer.
        return result
    if not isinstance(manifest, dict) or canonical_bytes(manifest) != raw or contract_version not in {"LatticeBackup/1.0", "LatticeBackup/2.0", "LatticeBackup/3.0", "LatticeBackup/4.0"}:
        raise OSError("Lattice snapshot manifest is not exact canonical supported LatticeBackup JSON")
    envelope = manifest.get("generated_object")
    if contract_version in {"LatticeBackup/2.0", "LatticeBackup/3.0", "LatticeBackup/4.0"}:
        try:
            validate_generated_object_envelope(envelope)
        except ValueError as error:
            raise OSError("Lattice snapshot generated-object envelope is invalid") from error
        expected_schema = {"name": "lattice-backup", "version": {"LatticeBackup/2.0": 2, "LatticeBackup/3.0": 3, "LatticeBackup/4.0": 4}[contract_version]}
    else:
        required_envelope = {"contract_version", "role", "kind", "schema", "artifact_id", "generated_at", "producer", "subject", "sources"}
        if not isinstance(envelope, dict) or set(envelope) != required_envelope:
            raise OSError("legacy Lattice snapshot generated-object envelope is invalid")
        expected_schema = {"name": "lattice-backup", "version": 1}
    producer = envelope.get("producer")
    valid_producer = isinstance(producer, dict) and producer.get("name") == "lattice" and (contract_version in {"LatticeBackup/2.0", "LatticeBackup/3.0", "LatticeBackup/4.0"} or producer == {"name": "lattice", "version": "0.1.0"})
    if envelope.get("role") != "snapshot" or envelope.get("kind") != "lattice-backup" or envelope.get("schema") != expected_schema or not valid_producer or envelope.get("subject") != "lattice:canonical-runtime-state":
        raise OSError("Lattice snapshot generated-object envelope is invalid")
    sources = envelope.get("sources")
    expected_source_keys = {"ref", "revision", "sha256"} if contract_version in {"LatticeBackup/2.0", "LatticeBackup/3.0", "LatticeBackup/4.0"} else {"ref", "revision"}
    if not isinstance(sources, list) or len(sources) != 1 or not isinstance(sources[0], dict) or set(sources[0]) != expected_source_keys or sources[0].get("sha256") is not None or not isinstance(sources[0].get("revision"), str) or not sources[0]["revision"]:
        raise OSError("Lattice snapshot generated-object source is malformed")
    inventory = [] if materialize_inventory else None
    with SnapshotIndex(limits=limits) as index:
        for item in _iter_inventory_rows(snapshot_root, manifest, limits=limits):
            index.add("declared", item)
            if inventory is not None:
                inventory.append(item)
        for path in iter_snapshot_files(snapshot_root, limits=limits):
            digest, byte_count = _sha256_file(path)
            index.add("actual", {"path": path.relative_to(snapshot_root).as_posix(), "sha256": digest,
                                 "byte_count": byte_count, "mode": stat.S_IMODE(path.stat().st_mode)})
        index.prove_membership()
        expected_database_path = COMPRESSED_SNAPSHOT_DATABASE if contract_version in {"LatticeBackup/3.0", "LatticeBackup/4.0"} else SNAPSHOT_DATABASE
        if index.connection.execute("SELECT 1 FROM declared WHERE path=?", (expected_database_path,)).fetchone() is None:
            raise OSError("snapshot database payload is missing")
    with materialized_snapshot_database(snapshot_root, manifest) as database:
        connection = job_connect(f"file:{database}?mode=ro", uri=True)
        try:
            result = connection.execute("PRAGMA integrity_check").fetchone()[0]
            if result != "ok":
                raise OSError(f"Lattice snapshot SQLite integrity check failed: {result}")
        finally:
            connection.close()
    return {**manifest, "inventory": inventory} if inventory is not None else manifest


def restore_snapshot(
    snapshot_root: Path, destination: Path, *, limits: InventoryLimits = DEFAULT_LIMITS,
    materialize_inventory: bool = True, expected_header_sha256: str | None = None,
) -> dict[str, Any]:
    """Publish a crash-durable independent restore of the verified snapshot."""

    return _restore_snapshot(snapshot_root, destination, durable=True, limits=limits,
                             materialize_inventory=materialize_inventory, expected_header_sha256=expected_header_sha256)


@contextmanager
def temporary_restored_snapshot(snapshot_root: Path, *, limits: InventoryLimits = DEFAULT_LIMITS) -> Iterator[Path]:
    """Yield a verified independent test copy, disposable when this scope ends.

    A migration rehearsal needs exact bytes and isolated writes, but no published
    recovery copy survives this scope. Avoid one drive-cache flush per retained
    file; the immutable source snapshot remains the recovery authority.
    """

    with recovery_temporary_directory(prefix="lattice-upgrade-migration-") as temporary:
        root = Path(temporary) / "data"
        _restore_snapshot(snapshot_root, root, durable=False, limits=limits)
        yield root


class _RestoreBatch:
    """Bound pending paths while amortizing hardware flushes before publication."""

    # These are synchronization quanta, not inventory or file-size limits.
    # Large files still stream individually; no payload bytes are buffered here.
    max_files = 1024
    max_bytes = 64 * 1024 * 1024
    max_directories = 1024

    def __init__(self, root: Path):
        self.root = root
        self.files: list[Path] = []
        self.directories: set[Path] = {root}
        self.byte_count = 0

    def flush(self) -> None:
        if self.files:
            _sync_checkpoint(self.root, self.files, self.directories)
            self.files.clear()
            self.directories = {self.root}
            self.byte_count = 0

    def copy(self, source: Path, target: Path, item: dict[str, Any]) -> None:
        directories = set()
        parent = target.parent
        while parent != self.root:
            directories.add(parent)
            parent = parent.parent
        if (self.byte_count + item['byte_count'] > self.max_bytes
                or len(self.directories | directories) > self.max_directories):
            self.flush()
        # Keep the immediate two-sided byte proof. Only physical durability
        # moves to the existing waited-volume / grouped-fullsync barrier.
        _copy_regular(source, target, durable=False)
        os.chmod(target, item['mode'])
        self.files.append(target)
        self.directories.update(directories)
        self.byte_count += item['byte_count']
        if len(self.files) >= self.max_files or self.byte_count >= self.max_bytes:
            self.flush()


def _restore_snapshot(
    snapshot_root: Path, destination: Path, *, durable: bool, limits: InventoryLimits = DEFAULT_LIMITS,
    materialize_inventory: bool = False, expected_header_sha256: str | None = None,
) -> dict[str, Any]:
    snapshot_root = snapshot_root.expanduser().resolve(strict=True)
    destination = destination.expanduser().resolve()
    if destination == snapshot_root or destination.is_relative_to(snapshot_root):
        raise OSError("restore destination cannot live inside its immutable snapshot")
    manifest = verify_snapshot(snapshot_root, materialize_inventory=False, limits=limits,
                               expected_header_sha256=expected_header_sha256)
    if manifest.get("contract_version") == "LatticeBackup/5.0":
        from .historical_restore import restore_online
        return restore_online(snapshot_root, destination, manifest, durable=durable, limits=limits)
    if destination.exists():
        raise FileExistsError(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=f".{destination.name}.restore-", dir=destination.parent))
    os.chmod(staging, 0o700)
    try:
        compressed = manifest.get("contract_version") in {"LatticeBackup/3.0", "LatticeBackup/4.0"}
        batch = _RestoreBatch(staging) if durable else None
        for item in iter_snapshot_inventory(snapshot_root, manifest, limits=limits):
            if compressed and item["path"] == COMPRESSED_SNAPSHOT_DATABASE:
                continue
            if batch is not None:
                batch.copy(snapshot_root / item["path"], staging / item["path"], item)
            else:
                _copy_regular(snapshot_root / item["path"], staging / item["path"], durable=False)
                os.chmod(staging / item["path"], item["mode"])
        if batch is not None:
            batch.flush()
        if compressed:
            _decompress_database(
                snapshot_root / COMPRESSED_SNAPSHOT_DATABASE,
                staging / SNAPSHOT_DATABASE,
                manifest["database"],
            )
        # Compare complete membership using the same bounded disk join as
        # verification; compression changes only the database payload name.
        with SnapshotIndex(limits=limits) as index:
            for item in iter_snapshot_inventory(snapshot_root, manifest, limits=limits):
                if not compressed or item['path'] != COMPRESSED_SNAPSHOT_DATABASE:
                    index.add('declared', item)
            for item in iter_inventory(staging, limits=limits):
                if not compressed or item['path'] != SNAPSHOT_DATABASE:
                    index.add('actual', item)
            index.prove_membership()
        result = manifest
        if materialize_inventory:
            # Preserve the public legacy return shape; preparation callers opt
            # into the descriptor, so this allocation is outside their path.
            result = {**manifest, 'inventory': list(iter_snapshot_inventory(snapshot_root, manifest, limits=limits))}
        if durable:
            _sync_tree_directories(staging)
        os.replace(staging, destination)
        if durable:
            _sync_directory(destination.parent)
        return result
    except BaseException as error:
        if durable and staging.exists():
            # A later failure must not discard already copied/durable groups.
            # This path is retained evidence, never a completed restore receipt.
            error.add_note(f"unpublished restore retained at {staging}")
        elif not durable and staging.exists():
            shutil.rmtree(staging)
        raise


def pre_migration_snapshot_if_needed(data_root: Path, *, target_schema_version: int, migration_permit=None, migration_connection=None) -> Path | None:
    """Freeze legacy bytes before Store executes any schema-changing statement."""

    database = data_root / "lattice.sqlite3"
    if migration_permit is not None:
        from .migration_permit import MigrationPermit
        if type(migration_permit) is not MigrationPermit:
            raise TypeError('migration requires an inherited MigrationPermit')
        connection = migration_connection
        if connection is None or not connection.in_transaction:
            raise OSError('migration permit requires the held migration writer transaction')
        attached = connection.execute('PRAGMA database_list').fetchall()
        main = next(Path(row[2]).resolve() for row in attached if row[1] == 'main')
        if main != database.resolve(strict=True):
            raise OSError('migration permit connection has wrong database root')
        versions = [row[0] for row in connection.execute('SELECT version FROM schema_migrations ORDER BY version')]
        current = versions[-1] if versions else 0
        if versions != list(range(1, current + 1)) or not 0 < current <= target_schema_version:
            raise OSError('migration permit has unsupported source schema')
        # Same-schema runtime publication still requires the parent to approve
        # this exact source binding under the retained writer reservation.
        return migration_permit.consume(data_root, current_schema=current, target_schema=target_schema_version)
    if not database.exists():
        return None
    connection = sqlite3.connect(f"file:{database}?mode=ro", uri=True)
    try:
        tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        current = int(connection.execute("SELECT COALESCE(MAX(version),0) FROM schema_migrations").fetchone()[0]) if "schema_migrations" in tables else 0
    finally:
        connection.close()
    if current > target_schema_version:
        raise OSError(f"database schema {current} is newer than runtime schema {target_schema_version}; use a compatible runtime or restore pre-upgrade state")
    if current == target_schema_version:
        return None
    return create_snapshot(
        data_root,
        reason=f"pre-migration-schema-{current}-to-{target_schema_version}",
        source_revision=f"schema:{current}",
        schema_version=current,
        state_digest=None,
        require_idle=True,
    )


def create_online_snapshot(*args, **kwargs):
    """Explicit online capture opt-in; guarded create_snapshot is unchanged."""
    from .snapshot_capture import create_online_snapshot as capture
    return capture(*args, **kwargs)


from .snapshot_index import recovery_temporary_directory
