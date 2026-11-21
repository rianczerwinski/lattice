"""Disposable per-operation snapshot queues and joins, never a recovery catalog.

SQLite owns file-count growth. Python retains one directory entry or inventory
row at a time; caches are fixed and SQLite temporary work spills to files.
"""

from __future__ import annotations

import json
import os
import sqlite3
import stat
import tempfile
import time
from contextlib import nullcontext, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator

from .file_birth import birth, fstat as allocation_fstat


class SnapshotResourceRefusal(OSError):
    """Required snapshot input exceeds an explicit processing budget."""

    def __init__(self, message, *, resource_observation=None):
        self.resource_observation = resource_observation
        if resource_observation is not None:
            # Some callers persist only the exception string after their scope
            # has closed. Retain this sample rather than measuring after cleanup.
            message += '; resource_observation=' + json.dumps(resource_observation, sort_keys=True)
        super().__init__(message)


class SnapshotCancelled(InterruptedError):
    """Cooperative job cancellation; durable completed units remain reusable."""


_JOB = ContextVar('snapshot_job_resources', default=None)


def current_resources():
    return _JOB.get()


def check_resources():
    if job := current_resources():
        job.poll()


@contextmanager
def resource_file(path, *, sqlite=False):
    job = current_resources()
    paths = job.register(path, sqlite=sqlite) if job is not None else None
    try:
        check_resources()
        yield
        if job is not None:
            job.poll(force=True)
    finally:
        if paths is not None:
            job.unregister(paths)


class JobResources:
    """One capture's known allocations and cooperative cancellation boundary.

    Paths are registered only for active databases/temporary writers, never per
    retained file. SQLite progress handlers inspect files, not their invoking
    connection (sqlite3.h forbids re-entering it). Open unlinked regular files
    are conservatively charged process-wide: SQLite sort spill is not in either
    page_count or database_list on the exercised runtime. This is a sampled
    refusal mechanism, NOT a hard total-job physical allocation cap.
    """
    def __init__(self, *, directory=None, max_spool_bytes, deadline=None, cancel=None):
        if type(max_spool_bytes) is not int or max_spool_bytes < 0:
            raise ValueError('snapshot spool budget must be a nonnegative integer')
        self.directory = Path(directory) if directory is not None else None
        self.max_spool_bytes, self.deadline, self.cancel = max_spool_bytes, deadline, cancel
        self.paths = {}
        self.suspended = False
        self.pending_error = None
        self.last_sample = 0.0
        self.observed_start = None
        self.known_bytes = self.known_allocated_bytes = self.anonymous_bytes = self.anonymous_allocated_bytes = 0
        self.peak_bytes = self.samples = self.refused = self.cancelled = 0
        self.charged_bytes = None
        self.opened = self.closed = 0
        self.anonymous_error = None
        self.anonymous_allocations = {}
        self.retained_work_bytes = 0
        self.stdio_identities = set()
        for descriptor in (0, 1, 2):
            try:
                info = os.fstat(descriptor)
            except OSError:
                continue
            if stat.S_ISREG(info.st_mode):
                self.stdio_identities.add((info.st_dev, info.st_ino))
        self.copy_counts = {'clone_files': 0, 'clone_logical_bytes': 0, 'clone_reported_blocks_bytes': 0,
                            'fallback_files': 0, 'fallback_logical_bytes': 0, 'fallback_reported_blocks_bytes': 0}

    @contextmanager
    def activate(self):
        token = _JOB.set(self)
        try:
            yield self
        finally:
            _JOB.reset(token)

    @contextmanager
    def reporting(self):
        previous = self.suspended
        self.suspended = True
        try:
            yield
        finally:
            self.suspended = previous

    def register(self, path, *, sqlite=False):
        path = Path(path)
        # A database's journal/WAL are a constant-size family, not a tree walk.
        paths = [path] + ([Path(str(path) + suffix) for suffix in ('-journal', '-wal', '-shm')] if sqlite else [])
        for member in paths:
            self.paths[member] = self.paths.get(member, 0) + 1
        from .backup_allocation import current
        observer = current()
        if observer is not None:
            for member in paths:
                observer.watch(member)
        self.opened += 1
        return paths

    def unregister(self, paths):
        from .backup_allocation import current
        observer = current()
        if observer is not None and not observer.busy and hasattr(observer, 'retire_resource_paths'):
            observer.retire_resource_paths(paths, self)
            self.closed += 1
            return
        if observer is not None and not observer.busy:
            for path in paths:
                if not Path(path).is_relative_to(observer.home):
                    observer.settle(path)
        for path in paths:
            if self.paths[path] == 1:
                del self.paths[path]
            else:
                self.paths[path] -= 1
        self.closed += 1

    @contextmanager
    def file(self, path):
        paths = self.register(path)
        try:
            self.poll(force=True)
            yield
            self.poll(force=True)
        finally:
            self.unregister(paths)

    def sample(self):
        from .backup_allocation import current
        observer = current()
        started = time.monotonic()
        context = observer.observation(started=started) if observer is not None else nullcontext(started)
        with context as began:
            self.observed_start = began
            try:
                charge = self._sample()
                # The enclosing ledger owns accumulated gate age. Preserve it
                # for consumers while this check bounds the sampler's own work.
                if observer is not None and time.monotonic()-started >= observer.freshness:
                    raise SnapshotResourceRefusal('registered resource observation stale on completion')
                return charge
            except BaseException:
                self.observed_start = None
                raise

    def _sample(self):
        logical = allocated = anon = anon_allocated = 0
        identities = set()
        for path in self.paths:
            try:
                info = path.stat()
            except FileNotFoundError:
                continue
            key = (info.st_dev, info.st_ino)
            if key not in identities:
                identities.add(key)
                logical += info.st_size
                allocated += info.st_blocks * 512
        self.anonymous_error = None
        self.anonymous_allocations = {}
        try:
            # Streaming descriptor enumeration, bounded independently of the
            # payload. Includes anonymous sort PMAs absent from directory trees.
            with os.scandir('/dev/fd' if os.name == 'posix' else '/proc/self/fd') as entries:
                for count, entry in enumerate(entries):
                    if count >= 1024:
                        raise SnapshotResourceRefusal('snapshot descriptor observation exceeds 1024 descriptors')
                    try:
                        descriptor = int(entry.name)
                        info = os.fstat(descriptor)
                    except (ValueError, OSError):
                        # The scandir descriptor or a concurrently closed fd.
                        continue
                    key = (info.st_dev, info.st_ino)
                    if stat.S_ISREG(info.st_mode) and info.st_nlink == 0 and key not in identities and key not in self.stdio_identities:
                        observed = allocation_fstat(descriptor)
                        if (observed.st_dev, observed.st_ino) != key:
                            raise SnapshotResourceRefusal('anonymous allocation descriptor identity changed')
                        info = observed
                        identities.add(key)
                        born = birth(info)
                        self.anonymous_allocations[(*key, born)] = max(info.st_size, info.st_blocks * 512)
                        anon += info.st_size
                        anon_allocated += info.st_blocks * 512
        except SnapshotResourceRefusal:
            raise
        except OSError as error:
            self.anonymous_error = f'{type(error).__name__}: {error}'
        self.known_bytes, self.known_allocated_bytes = logical, allocated
        self.anonymous_bytes = anon if self.anonymous_error is None else None
        self.anonymous_allocated_bytes = anon_allocated if self.anonymous_error is None else None
        self.samples += 1
        self.last_sample = time.monotonic()
        charge = self.retained_work_bytes + max(logical, allocated) + max(anon, anon_allocated)
        self.charged_bytes = charge
        self.peak_bytes = max(self.peak_bytes, charge)
        from .backup_allocation import current
        observer = current()
        if observer is not None:
            if self.anonymous_error is None:
                observer.record_anonymous(self.anonymous_allocations)
            observer.tick()
        return charge

    def poll(self, *, force=False):
        from .backup_allocation import current
        observer = current()
        with observer.observation() if observer is not None else nullcontext():
            self._poll(force=force)

    def _poll(self, *, force=False):
        if self.suspended:
            return
        if self.cancel is not None and self.cancel():
            self.cancelled += 1
            raise SnapshotCancelled('online capture cancelled; completed units retained')
        if self.deadline is not None and time.monotonic() > self.deadline:
            self.refused += 1
            raise SnapshotResourceRefusal('online capture deadline exceeded; completed units retained')
        if force or time.monotonic() - self.last_sample >= 0.05:
            if self.sample() > self.max_spool_bytes:
                self.refused += 1
                raise SnapshotResourceRefusal('online capture known/anonymous spool disk budget exceeded',
                                              resource_observation=self.metrics())

    def progress(self):
        try:
            self.poll()
            return 0
        except Exception as error:
            # sqlite3 hides callback exceptions. Re-raise the actual cause at
            # the adapter boundary rather than aliasing cancellation with I/O.
            self.pending_error = error
            return 1

    def metrics(self):
        return {'charged_bytes': self.charged_bytes, 'max_spool_bytes': self.max_spool_bytes,
                'known_file_bytes': self.known_bytes, 'known_allocated_bytes': self.known_allocated_bytes,
                'retained_work_file_bytes': self.retained_work_bytes,
                'anonymous_file_bytes': self.anonymous_bytes, 'anonymous_allocated_bytes': self.anonymous_allocated_bytes,
                'anonymous_observation_error': self.anonymous_error,
                'anonymous_basis': 'sampled open unlinked regular descriptors excluding initial stdio identities, conservative process-wide attribution',
                'peak_charged_bytes': self.peak_bytes, 'samples': self.samples,
                'sample_age_seconds': max(0, time.monotonic() - self.last_sample) if self.last_sample else None,
                'opened_units': self.opened, 'closed_units': self.closed, 'active_units': self.opened - self.closed,
                'refused': self.refused, 'cancelled': self.cancelled, 'dropped_required': 0,
                'hard_total_job_cap': False,
                'limits': '50ms allocation sampling and 1000 SQLite VM instructions; kernel I/O and between-sample growth not hard-bounded; cache/metadata/shared clone ownership excluded',
                'copy_allocation': dict(self.copy_counts, incremental_physical_bytes=None,
                                        basis='st_blocks is reported file allocation, not unique APFS clone ownership')}


class _JobCursor(sqlite3.Cursor):
    def execute(self, *args, **kwargs):
        return self.connection.job_call(super().execute, *args, **kwargs)

    def executemany(self, sql, parameters):
        for row in parameters:
            self.execute(sql, row)
        return self

    def executescript(self, *args, **kwargs):
        return self.connection.job_call(super().executescript, *args, **kwargs)

    def fetchone(self):
        return self.connection.job_call(super().fetchone)

    def fetchmany(self, *args, **kwargs):
        return self.connection.job_call(super().fetchmany, *args, **kwargs)

    def fetchall(self):
        return self.connection.job_call(super().fetchall)

    def __next__(self):
        return self.connection.job_call(super().__next__)


class _JobConnection(sqlite3.Connection):
    def job_call(self, operation, *args, **kwargs):
        self.job.poll()
        try:
            result = operation(*args, **kwargs)
        except sqlite3.Error as error:
            if self.job.pending_error is not None:
                cause, self.job.pending_error = self.job.pending_error, None
                raise cause from error
            if getattr(error, 'sqlite_errorcode', None) == sqlite3.SQLITE_FULL:
                self.job.refused += 1
                raise SnapshotResourceRefusal('snapshot SQLite page/disk budget exceeded') from error
            raise
        self.job.poll()
        return result

    def cursor(self, factory=_JobCursor):
        return super().cursor(factory)

    def execute(self, *args, **kwargs):
        return self.cursor().execute(*args, **kwargs)

    def executemany(self, *args, **kwargs):
        return self.cursor().executemany(*args, **kwargs)

    def executescript(self, *args, **kwargs):
        return self.cursor().executescript(*args, **kwargs)

    def commit(self):
        return self.job_call(super().commit)

    def close(self):
        try:
            super().close()
        finally:
            if self.tracked_paths is not None:
                self.job.unregister(self.tracked_paths)
                self.tracked_paths = None


def job_connect(path, *, spool=False, **kwargs):
    """Thread/context-local propagation includes legacy nested index callers."""
    job = current_resources()
    if job is None:
        if spool:
            from .allocation_retirement import before_effect
            from .installed_accounting import sqlite_family, preopen_family
            from .backup_allocation import current
            before_effect(sqlite_family(Path(path)), 'sqlite.family-open')
            if current() is not None:
                preopen_family(current(), sqlite_family(Path(path)))
        return sqlite3.connect(path, **kwargs)
    # Register and charge the finite family BEFORE SQLite can recover a hot
    # journal or create its main file. URI/read-only callers are not writers.
    tracked = None
    if spool:
        from .backup_allocation import current
        from .installed_accounting import preopen_family, sqlite_family
        from .allocation_retirement import before_effect
        family = sqlite_family(Path(path))
        before_effect(family, 'sqlite.family-open')
        if current() is not None:
            preopen_family(current(), family)
        tracked = job.register(path, sqlite=True)
    try:
        job.poll()
        connection = sqlite3.connect(path, factory=_JobConnection, **kwargs)
    except BaseException:
        if tracked is not None:
            job.unregister(tracked)
        raise
    connection.job = job
    connection.tracked_paths = tracked
    try:
        if spool:
            # Per-database page guard limits a single growth statement even
            # before dirty pages reach disk. Aggregate/anonymous use is sampled.
            page_size = sqlite3.Connection.execute(connection, 'PRAGMA page_size').fetchone()[0]
            sqlite3.Connection.execute(connection, f'PRAGMA max_page_count={max(1, job.max_spool_bytes // page_size)}')
        connection.set_progress_handler(job.progress, 1000)
        job.poll(force=True)
        return connection
    except BaseException:
        connection.close()
        raise


@dataclass(frozen=True)
class InventoryLimits:
    # Bytes bound allocation before JSON decoding; structural JSON limits alone
    # do not limit a single string. Legacy manifests include inline inventories.
    row_bytes: int = 64 * 1024
    document_bytes: int = 16 * 1024 * 1024
    path_bytes: int = 4096
    path_depth: int = 256

    def __post_init__(self) -> None:
        if any(type(value) is not int or value <= 0 for value in vars(self).values()):
            raise ValueError("snapshot inventory limits must be positive integers")


DEFAULT_LIMITS = InventoryLimits()


def checked_path(value: Any, limits: InventoryLimits = DEFAULT_LIMITS) -> str:
    if not isinstance(value, str) or not value:
        raise OSError("Lattice snapshot inventory path is invalid")
    # Check characters before encoding, so even caller-supplied strings cannot
    # cause an unbounded temporary UTF-8 allocation.
    if len(value) > limits.path_bytes:
        raise SnapshotResourceRefusal("snapshot path exceeds byte limit")
    try:
        encoded = value.encode("utf-8")
    except UnicodeError as error:
        raise OSError("Lattice snapshot inventory path is invalid UTF-8") from error
    if len(encoded) > limits.path_bytes:
        raise SnapshotResourceRefusal("snapshot path exceeds byte limit")
    parts = value.split("/")
    if any(part in {"", ".", ".."} for part in parts) or "\x00" in value:
        raise OSError("Lattice snapshot inventory path is invalid")
    if len(parts) > limits.path_depth:
        raise SnapshotResourceRefusal("snapshot path exceeds depth limit")
    return value


def checked_item(item: Any, limits: InventoryLimits = DEFAULT_LIMITS) -> dict[str, Any]:
    if not isinstance(item, dict) or set(item) != {"path", "sha256", "byte_count", "mode"}:
        raise OSError("Lattice snapshot inventory is malformed")
    checked_path(item["path"], limits)
    digest = item["sha256"]
    if (not isinstance(digest, str) or len(digest) != 64
            or any(char not in "0123456789abcdef" for char in digest)
            or type(item["byte_count"]) is not int or not 0 <= item["byte_count"] <= 2**53 - 1
            or type(item["mode"]) is not int or not 0 <= item["mode"] <= 0o7777):
        raise OSError("Lattice snapshot inventory is malformed")
    return item


def read_bounded_document(path: Path, limits: InventoryLimits = DEFAULT_LIMITS) -> bytes:
    check_resources()
    if path.is_symlink() or not path.is_file():
        raise OSError(f"snapshot document is not a regular non-symlink file: {path}")
    with path.open("rb") as handle:
        size = os.fstat(handle.fileno()).st_size
        if size > limits.document_bytes:
            raise SnapshotResourceRefusal(f"snapshot document exceeds byte limit: {path}")
        raw = handle.read(size + 1)
    if len(raw) != size:
        raise OSError(f"snapshot document changed while reading: {path}")
    check_resources()
    return raw


class SnapshotIndex:
    """Capture-local file-backed work state; not reusable completion evidence.

    Callers may place the disposable spool on a selected staging volume with
    ``directory``. It must stay outside the payload tree being enumerated.
    No source data is modified, and no spool state is admitted as backup data.
    """

    def __init__(self, *, directory: Path | None = None, limits: InventoryLimits = DEFAULT_LIMITS, work_path: Path | None = None):
        self.limits = limits
        if job := current_resources():
            # Even nested legacy callers with no explicit directory use the
            # same job domain. There is no per-file registry in Python.
            directory = job.directory
            if directory is None:
                raise ValueError('snapshot resource context needs a spool directory')
            directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        # Explicit paths let an accounting caller commit the exact SQLite
        # family before allocation. Such spools are retained on close; they are
        # work state, never reusable completion or membership authority.
        self._temporary = None
        if work_path is None:
            self._temporary = recovery_temporary_directory(prefix="lattice-snapshot-index-", dir=directory)
            work_path = Path(self._temporary.name) / "work.sqlite3"
        else:
            work_path = Path(work_path)
            if not work_path.is_absolute() or work_path.is_symlink() or any(p.is_symlink() for p in work_path.parents):
                raise ValueError('explicit snapshot spool must be an absolute non-symlink path')
            if directory is None or work_path.parent != Path(directory):
                raise ValueError('explicit snapshot spool outside job directory')
            if any(member.exists() or member.is_symlink() for member in (Path(str(work_path)+suffix) for suffix in ('', '-journal', '-wal', '-shm'))):
                raise ValueError('explicit snapshot spool family already exists')
            work_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            # Audit/observer checks precede even an extension's first open.
            from .backup_allocation import current
            if observer := current():
                for suffix in ('', '-journal', '-wal', '-shm'):
                    observer.watch(Path(str(work_path)+suffix))
            # Preserve exclusive creation even if two callers select the same
            # explicit path. Failure retains the admitted empty file.
            descriptor = os.open(work_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
            os.close(descriptor)
        try:
            self.connection = job_connect(work_path, spool=True)
            self.connection.execute("PRAGMA cache_size=-2048")
            self.connection.execute("PRAGMA temp_store=FILE")
            self.connection.execute("PRAGMA temp.cache_size=-2048")
            self.connection.execute("PRAGMA mmap_size=0")
            # This state is disposable and rebuilt on interruption. Disabling
            # its journal does not change payload/checkpoint durability.
            self.connection.execute("PRAGMA journal_mode=OFF")
            self.connection.executescript("""
                CREATE TABLE queue(id INTEGER PRIMARY KEY, path TEXT NOT NULL UNIQUE);
                CREATE TABLE entries(path TEXT PRIMARY KEY, sort_key TEXT NOT NULL, kind TEXT NOT NULL);
                CREATE INDEX entry_order ON entries(sort_key);
                CREATE TABLE declared(path TEXT PRIMARY KEY, sha256 TEXT, byte_count INTEGER, mode INTEGER);
                CREATE TABLE actual(path TEXT PRIMARY KEY, sha256 TEXT, byte_count INTEGER, mode INTEGER);
            """)
        except BaseException:
            self.close()
            raise

    def __enter__(self) -> SnapshotIndex:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def close(self) -> None:
        if hasattr(self, "connection"):
            self.connection.close()
        if self._temporary is not None:
            self._temporary.cleanup()

    def walk(self, root: Path, *, ordered: bool = False) -> Iterator[tuple[str, str]]:
        """Yield relative (path, directory/file) with no recursive Python walk.

        Ordered mode uses a disk index matching pathlib's component ordering,
        so legacy inventory arrays retain their exact historical order.
        """
        if root.is_symlink() or not root.is_dir():
            raise OSError(f"snapshot source is not a non-symlink directory: {root}")
        self.connection.execute("DELETE FROM queue")
        self.connection.execute("DELETE FROM entries")
        self.connection.execute("INSERT INTO queue(path) VALUES ('')")
        while row := self.connection.execute("SELECT id,path FROM queue ORDER BY id LIMIT 1").fetchone():
            queue_id, parent = row
            with os.scandir(root / parent) as children:
                for child in children:
                    check_resources()
                    relative = checked_path(f"{parent}/{child.name}" if parent else child.name, self.limits)
                    mode = child.stat(follow_symlinks=False).st_mode
                    if stat.S_ISDIR(mode):
                        kind = "directory"
                        self.connection.execute("INSERT INTO queue(path) VALUES (?)", (relative,))
                    elif stat.S_ISREG(mode):
                        kind = "file"
                    else:
                        raise OSError(f"snapshot contains a symlink or unsupported filesystem object: {relative}")
                    if ordered:
                        self.connection.execute("INSERT INTO entries VALUES (?,?,?)", (relative, relative.replace("/", "\x00"), kind))
                    else:
                        yield relative, kind
            self.connection.execute("DELETE FROM queue WHERE id=?", (queue_id,))
        if ordered:
            for relative, kind in self.connection.execute("SELECT path,kind FROM entries ORDER BY sort_key"):
                yield relative, kind

    def add(self, side: str, item: dict[str, Any]) -> None:
        if side not in {"declared", "actual"}:
            raise ValueError("invalid snapshot index side")
        checked_item(item, self.limits)
        try:
            self.connection.execute(f"INSERT INTO {side} VALUES (?,?,?,?)", (item["path"], item["sha256"], item["byte_count"], item["mode"]))
        except sqlite3.IntegrityError as error:
            raise OSError(f"Lattice snapshot inventory contains a duplicate path: {item['path']}") from error

    def prove_membership(self) -> None:
        for left, right in (("declared", "actual"), ("actual", "declared")):
            row = self.connection.execute(f"SELECT path FROM {left} a WHERE NOT EXISTS (SELECT 1 FROM {right} b WHERE b.path=a.path) LIMIT 1").fetchone()
            if row:
                raise OSError(f"Lattice snapshot carries undeclared or missing files: {left}={row[0]}")
        row = self.connection.execute("""
            SELECT d.path FROM declared d JOIN actual a ON a.path=d.path
            WHERE d.sha256!=a.sha256 OR d.byte_count!=a.byte_count OR d.mode!=a.mode LIMIT 1
        """).fetchone()
        if row:
            raise OSError(f"Lattice snapshot file disagrees with its inventory: {row[0]}")


def recovery_temporary_directory(**kwargs):
    from .protected_recovery import temporary_directory
    return temporary_directory(**kwargs)
