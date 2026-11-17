"""Explicit online Backup/5 capture; no service or installer activation.

The sealed SQLite image is the recovery authority. Retained raw files are finite
extent observations over an interval and cannot qualify provider continuation.
The sibling work database is durable capture state, never an application catalog.
"""
from __future__ import annotations

from contextlib import closing, contextmanager
from datetime import datetime, timezone
from dataclasses import asdict, dataclass
from functools import lru_cache
import fcntl
import ctypes
import errno
import hashlib
import os
from pathlib import Path
import resource
import shutil
import sqlite3
import stat
import sys
import time
import uuid
from itertools import islice, zip_longest

from .canonical import canonical_bytes, generated_object, stamp, strict_json_loads, validate_generated_object_envelope
from .durability import sync_checkpoint, sync_directory, sync_file, sync_tree_directories
from .recovery_references import iter_referenced_blob_digests
from .run_protocol import MAX_WORKER_EVENT_BYTES
from .snapshot_index import DEFAULT_LIMITS, InventoryLimits, SnapshotIndex, SnapshotResourceRefusal, checked_path, read_bounded_document, JobResources, current_resources, check_resources, job_connect, resource_file

RECOVERY = "recovery.jsonl"
RETAINED = "retained.jsonl"
EXECUTIONS = "executions.jsonl"
ADMISSIONS = "admissions.jsonl"
ADMISSION_CONTRACT = "SnapshotAdmission/1.0"
PROJECTIONS = "recovery-journals"
CONTROL_STREAMS = {RECOVERY, RETAINED, EXECUTIONS}
ROOTS = ("acceptance", "blobs", "model-runs", "durable-runs")


@dataclass(frozen=True)
class CaptureLimits:
    pages: int = 128
    busy_seconds: float = 0.01
    deadline_seconds: float = 120.0
    max_restarts: int = 32
    max_wal_bytes: int = 1024 * 1024 * 1024
    max_staging_bytes: int = 64 * 1024 * 1024 * 1024
    max_spool_bytes: int = 1024 * 1024 * 1024
    min_free_bytes: int = 64 * 1024 * 1024
    checkpoint_files: int = 64
    checkpoint_bytes: int = 16 * 1024 * 1024
    checkpoint_seconds: float = 2.0

    def __post_init__(self):
        for key, value in asdict(self).items():
            if isinstance(value, bool) or not isinstance(value, (int, float)) or value < 0 or not value < float('inf'):
                raise ValueError(f"invalid capture budget: {key}")
        if type(self.pages) is not int or self.pages < 1 or self.deadline_seconds <= 0 or self.busy_seconds > 0.1:
            raise ValueError("capture needs bounded pages, deadline and short busy wait")
        if any(type(getattr(self, key)) is not int for key in ("max_restarts", "max_wal_bytes", "max_staging_bytes", "max_spool_bytes", "min_free_bytes")):
            raise ValueError("capture byte/count budgets must be integers")
        if type(self.checkpoint_files) is not int or not 1 <= self.checkpoint_files <= 1024 or type(self.checkpoint_bytes) is not int or self.checkpoint_bytes < 1 or self.checkpoint_seconds <= 0:
            raise ValueError('capture needs bounded positive checkpoint batches')


def _hash(path, check=None):
    check_resources()
    digest = hashlib.sha256()
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(descriptor, 'rb') as stream:
        before = os.fstat(stream.fileno())
        if not stat.S_ISREG(before.st_mode):
            raise OSError(f'snapshot hash input is not a regular file: {path}')
        remaining = before.st_size
        while remaining:
            check_resources()
            if check:
                check()
            block = stream.read(min(1024 * 1024, remaining))
            if not block:
                raise OSError(f'snapshot bytes truncated while hashing: {path}')
            remaining -= len(block)
            digest.update(block)
        after = os.fstat(stream.fileno())
    check_resources()
    if _identity(before) != _identity(after) or _identity(path.stat()) != _identity(after):
        raise OSError(f'snapshot bytes changed while hashing: {path}')
    return digest.hexdigest(), before.st_size


def _producer():
    digest = hashlib.sha256()
    for name in ("allocation_members.py", "backup_allocation.py", "payload_scratch.py", "repository_online.py", "snapshot_repository.py", "snapshot.py", "snapshot_index.py", "snapshot_capture.py", "snapshot_reuse.py", "recovery_references.py", "historical_restore.py", "durability.py", "canonical.py", "run_protocol.py", "contracts.py", "__about__.py"):
        digest.update(name.encode())
        digest.update(bytes.fromhex(_hash(Path(__file__).with_name(name))[0]))
    return digest.hexdigest()


def _atomic(path, value, *, temporary_directory=None, durable=True):
    # Keep interrupted temporary versions as diagnostic evidence.
    temporary = (temporary_directory or path.parent) / (path.name + '.' + uuid.uuid4().hex + '.tmp')
    raw = canonical_bytes(value)
    from .allocation_members import member_effect
    with member_effect(path, temporary):
        with resource_file(temporary), temporary.open('xb') as stream:
            os.chmod(temporary, 0o600)
            stream.write(raw)
            stream.flush()
            if durable:
                sync_file(stream.fileno())
        os.replace(temporary, path)
        if durable:
            sync_directory(path.parent)
            if temporary.parent != path.parent:
                sync_directory(temporary.parent)


def _ro(path):
    connection = job_connect(path.as_uri() + '?mode=ro&immutable=1', uri=True)
    connection.execute('PRAGMA cache_size=-2048')
    connection.execute('PRAGMA temp_store=FILE')
    connection.execute('PRAGMA mmap_size=0')
    return connection


def _identity(info):
    return [str(value) for value in (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)]


def _replaceable_projection(path):
    # execution.checkpoint publishes these derived views with os.replace().
    # The admitted initial checkpoint is recovered separately from sealed CAS.
    parts = path.split('/')
    return len(parts) == 3 and parts[0] == 'model-runs' and parts[2] in {'checkpoint.json', 'continuation.json'}


class Capture:
    def make_directory(self, target):
        from .allocation_members import member_effect
        with member_effect(target):
            target.mkdir(parents=True, exist_ok=True, mode=0o700)

    @contextmanager
    def working_file(self, path, *, sqlite=False):
        """Each writer owns its registration, including nested projections.

        `temporary` is diagnostic only. A sibling must never unregister an open
        writer. Failed bytes transfer into retained work until reconciliation;
        successful rename transfers them into payload in publish_file().
        """
        previous = self.temporary
        self.temporary = path
        job = self.resources
        paths = job.register(path, sqlite=sqlite) if job is not None else [path]
        try:
            check_resources()
            yield
        finally:
            try:
                for member in paths:
                    try:
                        size = member.stat().st_size
                    except FileNotFoundError:
                        continue
                    self.work_extra_bytes += size
                    if job is not None:
                        job.retained_work_bytes += size
            finally:
                if job is not None:
                    job.unregister(paths)
                self.temporary = previous

    def publish_file(self, temporary, target, size):
        # Charge the complete temporary before removing it from spool custody.
        # Rename and counter transfer have no intervening poll or yielding call.
        if self.resources is not None:
            self.resources.poll(force=True)
        previous = target.stat().st_size if target.exists() else 0
        from .allocation_members import member_effect
        with member_effect(target):
            target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            os.replace(temporary, target)
        self.payload_bytes += size - previous

    def __init__(self, source, backup, resume, config, rows, reason, revision, *, payload_scratch=None):
        self.source, self.backup = source, backup
        self.config, self.rows = config, rows
        self.started = time.monotonic()
        self.deadline = self.started + config.deadline_seconds
        self.last_status = 0.0
        self.active = None
        self.wal_bytes = 0
        self.db_progress = {}
        self.complete = self.total_files = self.complete_bytes = self.payload_bytes = self.work_extra_bytes = 0
        # Reconciliation restores generation totals, not work done under this
        # process's timer. Rehashing retained completions earns no new copy rate.
        self.newly_completed_files = self.newly_completed_bytes = 0
        self.temporary = None
        self.reconciled_at = None
        self.resources = current_resources()
        source_stat, db_stat = source.stat(), (source / 'lattice.sqlite3').stat()
        binding = {'producer_sha256': _producer(), 'source': str(source),
                   'source_identity': [source_stat.st_dev, source_stat.st_ino, db_stat.st_dev, db_stat.st_ino],
                   'config': asdict(config), 'row_limits': asdict(rows), 'reason': reason, 'source_revision': revision}
        if resume is None:
            token = uuid.uuid4().hex
            self.staging = backup / ('.lattice-online-' + token)
            self.work = backup / (self.staging.name + '.work')
            self.work.mkdir(mode=0o700)
            if payload_scratch is not None:
                payload_scratch.claim(self.staging, 'capture')
            self.make_directory(self.staging)
            if payload_scratch is not None:
                payload_scratch.created(self.staging)
            sync_directory(backup)
            fresh = True
        else:
            if resume.is_symlink():
                raise OSError('online resume path is redirected')
            self.staging = resume.absolute()
            if self.staging.parent != backup or not self.staging.name.startswith('.lattice-online-'):
                raise OSError('online resume requires an exact online staging generation; legacy attempts are unqualified')
            self.work = backup / (self.staging.name + '.work')
            fresh = False
            if self.work.is_symlink() or not (self.work / 'state.sqlite3').is_file():
                raise OSError('online resume is missing qualified generation state')
        state_path = self.work / 'state.sqlite3'
        if state_path.is_symlink():
            raise OSError('online capture state is redirected')
        if not fresh:
            from .allocation_members import reenter_capture
            reenter_capture(self.staging)
        if self.resources is not None:
            self.resources.directory = self.work / 'spools'
            self.resources.directory.mkdir(mode=0o700, exist_ok=True)
        self.db = job_connect(state_path, spool=True)
        self._status_paths = self.resources.register(self.work / 'status.json') if self.resources is not None else None
        try:
            os.chmod(state_path, 0o600)
            self.db.execute('PRAGMA cache_size=-2048')
            self.db.execute('PRAGMA temp_store=FILE')
            self.db.execute('PRAGMA mmap_size=0')
            self.db.execute('PRAGMA synchronous=FULL')
            self.db.execute('PRAGMA fullfsync=ON')
            self.db.execute('PRAGMA temp.cache_size=-2048')
            self.db.execute('PRAGMA journal_mode=DELETE')
            if fresh:
                self.db.executescript('''
                    CREATE TABLE meta(key TEXT PRIMARY KEY,value BLOB NOT NULL);
                    CREATE TABLE files(path TEXT PRIMARY KEY,kind TEXT NOT NULL,identity BLOB,observed_at TEXT NOT NULL,
                                       sha256 TEXT,byte_count INTEGER,completed_at TEXT,source_path TEXT,copy_observation BLOB);
                    CREATE TABLE refs(digest TEXT PRIMARY KEY);
                    CREATE TABLE events(id INTEGER PRIMARY KEY,at TEXT NOT NULL,phase TEXT NOT NULL,detail BLOB);
                ''')
                self.put('binding', binding)
                self.put('artifact_id', 'artifact:' + str(uuid.uuid4()))
                self.put('created_at', stamp())
                self.put('final', str(backup / (self.get('created_at') + '-' + self.get('artifact_id')[9:21])))
                self.put('phase', 'sealing')
                self.db.commit()
                self.barrier()
            elif self.get('binding') != binding:
                self.db.close()
                raise OSError('online resume code/config/source generation binding differs')
            self.reconcile()
        except BaseException as error:
            self.db.close()
            if self._status_paths is not None:
                self.resources.unregister(self._status_paths)
                self._status_paths = None
            error.add_note(f"Uninitialized capture state retained at {self.work}; no completed generation claimed")
            raise

    def get(self, key, default=None):
        row = self.db.execute('SELECT value FROM meta WHERE key=?', (key,)).fetchone()
        return strict_json_loads(row[0]) if row else default

    def put(self, key, value):
        self.db.execute('INSERT OR REPLACE INTO meta VALUES(?,?)', (key, canonical_bytes(value)))

    def barrier(self):
        # FULL + fullfsync uses SQLite's VFS synchronization for the state
        # transaction. It does not flush unrelated payloads: sync_checkpoint
        # must precede inserting completion rows. The directory barrier also
        # persists DELETE-journal removal; no duplicate state-file flush.
        self.db.commit()
        sync_directory(self.work)

    def reconcile(self):
        """Independent phase-boundary censuses; ordinary status is constant work."""
        self.complete, self.total_files, self.complete_bytes = self.db.execute("SELECT coalesce(sum(completed_at IS NOT NULL),0),count(*),coalesce(sum(CASE WHEN completed_at IS NOT NULL THEN byte_count ELSE 0 END),0) FROM files WHERE kind='file'").fetchone()
        self.payload_bytes = self.work_extra_bytes = 0
        if self.resources is not None:
            self.resources.retained_work_bytes = 0
        root = self.staging if self.staging.exists() else Path(self.get('final'))
        for directory in (root, self.work):
            if directory.exists():
                with SnapshotIndex(limits=self.rows) as census:
                    for relative, kind in census.walk(directory):
                        if kind == 'file':
                            size = (directory / relative).stat().st_size
                            if directory == root:
                                self.payload_bytes += size
                            elif relative not in {'state.sqlite3', 'state.sqlite3-journal', 'status.json'} and not (self.resources is not None and directory / relative in self.resources.paths):
                                self.work_extra_bytes += size
                                if self.resources is not None:
                                    self.resources.retained_work_bytes = self.work_extra_bytes
        if self.resources is not None:
            self.resources.retained_work_bytes = self.work_extra_bytes
        self.reconciled_at = stamp()

    def resource_bytes(self):
        if self.resources is not None:
            # All active temporary writers count, including inventory and
            # materialization outside the nested-index directory. sample()
            # deduplicates by inode; these remain explicitly partial metrics.
            self.resources.sample()
            work = (self.resources.retained_work_bytes + self.resources.known_bytes
                    + (self.resources.anonymous_bytes or 0))
            return self.payload_bytes + work, work
        work = self.work_extra_bytes
        for name in ('state.sqlite3', 'state.sqlite3-journal', 'status.json'):
            try:
                work += (self.work / name).stat().st_size
            except FileNotFoundError:
                pass
        if self.temporary is not None:
            try:
                work += self.temporary.stat().st_size
            except FileNotFoundError:
                pass
        return self.payload_bytes + work, work

    def check(self, *, force=False):
        check_resources()
        if time.monotonic() > self.deadline:
            raise SnapshotResourceRefusal('online capture deadline exceeded; completed units retained')
        wal = self.source / 'lattice.sqlite3-wal'
        try:
            self.wal_bytes = wal.stat().st_size
        except FileNotFoundError:
            self.wal_bytes = 0
        if self.wal_bytes > self.config.max_wal_bytes:
            raise SnapshotResourceRefusal('online capture source WAL budget exceeded')
        if shutil.disk_usage(self.backup).free < self.config.min_free_bytes:
            raise SnapshotResourceRefusal('online capture free disk budget exceeded')
        if force or time.monotonic() - self.last_status > 0.5:
            self.status(durable=force)

    def status(self, *, durable=False, enforce=True):
        complete, count, total_bytes = self.complete, self.total_files, self.complete_bytes
        elapsed = time.monotonic() - self.started
        complete = complete or 0
        stage_bytes, spool_bytes = self.resource_bytes()
        state = {'artifact_id': self.get('artifact_id'), 'staging': str(self.staging), 'final': self.get('final'),
                 'phase': self.get('phase'), 'active': self.active, 'completed_files': complete,
                 'remaining_files': count - complete, 'failed': self.get('failure'),
                 'latest_durable_checkpoint': self.get('checkpoint'), 'latest_result': self.get('sealed'),
                 'elapsed_seconds': elapsed, 'completed_bytes': total_bytes,
                 'newly_completed_files': self.newly_completed_files, 'newly_completed_bytes': self.newly_completed_bytes,
                 'files_per_second': self.newly_completed_files / elapsed if elapsed else None,
                 'files_per_second_basis': 'new durable file completions over this process elapsed time; retained/revalidated units excluded',
                 'eta_seconds': None, 'eta_basis': 'resumed validation and interval growth prevent a qualified estimate',
                 'wal_bytes': self.wal_bytes, 'staging_bytes': stage_bytes, 'spool_bytes': spool_bytes,
                 'spool_bytes_complete': False, 'staging_bytes_complete': False,
                 'resource_census_at': self.reconciled_at, 'resource_basis': 'incremental payload, sampled known files and process anonymous spill; phase-boundary census; no hard total-job cap',
                 'resources': self.resources.metrics() if self.resources is not None else None,
                 'sealed_epoch': self.get('sealed_epoch'), 'sealed_at_utc': self.get('sealed_at_utc'),
                 'recovery_boundary_time_basis': self.get('sealed_clock_basis', 'legacy local timestamp; epoch/timezone unknown'),
                 'free_disk_bytes': shutil.disk_usage(self.backup).free, 'cpu_seconds': time.process_time(),
                 'peak_rss': resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                 'peak_rss_unit': 'bytes' if sys.platform == 'darwin' else 'KiB', 'sqlite': self.db_progress,
                 'updated_at': stamp()}
        _atomic(self.work / 'status.json', state, durable=durable)
        self.last_status = time.monotonic()
        if enforce and (stage_bytes > self.config.max_staging_bytes or spool_bytes > self.config.max_spool_bytes):
            raise SnapshotResourceRefusal('online capture staging/spool disk budget exceeded')

    def phase(self, phase):
        self.put('phase', phase)
        self.db.execute('INSERT INTO events(at,phase,detail) VALUES(?,?,?)', (stamp(), phase, canonical_bytes({'active': self.active})))
        self.barrier()
        self.reconcile()
        self.check(force=True)

    def seal(self):
        database = self.staging / 'lattice.sqlite3'
        sealed = self.get('sealed')
        if sealed:
            if _hash(database, self.check) != (sealed['sha256'], sealed['byte_count']):
                raise OSError('sealed database changed; exact generation cannot resume')
            return
        self.phase('sealing')
        candidate = self.work / ('database-' + uuid.uuid4().hex + '.sqlite3')
        with self.working_file(candidate, sqlite=True):
            # WAL permits a stable historical reader while other connections
            # commit. Without one, commits can restart every backup batch.
            reader = sqlite3.connect((self.source / 'lattice.sqlite3').as_uri() + '?mode=ro', uri=True,
                                     timeout=self.config.busy_seconds)
            target = sqlite3.connect(candidate)
            os.chmod(candidate, 0o600)
            previous = None
            restarts = callbacks = 0
            sealed_epoch = None
            completed = False
            clock_basis = 'wall-clock observation at successful SQLite Backup API completion; wall-clock adjustments may affect age'
            def progress(status, remaining, total):
                nonlocal previous, restarts, callbacks, sealed_epoch, completed
                if status == sqlite3.SQLITE_DONE:
                    completed = True
                    if sealed_epoch is None:
                        sealed_epoch = time.time()
                callbacks += 1
                if previous is not None and remaining > previous:
                    restarts += 1
                previous = remaining
                self.db_progress = {'status': status, 'remaining_pages': remaining, 'total_pages': total,
                                    'restarts': restarts, 'callbacks': callbacks}
                if restarts > self.config.max_restarts:
                    raise SnapshotResourceRefusal('online SQLite restart budget exceeded')
                if candidate.stat().st_size > self.config.max_staging_bytes:
                    raise SnapshotResourceRefusal('online SQLite staging budget exceeded')
                self.check()
            try:
                reader.execute('PRAGMA cache_size=-2048')
                reader.execute('PRAGMA mmap_size=0')
                target.execute('PRAGMA cache_size=-2048')
                target.execute('PRAGMA temp_store=FILE')
                # BEGIN is deferred: force a database read before copying.
                # Timestamp before acquisition conservatively includes its wait;
                # completing the copy must never rejuvenate this recovery point.
                boundary_epoch = time.time()
                reader.execute('BEGIN')
                reader.execute('SELECT rootpage FROM sqlite_schema LIMIT 1').fetchone()
                if reader.execute('PRAGMA journal_mode').fetchone()[0].lower() == 'wal':
                    sealed_epoch = boundary_epoch
                    clock_basis = 'wall-clock observation before acquiring SQLite WAL read snapshot; conservative recovery age; wall-clock adjustments may affect age'
                else:
                    # A rollback-journal read lock would block writer commits
                    # throughout bulk copy. Preserve incremental locking there.
                    reader.rollback()
                reader.backup(target, pages=self.config.pages, progress=progress, sleep=self.config.busy_seconds)
                target.commit()
                if not completed or sealed_epoch is None:
                    raise OSError('SQLite Backup API did not expose a successful seal boundary')
            except sqlite3.OperationalError as error:
                if getattr(error, 'sqlite_errorcode', None) in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED}:
                    raise SnapshotResourceRefusal('online SQLite busy refusal; retry the same unsealed generation') from error
                raise
            finally:
                target.close()
                reader.close()
            with candidate.open('rb') as stream:
                sync_file(stream.fileno())
            digest, size = _hash(candidate, self.check)
            with closing(_ro(candidate)) as connection:
                if connection.execute('PRAGMA integrity_check').fetchone()[0] != 'ok':
                    raise OSError('sealed SQLite integrity check failed')
                if connection.execute('PRAGMA foreign_key_check').fetchone() is not None:
                    raise OSError('sealed SQLite foreign key check failed')
                from .snapshot import _active_work
                self.put('active_work', _active_work(connection))
                reject_unqualified_active_attempts(connection, self.rows)
                schema = connection.execute("SELECT 1 FROM sqlite_master WHERE name='schema_migrations'").fetchone()
                self.put('schema_version', connection.execute('SELECT coalesce(max(version),0) FROM schema_migrations').fetchone()[0] if schema else 0)
            self.publish_file(candidate, database, size)
        sync_directory(self.staging)
        self.put('sealed', {'path': 'lattice.sqlite3', 'encoding': 'sqlite3', 'sha256': digest, 'byte_count': size})
        self.put('sealed_at', stamp())
        self.put('sealed_epoch', sealed_epoch)
        self.put('sealed_at_utc', datetime.fromtimestamp(sealed_epoch, timezone.utc).strftime('%Y%m%dT%H%M%SZ+00'))
        self.put('sealed_clock_basis', clock_basis)
        self.barrier()

    def remember(self, path, kind, source):
        checked_path(path, self.rows)
        info = source.stat(follow_symlinks=False)
        if not (stat.S_ISDIR(info.st_mode) if kind == 'directory' else stat.S_ISREG(info.st_mode)):
            raise OSError(f'unsupported or redirected retained object: {path}')
        inserted = self.db.execute('INSERT OR IGNORE INTO files(path,kind,identity,observed_at,source_path) VALUES(?,?,?,?,?)',
                        (path, kind, canonical_bytes(_identity(info)), stamp(), str(source))).rowcount
        if kind == 'file':
            self.total_files += inserted

    def census(self):
        if self.get('census_done'):
            return
        self.phase('enumerating-retained-interval')
        with SnapshotIndex(limits=self.rows) as index:
            for name in ROOTS:
                root = self.source / name
                if root.exists() or root.is_symlink():
                    self.remember(name, 'directory', root)
                    for relative, kind in index.walk(root):
                        self.remember(name + '/' + relative, kind, root / relative)
                        self.check()
            token = self.source / 'operator-token'
            if token.exists() or token.is_symlink():
                self.remember('operator-token', 'file', token)
        self.put('census_done', True)
        self.put('census_completed_at', stamp())
        self.barrier()

    def fallback(self, digest):
        from .snapshot_reuse import iter_history
        for previous in iter_history(self.backup):
            path = previous / 'blobs' / digest[:2] / digest
            if not path.is_symlink() and path.is_file() and _hash(path, self.check)[0] == digest:
                return path
        raise OSError(f'missing blob required by sealed Lattice state: {digest}')

    def references(self):
        if self.get('refs_done'):
            return
        self.phase('recovery-membership')
        # Structured roots are admitted from live immutable CAS or hashed historical bytes.
        def resolve(digest):
            path = self.source / 'blobs' / digest[:2] / digest
            return path if path.is_file() and not path.is_symlink() else self.fallback(digest)
        with closing(_ro(self.staging / 'lattice.sqlite3')) as connection:
            for digest in iter_referenced_blob_digests(connection, self.source / 'blobs', limits=self.rows,
                                                      spool_directory=self.work, blob_resolver=resolve):
                self.db.execute('INSERT OR IGNORE INTO refs VALUES(?)', (digest,))
                relative = 'blobs/' + digest[:2] + '/' + digest
                if self.db.execute('SELECT 1 FROM files WHERE path=?', (relative,)).fetchone() is None:
                    self.remember(relative, 'file', resolve(digest))
                self.check()
        self.put('refs_done', True)
        self.barrier()

    def inherited_file(self, relative):
        """Optional externally qualified immutable extent; ordinary capture copies all.

        Repository consumers bind this to an independently verified native root,
        never filesystem metadata. Return (digest, length), or None.
        """
        return None

    def copy_files(self):
        self.phase('copying-finite-extents')
        pending, directories = [], set()
        pending_bytes = 0
        last_checkpoint = time.monotonic()
        def changed_directory(parent):
            while parent != self.staging.parent:
                directories.add(parent)
                parent = parent.parent
        def checkpoint():
            nonlocal pending_bytes, last_checkpoint
            if not pending and not directories:
                return
            # No completion mutation is submitted until the bytes AND their
            # namespace entries have passed the filesystem publication barrier.
            sync_checkpoint(self.staging, [self.staging / row[0] for row in pending], directories)
            # Files and namespace are durable before allocation intent is
            # retired; capture completion is committed only after both.
            settle_publication_group()
            at = stamp()
            try:
                self.db.executemany('UPDATE files SET sha256=?,byte_count=?,completed_at=? WHERE path=?',
                                    ((digest, size, at, relative) for relative, digest, size in pending))
                if pending:
                    self.put('checkpoint', {'path': pending[-1][0], 'batch_files': len(pending), 'byte_count': pending_bytes, 'at': at})
                self.barrier()
            except BaseException:
                # Failure reporting must never commit a partial completion
                # transaction. A successfully committed batch remains valid.
                self.db.rollback()
                raise
            self.complete += len(pending)
            self.complete_bytes += pending_bytes
            self.newly_completed_files += len(pending)
            self.newly_completed_bytes += pending_bytes
            pending.clear()
            directories.clear()
            pending_bytes = 0
            last_checkpoint = time.monotonic()
        from .allocation_members import PUBLICATION_MEMBERS, publication_group, settle_publication_group
        cursor = self.db.execute('SELECT path,kind,identity,sha256,byte_count,completed_at,source_path FROM files ORDER BY path')
        # Only this bounded, already known cursor window is predeclared. Byte
        # and time checkpoints may settle subsets while later intents stay live.
        while batch := list(islice(cursor, min(self.config.checkpoint_files, PUBLICATION_MEMBERS))):
            with publication_group(self.staging/row[0] for row in batch):
                for relative, kind, raw_identity, expected_sha, expected_size, complete, source_path in batch:
                    self.active = relative
                    target = self.staging / relative
                    if kind == 'directory':
                        self.make_directory(target)
                        changed_directory(target)
                        if len(directories) >= self.config.checkpoint_files * self.rows.path_depth:
                            checkpoint()
                        continue
                    inherited = self.inherited_file(relative)
                    if inherited is not None:
                        # The inherited member remains in native custody, not staging.
                        # Mutable diagnostics must never use this seam.
                        if _address(relative) != inherited[0]:
                            raise OSError('only exact immutable CAS extents may be inherited')
                        self.db.execute('UPDATE files SET sha256=?,byte_count=?,completed_at=? WHERE path=?',
                                        (*inherited, stamp(), relative))
                        continue
                    if complete:
                        if target.is_symlink() or _hash(target, self.check) != (expected_sha, expected_size):
                            raise OSError(f'completed retained unit changed: {relative}')
                        continue
                    expected = strict_json_loads(raw_identity)
                    expected_address = _address(relative)
                    source = Path(source_path)
                    if not source.exists() and expected_address:
                        source = self.fallback(expected_address)
                        expected = _identity(source.stat())
                    self.check()
                    temporary = self.work / ('extent-' + uuid.uuid4().hex)
                    with self.working_file(temporary):
                        options = {}
                        if _replaceable_projection(relative):
                            def observe(identity):
                                # Preserve the original census identity. This records a
                                # new interval observation, never recovery of lost bytes.
                                self.db.execute('UPDATE files SET copy_observation=? WHERE path=?',
                                                (canonical_bytes({'semantics': 'opened-replaceable-projection',
                                                                  'source_identity': identity, 'observed_at': stamp(),
                                                                  'census_version_claimed': False}), relative))
                            options['observe'] = observe
                        digest, size = copy_extent(source, temporary, expected, self.check, expected_sha=expected_address, durable=False, **options)
                        if target.exists() and target.is_symlink():
                            raise OSError(f'retained target is redirected: {relative}')
                        self.publish_file(temporary, target, size)
                    changed_directory(target.parent)
                    pending.append((relative, digest, size))
                    pending_bytes += size
                    if len(pending) >= self.config.checkpoint_files or pending_bytes >= self.config.checkpoint_bytes or time.monotonic() - last_checkpoint >= self.config.checkpoint_seconds:
                        checkpoint()
                checkpoint()
        checkpoint()
        self.active = None
        if not self.get('copy_completed_at'):
            self.put('copy_completed_at', stamp())
        self.barrier()

    def streams(self):
        recovery = ({'sha256': digest} for (digest,) in self.db.execute('SELECT digest FROM refs ORDER BY digest'))
        def retained_rows():
            for path, kind, identity, digest, size, observed, complete, observation in self.db.execute('SELECT path,kind,identity,sha256,byte_count,observed_at,completed_at,copy_observation FROM files ORDER BY path'):
                row = {'path': path, 'kind': kind, 'source_identity': strict_json_loads(identity), 'sha256': digest,
                       'byte_count': size, 'observed_at': observed, 'completed_at': complete,
                       'role': 'diagnostic-interval'}
                if observation is not None:
                    row['copy_observation'] = strict_json_loads(observation)
                yield row
        retained = retained_rows()
        descriptors = {}
        for name, items in ((RECOVERY, recovery), (RETAINED, retained)):
            descriptors[name] = write_stream(self, name, items)
        with closing(_ro(self.staging / 'lattice.sqlite3')) as connection:
            descriptors[EXECUTIONS] = write_stream(self, EXECUTIONS, execution_rows(connection, self.rows))
            descriptors[ADMISSIONS] = write_stream(self, ADMISSIONS, admission_rows(
                connection, self.staging, self.rows, capture=self, check=self.check))
        return descriptors

    def publish(self):
        from .snapshot import _write_inventory, iter_inventory
        self.phase('validating')
        streams = self.streams()
        # Metadata streams are intentionally inventory members, independently hashed.
        temp_root = self.work / ('inventory-' + uuid.uuid4().hex)
        temp_root.mkdir(mode=0o700)
        inventory = _write_inventory(temp_root, iter_inventory(self.staging, limits=self.rows), limits=self.rows)
        inventory_path = self.staging / 'inventory.jsonl'
        self.publish_file(temp_root / 'inventory.jsonl', inventory_path, inventory['byte_count'])
        binding = self.get('binding')
        sealed = self.get('sealed')
        envelope = generated_object(kind='lattice-backup', schema_name='lattice-backup', schema_version=5,
                    subject='lattice:canonical-runtime-state', role='snapshot', artifact_id=self.get('artifact_id'),
                    generated_at=self.get('created_at'), sources=[
                        {'ref': 'snapshot:lattice.sqlite3', 'revision': None, 'sha256': sealed['sha256']},
                        {'ref': 'snapshot:inventory.jsonl', 'revision': None, 'sha256': inventory['sha256']},
                        {'ref': 'lattice:online-producer', 'revision': binding['producer_sha256'], 'sha256': None},
                        {'ref': 'lattice:online-config', 'revision': None, 'sha256': hashlib.sha256(canonical_bytes(binding)).hexdigest()}])
        manifest = {'contract_version': 'LatticeBackup/5.0', 'generated_object': envelope,
                    'reason': binding['reason'], 'source_data_root': str(self.source), 'generation_binding': binding,
                    'database': sealed, 'inventory': inventory, 'streams': streams,
                    'schema_version': self.get('schema_version'), 'active_work': self.get('active_work'),
                    'capture': {'semantics': 'sealed-sqlite-and-interval-retention', 'sealed_at': self.get('sealed_at'),
                                'sealed_epoch': self.get('sealed_epoch'), 'sealed_at_utc': self.get('sealed_at_utc'),
                                'sealed_clock_basis': self.get('sealed_clock_basis'),
                                'retained_started_at': self.get('created_at'), 'census_completed_at': self.get('census_completed_at'),
                                'retained_completed_at': self.get('copy_completed_at'), 'concurrent_creations_exhaustive': False,
                                'raw_history_accepted': False, 'native_continuation_qualified': False,
                                'admission_contract': ADMISSION_CONTRACT}}
        # Manifest is last. A crash after this write is recoverable by revalidation.
        _atomic(self.staging / 'snapshot.json', manifest, temporary_directory=self.work)
        self.reconcile()
        self.check(force=True)
        verify_online_snapshot(self.staging, manifest, limits=self.rows, check=self.check)
        sync_tree_directories(self.staging)
        self.put('manifest_sha256', _hash(self.staging / 'snapshot.json')[0])
        self.phase('publishing')
        final = Path(self.get('final'))
        if final.exists():
            raise FileExistsError(final)
        from .backup_allocation import current
        members = getattr(current(), 'member_accounting', None)
        if members is not None and members.owner(self.staging) is not None:
            raise OSError('incremental tree final rename requires a qualified alias transition')
        os.rename(self.staging, final)
        sync_directory(self.backup)
        self.put('phase', 'complete')
        self.put('failure', None)
        self.barrier()
        self.status(durable=True)
        return final


def _address(path):
    parts = path.split('/')
    if len(parts) == 3 and parts[0] == 'blobs' and len(parts[2]) == 64 and parts[1] == parts[2][:2] and all(c in '0123456789abcdef' for c in parts[2]):
        return parts[2]
    return None


@lru_cache(maxsize=1)
def _clone_operation():
    # ctypes function/library objects refer to each other. Bind once rather
    # than generating a new cycle for every retained file.
    clone = ctypes.CDLL(None, use_errno=True).fclonefileat
    clone.argtypes = (ctypes.c_int, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint32)
    clone.restype = ctypes.c_int
    return clone


def _try_clone_extent(descriptor, target):
    """Clone the admitted open inode, never re-resolve the mutable source path.

    Apple's clonefile(2) specifies atomic creation and independent later writes.
    fclonefileat is the descriptor-taking variant (MacOSX15.5 SDK). Errors that
    represent unsupported volumes/sandbox permissions permit ordinary copying;
    real I/O and capacity failures remain visible, with no destructive cleanup.
    """
    if sys.platform != 'darwin':
        return False
    if _clone_operation()(descriptor, -2, os.fsencode(target), 0x0002) == 0:  # AT_FDCWD, CLONE_NOOWNERCOPY
        return True
    error = ctypes.get_errno()
    if error in {errno.EACCES, errno.EPERM, errno.EXDEV, errno.EINVAL, errno.ENOTSUP, errno.ENOSYS} and not target.exists():
        return False
    raise OSError(error, os.strerror(error), target)


def copy_extent(source, target, expected, check, *, expected_sha=None, durable=True, observe=None, require_clone=False, exact_object=False):
    """Copy the opened finite extent; appended bytes are outside this observation.

    Raw files remain diagnostic even if metadata looks stable: in-place writers
    cannot be proven atomic by a stat check. CAS bytes must match their address.
    require_clone refuses unsupported transport before writing a full-copy fallback.
    It does not measure physical savings or bound later copy-on-write growth.
    An explicit observer selects the opened version of a replaceable diagnostic
    projection. It cannot relax a content-addressed extent's identity.
    exact_object additionally requires the whole opened object to retain its
    planned size and metadata through transport, rather than allowing appends.
    """
    if observe is not None and expected_sha is not None:
        raise ValueError('content-addressed extents cannot be reobserved')
    from .backup_allocation import current
    observer = current()
    if observer is not None:
        observer.watch(target)
    expected = [int(value) for value in expected]
    descriptor = os.open(source, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        before = os.fstat(descriptor)
        actual = [int(value) for value in _identity(before)]
        if observe is not None and stat.S_ISREG(before.st_mode):
            expected = actual
            observe(_identity(before))
        if not stat.S_ISREG(before.st_mode) or actual[:2] != expected[:2] or actual[2] < expected[2]:
            raise OSError(f'uncopied historical extent disappeared/replaced/truncated: {source}')
        if exact_object and actual[2] != expected[2]:
            raise OSError(f'logical admission source differs in size: {source}')
        # Same-length changes or shrink/regrowth before opening invalidate the planned version.
        if actual[2] == expected[2] and actual[3:] != expected[3:]:
            raise OSError(f'uncopied historical extent changed: {source}')
        check()
        if _try_clone_extent(descriptor, target):
            os.chmod(target, 0o600)
            with target.open('r+b') as output:
                if os.fstat(output.fileno()).st_size < expected[2]:
                    raise OSError(f'uncopied historical extent truncated while cloning: {source}')
                output.truncate(expected[2])
                if durable:
                    sync_file(output.fileno())
            # Neither clone success nor metadata is content identity. Hash the
            # independent finite clone, and enforce CAS addressing separately.
            digest, size = _hash(target, check)
            if expected_sha is not None and digest != expected_sha:
                raise OSError(f'content-addressed snapshot blob changed: {source}')
            _account_copy(target, size, cloned=True)
            if exact_object and _identity(os.fstat(descriptor)) != _identity(before):
                raise OSError(f'logical admission source differs during transport: {source}')
            return digest, size
        if require_clone:
            raise SnapshotResourceRefusal('independent clone required; full-copy fallback not admitted')
        digest = hashlib.sha256()
        remaining = expected[2]
        with os.fdopen(descriptor, 'rb', closefd=False) as stream, target.open('xb') as output:
            os.chmod(target, 0o600)
            while remaining:
                check()
                block = stream.read(min(1024 * 1024, remaining))
                if not block:
                    raise OSError(f'uncopied historical extent truncated while copying: {source}')
                remaining -= len(block)
                digest.update(block)
                output.write(block)
                check_resources()
            output.flush()
            if durable:
                sync_file(output.fileno())
        if expected_sha is not None and digest.hexdigest() != expected_sha:
            raise OSError(f'content-addressed snapshot blob changed: {source}')
        _account_copy(target, expected[2], cloned=False)
        if exact_object and _identity(os.fstat(descriptor)) != _identity(before):
            raise OSError(f'logical admission source differs during transport: {source}')
        return digest.hexdigest(), expected[2]
    finally:
        os.close(descriptor)
        if observer is not None:
            observer.settle(target)


def _account_copy(target, size, *, cloned):
    if job := current_resources():
        prefix = 'clone' if cloned else 'fallback'
        job.copy_counts[prefix + '_files'] += 1
        job.copy_counts[prefix + '_logical_bytes'] += size
        job.copy_counts[prefix + '_reported_blocks_bytes'] += target.stat().st_blocks * 512
        job.poll(force=True)


def write_stream(capture, name, rows):
    temporary = capture.work / (name + '.' + uuid.uuid4().hex)
    digest, size, count = hashlib.sha256(), 0, 0
    with capture.working_file(temporary):
        try:
            with temporary.open('xb') as output:
                os.chmod(temporary, 0o600)
                for item in rows:
                    raw = canonical_bytes(item) + b'\n'
                    if len(raw) > capture.rows.row_bytes:
                        raise SnapshotResourceRefusal('online stream row exceeds byte limit')
                    output.write(raw)
                    digest.update(raw)
                    size += len(raw)
                    count += 1
                    capture.check()
                output.flush()
                sync_file(output.fileno())
            capture.publish_file(temporary, capture.staging / name, size)
            sync_directory(capture.staging)
        finally:
            # A suspended admission iterator can still own a projection writer.
            # Close it at this boundary even when the consumer refuses a row.
            if close := getattr(rows, 'close', None):
                close()
    return {'path': name, 'encoding': 'canonical-jsonl-v1', 'sha256': digest.hexdigest(), 'byte_count': size, 'item_count': count}


def execution_rows(connection, limits):
    from .recovery_references import _admitted_values
    # All execution identities and states are historical, including pending work.
    for table, identifier in (('attempts', 'attempt_id'), ('run_attempts', 'attempt_id'), ('workflow_commands', 'command_id'),
                              ('conversation_rounds', 'round_id'), ('conversation_imports', 'import_id'),
                              ('invocations', 'invocation_id'), ('runs', 'run_id'), ('leases', 'lease_id')):
        if connection.execute("SELECT 1 FROM sqlite_master WHERE name=? AND type='table'", (table,)).fetchone():
            for raw in _admitted_values(connection, table, identifier, limits):
                checked_path(raw, limits)
                state_size, state = connection.execute(f'SELECT octet_length(state), CASE WHEN octet_length(state)<=128 THEN state END FROM "{table}" WHERE "{identifier}"=?', (raw,)).fetchone()
                if state_size > 128:
                    raise SnapshotResourceRefusal('execution state exceeds row budget')
                if not isinstance(state, str) or len(state) > 128:
                    raise SnapshotResourceRefusal('execution state exceeds row budget')
                yield {'table': table, 'id': raw, 'state': state, 'disposition': 'historical-detached'}


def iter_stream(root, descriptor, name, limits):
    if not isinstance(descriptor, dict) or set(descriptor) != {'path', 'encoding', 'sha256', 'byte_count', 'item_count'} or descriptor.get('path') != name or descriptor.get('encoding') != 'canonical-jsonl-v1':
        raise OSError('online stream descriptor malformed')
    if type(descriptor['byte_count']) is not int or descriptor['byte_count'] < 0 or type(descriptor['item_count']) is not int or descriptor['item_count'] < 0:
        raise OSError('online stream counts malformed')
    path = root / name
    if path.is_symlink() or not path.is_file():
        raise OSError('online stream missing or redirected')
    digest, size, count = hashlib.sha256(), 0, 0
    with path.open('rb') as source:
        if os.fstat(source.fileno()).st_size != descriptor['byte_count']:
            raise OSError('online stream descriptor size differs')
        while raw := source.readline(limits.row_bytes + 1):
            if len(raw) > limits.row_bytes:
                raise SnapshotResourceRefusal('online stream row exceeds byte limit')
            if not raw.endswith(b'\n'):
                raise OSError('online stream row unterminated')
            item = strict_json_loads(raw[:-1])
            if canonical_bytes(item) + b'\n' != raw:
                raise OSError('online stream row noncanonical')
            digest.update(raw)
            size += len(raw)
            count += 1
            if size > descriptor['byte_count'] or count > descriptor['item_count']:
                raise OSError('online stream exceeds descriptor')
            yield item
    if (digest.hexdigest(), size, count) != (descriptor['sha256'], descriptor['byte_count'], descriptor['item_count']):
        raise OSError('online stream descriptor differs')


def verify_online_snapshot(root, manifest=None, *, limits=DEFAULT_LIMITS, check=None, resources=None):
    """Use a supplied job context, or inherit the current capture's context."""
    if resources is not None:
        with resources.activate():
            return _verify_online_snapshot(root, manifest, limits=limits, check=check)
    return _verify_online_snapshot(root, manifest, limits=limits, check=check)


def _verify_online_snapshot(root, manifest=None, *, limits=DEFAULT_LIMITS, check=None):
    """Independently derive recovery closure from sealed DB and staged CAS bytes.

    Durable producer completion flags are never a verification oracle.
    """
    from .snapshot import _iter_inventory_rows, iter_snapshot_files
    root = root.resolve(strict=True)
    raw = read_bounded_document(root / 'snapshot.json', limits)
    parsed = strict_json_loads(raw)
    if manifest is not None and parsed != manifest:
        raise OSError('online manifest differs from supplied generation')
    manifest = parsed
    if canonical_bytes(manifest) != raw or manifest.get('contract_version') != 'LatticeBackup/5.0':
        raise OSError('online snapshot manifest is not canonical Backup/5')
    envelope = manifest.get('generated_object')
    validate_generated_object_envelope(envelope)
    if envelope['schema'] != {'name': 'lattice-backup', 'version': 5} or envelope['role'] != 'snapshot' or envelope['kind'] != 'lattice-backup' or envelope['subject'] != 'lattice:canonical-runtime-state' or envelope['producer']['name'] != 'lattice':
        raise OSError('online generated object contract differs')
    database = manifest.get('database', {})
    if database.get('path') != 'lattice.sqlite3' or database.get('encoding') != 'sqlite3' or _hash(root / 'lattice.sqlite3', check) != (database.get('sha256'), database.get('byte_count')):
        raise OSError('online sealed database identity differs')
    binding = manifest.get('generation_binding')
    expected_sources = [
        {'ref': 'snapshot:lattice.sqlite3', 'revision': None, 'sha256': database['sha256']},
        {'ref': 'snapshot:inventory.jsonl', 'revision': None, 'sha256': manifest['inventory']['sha256']},
        {'ref': 'lattice:online-producer', 'revision': binding['producer_sha256'], 'sha256': None},
        {'ref': 'lattice:online-config', 'revision': None, 'sha256': hashlib.sha256(canonical_bytes(binding)).hexdigest()}]
    if envelope['sources'] != expected_sources:
        raise OSError('online generated object source binding differs')
    capture = manifest.get('capture', {})
    # Old local timestamps stay historical strings. Never infer their timezone.
    if 'sealed_epoch' in capture or 'sealed_at_utc' in capture:
        epoch, utc = capture.get('sealed_epoch'), capture.get('sealed_at_utc')
        if type(epoch) not in (float, int) or not 0 < epoch < float('inf') or not isinstance(utc, str):
            raise OSError('online recovery boundary epoch/UTC invalid')
        try:
            expected_utc = datetime.fromtimestamp(epoch, timezone.utc).strftime('%Y%m%dT%H%M%SZ+00')
        except (ValueError, OverflowError, OSError) as error:
            raise OSError('online recovery boundary epoch/UTC invalid') from error
        if expected_utc != utc:
            raise OSError('online recovery boundary epoch/UTC differs')
    if capture.get('raw_history_accepted') is not False or capture.get('native_continuation_qualified') is not False or capture.get('concurrent_creations_exhaustive') is not False or capture.get('semantics') != 'sealed-sqlite-and-interval-retention':
        raise OSError('online retained interval cannot qualify accepted history')
    with SnapshotIndex(limits=limits) as index:
        db = index.connection
        for item in _iter_inventory_rows(root, manifest, limits=limits):
            index.add('declared', item)
        for path in iter_snapshot_files(root, limits=limits):
            sha, size = _hash(path, check)
            address = _address(path.relative_to(root).as_posix())
            if address is not None and sha != address:
                raise OSError('content-addressed retained bytes differ')
            index.add('actual', {'path': path.relative_to(root).as_posix(), 'sha256': sha, 'byte_count': size, 'mode': stat.S_IMODE(path.stat().st_mode)})
        index.prove_membership()
        db.executescript('CREATE TABLE required(digest TEXT PRIMARY KEY); CREATE TABLE listed(digest TEXT PRIMARY KEY); CREATE TABLE retained(path TEXT PRIMARY KEY); CREATE TABLE executions(kind TEXT,id TEXT,state TEXT,PRIMARY KEY(kind,id));')
        streams = manifest.get('streams', {})
        has_admissions = ADMISSIONS in streams
        if capture.get('admission_contract') is not None and not has_admissions:
            raise OSError('online declared admission stream missing')
        if set(streams) != CONTROL_STREAMS | ({ADMISSIONS} if has_admissions else set()):
            raise OSError('online membership stream missing')
        try:
            for row in iter_stream(root, streams[RECOVERY], RECOVERY, limits):
                if not isinstance(row, dict) or set(row) != {'sha256'} or not _address('blobs/' + str(row['sha256'])[:2] + '/' + str(row['sha256'])):
                    raise OSError('invalid recovery membership row')
                db.execute('INSERT INTO listed VALUES(?)', (row['sha256'],))
            for row in iter_stream(root, streams[RETAINED], RETAINED, limits):
                path = checked_path(row['path'], limits)
                if row.get('role') != 'diagnostic-interval' or row.get('kind') not in {'file', 'directory'} or (path.split('/')[0] not in {*ROOTS, 'operator-token'}):
                    raise OSError('invalid retained interval row')
                db.execute('INSERT INTO retained VALUES(?)', (path,))
                if row['kind'] == 'directory' and (not (root / path).is_dir() or (root / path).is_symlink()):
                    raise OSError('retained directory missing/redirected')
                if row['kind'] == 'file':
                    observation = row.get('copy_observation')
                    if observation is not None:
                        identity = observation.get('source_identity') if isinstance(observation, dict) else None
                        if (not isinstance(observation, dict) or not _replaceable_projection(path) or observation.get('semantics') != 'opened-replaceable-projection'
                                or observation.get('census_version_claimed') is not False
                                or not isinstance(observation.get('observed_at'), str)
                                or not isinstance(identity, list) or len(identity) != 5
                                or any(not isinstance(value, str) or not value.isdecimal() for value in identity)
                                or int(identity[2]) != row['byte_count']):
                            raise OSError('invalid replaceable projection observation')
                    actual = db.execute('SELECT sha256,byte_count FROM actual WHERE path=?', (path,)).fetchone()
                    if actual != (row['sha256'], row['byte_count']):
                        raise OSError('retained interval identity differs')
            for row in iter_stream(root, streams[EXECUTIONS], EXECUTIONS, limits):
                if row.get('disposition') != 'historical-detached':
                    raise OSError('online execution cannot be accepted as live')
                db.execute('INSERT INTO executions VALUES(?,?,?)', (row['table'], row['id'], row['state']))
        except sqlite3.IntegrityError as error:
            raise OSError('duplicate online membership row') from error
        with closing(_ro(root / 'lattice.sqlite3')) as sealed:
            if not has_admissions:
                reject_unqualified_active_attempts(sealed, limits, legacy_only=True)
            else:
                if capture.get('admission_contract') != ADMISSION_CONTRACT:
                    raise OSError('online admission contract missing/different')
                db.execute('CREATE TABLE projections(path TEXT PRIMARY KEY)')
                expected = admission_rows(sealed, root, limits, check=check)
                declared = iter_stream(root, streams[ADMISSIONS], ADMISSIONS, limits)
                sentinel = object()
                for wanted, observed in zip_longest(expected, declared, fillvalue=sentinel):
                    if wanted != observed:
                        raise OSError('online admitted prefix membership omitted/substituted/extra')
                    projection = wanted.get('projection')
                    if projection:
                        path = checked_path(projection['path'], limits)
                        actual = db.execute('SELECT sha256,byte_count FROM actual WHERE path=?', (path,)).fetchone()
                        if actual != (projection['sha256'], projection['byte_count']):
                            raise OSError('online canonical journal projection missing/corrupt')
                        db.execute('INSERT INTO projections VALUES(?)', (path,))
            extra = db.execute("SELECT path FROM actual WHERE path NOT IN ('lattice.sqlite3',?,?,?,?) AND NOT EXISTS (SELECT 1 FROM retained WHERE retained.path=actual.path) " + ("AND NOT EXISTS (SELECT 1 FROM projections WHERE projections.path=actual.path) " if has_admissions else "") + 'LIMIT 1', (RECOVERY, RETAINED, EXECUTIONS, ADMISSIONS if has_admissions else EXECUTIONS)).fetchone()
            if extra:
                raise OSError('retained interval/projection membership omitted')
            if sealed.execute('PRAGMA integrity_check').fetchone()[0] != 'ok' or sealed.execute('PRAGMA foreign_key_check').fetchone() is not None:
                raise OSError('online sealed SQLite integrity/foreign key failure')
            for digest in iter_referenced_blob_digests(sealed, root / 'blobs', limits=limits):
                if check:
                    check()
                db.execute('INSERT INTO required VALUES(?)', (digest,))
                actual = db.execute('SELECT sha256 FROM actual WHERE path=?', ('blobs/' + digest[:2] + '/' + digest,)).fetchone()
                if actual != (digest,):
                    raise OSError(f'online recovery closure missing/corrupt: {digest}')
            count = 0
            for row in execution_rows(sealed, limits):
                count += 1
                if db.execute('SELECT state FROM executions WHERE kind=? AND id=?', (row['table'], row['id'])).fetchone() != (row['state'],):
                    raise OSError('online historical execution membership omitted/different')
            if count != db.execute('SELECT count(*) FROM executions').fetchone()[0]:
                raise OSError('online historical execution membership extra')
        if db.execute('SELECT digest FROM required EXCEPT SELECT digest FROM listed').fetchone() or db.execute('SELECT digest FROM listed EXCEPT SELECT digest FROM required').fetchone():
            raise OSError('online recovery membership omitted/extra')
    return manifest


def create_online_snapshot(data_root: Path, *, backup_root: Path | None = None, reason: str,
                           source_revision: str | None = None, resume: Path | None = None,
                           limits: CaptureLimits = CaptureLimits(), row_limits: InventoryLimits = DEFAULT_LIMITS,
                           resources: JobResources | None = None, cancel=None, publication_check=None) -> Path:
    """Cooperative job context spans ALL nested capture/verification spools.

    ``cancel`` returns true to stop; a supervisor still owns process termination
    for blocking kernel I/O. Resources are observational/sampled, not a quota VFS.
    """
    if resources is not None and cancel is not None:
        raise ValueError('put cancellation on the supplied resource context')
    if resources is not None and resources.max_spool_bytes != limits.max_spool_bytes:
        raise ValueError('job and capture spool budgets must match the bound configuration')
    job = resources or JobResources(max_spool_bytes=limits.max_spool_bytes,
                                   deadline=time.monotonic() + limits.deadline_seconds, cancel=cancel)
    deadline = time.monotonic() + limits.deadline_seconds
    job.deadline = min(job.deadline, deadline) if job.deadline is not None else deadline
    with job.activate():
        return _create_online_snapshot(data_root, backup_root=backup_root, reason=reason,
            source_revision=source_revision, resume=resume, limits=limits, row_limits=row_limits,
            publication_check=publication_check)


def _create_online_snapshot(data_root: Path, *, backup_root: Path | None = None, reason: str,
                           source_revision: str | None = None, resume: Path | None = None,
                           limits: CaptureLimits = CaptureLimits(), row_limits: InventoryLimits = DEFAULT_LIMITS,
                           publication_check=None) -> Path:
    """Explicit source API. Default CLI/installer/guarded capture stay unchanged."""
    source = data_root.expanduser().resolve(strict=True)
    database = source / 'lattice.sqlite3'
    if database.is_symlink() or not database.is_file():
        raise OSError('online source database missing or redirected')
    backup = (backup_root or source / 'backups').expanduser().absolute()
    if backup.is_symlink() or any(backup == source / name or backup.is_relative_to(source / name) for name in ROOTS):
        raise OSError('online backup root is redirected or inside retained content')
    backup.mkdir(parents=True, exist_ok=True, mode=0o700)
    backup = backup.resolve()
    if any(backup == source / name or backup.is_relative_to(source / name) for name in ROOTS):
        raise OSError('online backup resolves inside retained content')
    descriptor = os.open(source / 'snapshot-maintenance.lock', os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    capture = None
    try:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise RuntimeError('another snapshot is active') from error
        capture = Capture(source, backup, resume, limits, row_limits, reason, source_revision)
        final = Path(capture.get('final'))
        if final.exists():
            # Crash after rename and before completion state is not a new generation.
            result = verify_online_snapshot(final, limits=row_limits, check=capture.check)
            if result['generated_object']['artifact_id'] != capture.get('artifact_id') or _hash(final / 'snapshot.json')[0] != capture.get('manifest_sha256'):
                raise OSError('published generation identity differs from resume state')
            sync_directory(backup)
            capture.put('phase', 'complete')
            capture.put('failure', None)
            capture.barrier()
            capture.status(durable=True)
            if publication_check is not None:
                publication_check(final)
            return final
        capture.put('failure', None)
        capture.seal()
        capture.census()
        capture.references()
        capture.copy_files()
        published = capture.publish()
        # The capture owns this existing maintenance lease. A consumer may
        # verify the immutable publication before releasing handover exclusion;
        # it must never recursively acquire the source lock or reserve its DB.
        if publication_check is not None:
            publication_check(published)
        return published
    except BaseException as error:
        if capture is not None:
            with current_resources().reporting():
                try:
                    capture.put('failure', {'type': type(error).__name__, 'message': str(error), 'at': stamp(), 'active': capture.active})
                    capture.put('phase', 'failed')
                    capture.barrier()
                    capture.complete, capture.total_files, capture.complete_bytes = capture.db.execute(
                        "SELECT coalesce(sum(completed_at IS NOT NULL),0),count(*),coalesce(sum(CASE WHEN completed_at IS NOT NULL THEN byte_count ELSE 0 END),0) FROM files WHERE kind='file'").fetchone()
                    # Failure reporting does not repeat a potentially enormous
                    # census. Known active allocations remain inspectable.
                    capture.status(durable=True, enforce=False)
                except Exception as status_error:
                    error.add_note(f'failure status could not be flushed: {status_error}')
            error.add_note(f'Exact generation and completed units retained at {capture.staging}; state/status at {capture.work}')
        raise
    finally:
        if capture is not None:
            capture.db.close()
            if capture._status_paths is not None:
                capture.resources.unregister(capture._status_paths)
            capture.temporary = None
        os.close(descriptor)


def _present(connection, table):
    return connection.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone() is not None


def _events(connection, subject, identity, kinds, limits):
    placeholders = ','.join('?' for _ in kinds)
    # Admit the record before Python's adapter can allocate/decode it.
    query = f"SELECT seq,event_type,octet_length(payload_json),CASE WHEN octet_length(payload_json)<=? THEN payload_json END FROM events WHERE subject_type=? AND subject_id=? AND event_type IN ({placeholders}) ORDER BY seq"
    for seq, kind, size, raw in connection.execute(query, (limits.document_bytes, subject, identity, *kinds)):
        if size > limits.document_bytes:
            raise SnapshotResourceRefusal(f'admission event exceeds document budget: {identity}/{seq}')
        value = strict_json_loads(raw)
        if not isinstance(value, dict):
            raise OSError(f'admission event is not an object: {identity}/{seq}')
        yield seq, kind, value


def _membership(connection, subject, identity, kind, limits):
    if not _present(connection, 'events'):
        raise OSError(f'active legacy attempts lack admitted evidence boundaries: {identity}')
    records = _events(connection, subject, identity, (kind,), limits)
    first = next(records, None)
    if first is None or next(records, None) is not None:
        raise OSError(f'active attempt requires exactly one {kind} publication: {identity}')
    return first


def _active(connection, table, limits):
    from .recovery_references import _admitted_values
    if _present(connection, table):
        states = "'leased','running'" if table == 'attempts' else "'running','waiting','stopping'"
        for identity in _admitted_values(connection, table, 'attempt_id', limits, f'AND state IN ({states}) ORDER BY attempt_id'):
            checked_path(identity, limits)
            if '/' in identity:
                raise OSError('attempt identity cannot contain a path separator')
            yield identity


def reject_unqualified_active_attempts(connection, limits=DEFAULT_LIMITS, *, legacy_only=False):
    """Only declared, versioned membership can establish a known empty stream.

    This gate does not read CAS or open a live Store connection. Full byte and
    continuity validation follows against the sealed database and captured CAS.
    """
    for table, subject, kind in (('attempts', 'attempt', 'attempt.journal'),
                                ('run_attempts', 'durable-run-attempt', 'durable-run-attempt.process-bound')):
        for identity in _active(connection, table, limits):
            if legacy_only:
                raise OSError('active legacy attempts lack admitted evidence boundaries; online generation refused')
            _, _, value = _membership(connection, subject, identity, kind, limits)
            if table == 'attempts':
                if value.get('evidence_contract') != 'lattice-provider-evidence/1':
                    raise OSError(f'active provider attempt has unsupported/legacy evidence contract: {identity}')
            elif value.get('controls') is None:
                raise OSError(f'active durable attempt lacks immutable controls: {identity}')


def _cas(root, receipt, limits, *, ref_key='content_ref', check=None):
    ref, size = receipt.get(ref_key), receipt.get('byte_count')
    if not isinstance(ref, str) or not ref.startswith('lattice:blob/') or _address('blobs/' + ref[13:15] + '/' + ref[13:]) is None:
        raise OSError('invalid admitted CAS reference')
    digest = ref[13:]
    if type(size) is not int or size < 0:
        raise OSError('invalid admitted CAS byte count')
    if size > limits.document_bytes:
        raise SnapshotResourceRefusal('admitted CAS object exceeds document budget')
    if (ref_key == 'ref' and receipt.get('sha256') != digest) or receipt.get('sha256', digest) != digest:
        raise OSError('admitted CAS digest and reference disagree')
    path = root / 'blobs' / digest[:2] / digest
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(descriptor, 'rb') as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_size != size:
            raise OSError(f'admitted CAS size/type differs: {digest}')
        raw = stream.read(size + 1)
    if check:
        check()
    if len(raw) != size or hashlib.sha256(raw).hexdigest() != digest:
        raise OSError(f'admitted CAS bytes corrupt: {digest}')
    return raw


class _Projection:
    """One recomputable projection at a time; accepted bytes never come from tails."""
    def __init__(self, path, capture):
        self.path, self.capture = path, capture
        self.digest, self.size = hashlib.sha256(), 0
        self.output = None
        self.scope = None
        if capture:
            self.temporary = capture.work / ('projection-' + uuid.uuid4().hex)
            self.scope = capture.working_file(self.temporary)
            try:
                self.scope.__enter__()
                self.output = self.temporary.open('xb')
                os.chmod(self.temporary, 0o600)
            except BaseException:
                self.close()
                raise

    def append(self, raw):
        self.digest.update(raw)
        self.size += len(raw)
        if self.output:
            self.output.write(raw)

    def finish(self):
        if self.output:
            self.output.flush()
            sync_file(self.output.fileno())
            self.output.close()
            self.output = None
            target = self.capture.staging / self.path
            self.capture.publish_file(self.temporary, target, self.size)
            parent = target.parent
            while parent != self.capture.staging.parent:
                sync_directory(parent)
                parent = parent.parent
        return {'path': self.path, 'sha256': self.digest.hexdigest(), 'byte_count': self.size}

    def close(self):
        try:
            if self.output:
                self.output.close()
                self.output = None
        finally:
            if self.scope is not None:
                scope, self.scope = self.scope, None
                scope.__exit__(None, None, None)


def _expected_run_launch(connection, owner, identity, limits):
    """Reconstruct immutable launch controls from the sealed attempt only."""
    columns = ('attempt_number', 'started_at', 'executor_binding_json', 'checkpoint_artifact_id')
    size = '+'.join(f'coalesce(octet_length({name}),0)' for name in columns)
    values = ','.join(f'CASE WHEN ({size})<=? THEN {name} END' for name in columns)
    row = connection.execute(f'SELECT ({size}),{values} FROM run_attempts WHERE attempt_id=?',
                             (limits.document_bytes,) * len(columns) + (identity,)).fetchone()
    if row is None:
        raise OSError('durable launch has no sealed attempt')
    if row[0] > limits.document_bytes:
        raise SnapshotResourceRefusal('durable launch attempt exceeds document budget')
    return {'contract_version': 'LocalRunLaunchReceipt/1.0', 'run_id': owner,
            'attempt_id': identity, 'attempt_number': row[1], 'started_at': row[2],
            'binding': strict_json_loads(row[3]), 'checkpoint_artifact_id': row[4]}


def admission_rows(connection, root, limits=DEFAULT_LIMITS, *, capture=None, check=None):
    """SnapshotAdmission/1.0: finite sealed evidence for historical detachment.

    Rows are ordered: boundary, then each active provider/durable attempt, its
    controls, receipts and channel summaries (including explicit zero lengths).
    Worker projections concatenate admitted LF frames; raw_offset remains source
    provenance and may include diagnostic gaps, never canonical stream gaps.
    No process identity here authorizes signalling, input replay or native resume.
    """
    reject_unqualified_active_attempts(connection, limits)
    ceiling = connection.execute('SELECT coalesce(max(seq),0) FROM events').fetchone()[0] if _present(connection, 'events') else 0
    from .historical_restore import iter_receipt_references
    inherited = iter_receipt_references(connection, root / 'blobs', limits=limits)
    first_receipt = next(inherited, None)
    yield {'kind': 'boundary', 'contract_version': ADMISSION_CONTRACT, 'through_seq': ceiling,
           'authority': 'sealed-sqlite-and-admitted-cas', 'disposition': 'historical-detached',
           'input_replay': 'never', 'native_continuation_qualified': False,
           'inherited_receipts': 'HistoricalRestore/1.0' if first_receipt else 'no-sealed-receipt-interface; acceptance retained as diagnostic interval'}
    if first_receipt:
        yield {'kind': 'inherited-receipt', **first_receipt}
        for reference in inherited:
            yield {'kind': 'inherited-receipt', **reference}
    for state_row in historical_state_rows(connection, limits):
        if check:
            check()
        yield state_row
    for table in ('attempts', 'run_attempts'):
        for identity in _active(connection, table, limits):
            provider = table == 'attempts'
            subject = 'attempt' if provider else 'durable-run-attempt'
            kind = 'attempt.journal' if provider else 'durable-run-attempt.process-bound'
            seq, _, membership = _membership(connection, subject, identity, kind, limits)
            # IDs and states are bounded by the execution stream too; these
            # columns are read using the same pre-allocation admission rule.
            owner_column = 'invocation_id' if provider else 'run_id'
            row = connection.execute(f'SELECT octet_length({owner_column}),CASE WHEN octet_length({owner_column})<=? THEN {owner_column} END,state FROM {table} WHERE attempt_id=?', (limits.path_bytes, identity)).fetchone()
            if row[0] > limits.path_bytes:
                raise SnapshotResourceRefusal('active attempt owner exceeds path budget')
            owner = row[1]
            base = checked_path(f'{PROJECTIONS}/{"provider" if provider else "durable"}/{identity}', limits)
            if provider:
                if membership.get('invocation_id') != owner:
                    raise OSError('provider journal belongs to another invocation')
                journal_id = membership.get('journal_id')
                if not isinstance(journal_id, str) or Path(membership.get('path', '')).name != journal_id:
                    raise OSError('provider journal path/identity differs')
                files, channels = membership.get('files'), membership.get('channels')
                required = {'request.json', 'start.json', 'prompt.txt', 'checkpoint.json'}
                optional = {'provider-prompt.txt', 'system-prompt.txt'}
                absent = membership.get('optional_absences')
                if not isinstance(files, dict) or not required <= files.keys() or not files.keys() <= required | optional or not isinstance(absent, list) or len(absent) != len(set(absent)) or set(absent) != optional - files.keys():
                    raise OSError('provider immutable control membership incomplete/duplicated')
                if membership.get('request_ref') != files['request.json'].get('ref'):
                    raise OSError('provider request reference differs')
                if not isinstance(channels, dict) or not {'stdout', 'stderr'} <= channels.keys():
                    raise OSError('provider stdout/stderr declarations missing')
                for name, declaration in channels.items():
                    if not isinstance(declaration, dict) or declaration.get('stream_id') != f'{journal_id}:{name}':
                        raise OSError('provider channel stream identity differs')
                    role = 'transport-input' if name == 'stdin' else 'diagnostic' if name == 'stderr' else 'provider-output'
                    if name not in {'stdout', 'stderr', 'stdin'} and not name.startswith('sidecar:'):
                        raise OSError('unsupported provider declared channel')
                    if declaration.get('role') != role or declaration.get('parser') not in {'opaque', 'provider-jsonl'}:
                        raise OSError('unsupported provider channel role/parser')
                    if name == 'stdin' and (declaration.get('replay'), declaration.get('delivery')) != ('never', 'unresolved'):
                        raise OSError('provider input declaration cannot authorize replay')
                    if name.startswith('sidecar:') and declaration.get('continuity') != 'observed-prefix':
                        raise OSError('provider sidecar continuity unqualified')
                contract = membership['evidence_contract']
            else:
                controls = membership.get('controls')
                if not isinstance(controls, list) or len(controls) != 4 or {item.get('name') for item in controls} != {'launch.json', 'unit-plan.json', 'target-environment.json', 'process.json'}:
                    raise OSError('durable immutable control membership incomplete/duplicated')
                files = {item['name']: item for item in controls}
                process = membership.get('process_identity', {})
                if membership.get('run_id') != owner or process.get('attempt_id') != identity or process.get('run_id') != owner or process.get('contract_version') != 'RunProcessIdentity/2.0':
                    raise OSError('durable process identity unqualified/different')
                if any(item.get('path') != str(Path(process['record_path']).parent / name) for name, item in files.items()):
                    raise OSError('durable control path/identity differs')
                channels = {name: {'role': 'worker-events' if name == 'worker' else 'diagnostic', 'parser': 'worker-jsonl' if name == 'worker' else 'opaque'} for name in ('stdout', 'stderr', 'worker')}
                contract = 'RunWorkerAdmission/1.0+RunStreamAdmission/1.0'
            yield {'kind': 'attempt', 'table': table, 'id': identity, owner_column: owner,
                   'state': row[2], 'membership_seq': seq, 'through_seq': ceiling,
                   'admission_contract': contract, 'membership': membership,
                   'disposition': 'historical-detached'}
            control_values = {}
            for name in sorted(files):
                raw = _cas(root, files[name], limits, ref_key='ref' if provider else 'content_ref', check=check)
                if name.endswith('.json'):
                    control_values[name] = strict_json_loads(raw)
                projection = _Projection(base + '/' + name, capture)
                try:
                    projection.append(raw)
                    descriptor = projection.finish()
                finally:
                    projection.close()
                yield {'kind': 'control', 'table': table, 'id': identity, 'name': name, 'projection': descriptor}
            if provider:
                request, start, checkpoint = (control_values[name] for name in ('request.json', 'start.json', 'checkpoint.json'))
                if request.get('invocation_id') != journal_id or start.get('invocation_id') != journal_id or checkpoint.get('run_id') != journal_id or checkpoint.get('request_sha256') != files['request.json']['sha256'] or request.get('metadata', {}).get('evidence_channels') != channels:
                    raise OSError('provider controls disagree with initial journal binding')
                for field, name in (('prompt', 'prompt.txt'), ('provider_prompt', 'provider-prompt.txt'), ('system_prompt', 'system-prompt.txt')):
                    control = files.get(name)
                    if request.get(field) != (name if control else None) or request.get(field + '_sha256') != (control['sha256'] if control else None):
                        raise OSError('provider control prompt binding differs')
                # Reject undeclared channels before per-channel projection; a
                # filter alone would silently discard a broken publication.
                for _, event_kind, receipt in _events(connection, subject, identity, ('attempt.chunk', 'attempt.input-admitted'), limits):
                    if check:
                        check()
                    name = receipt.get('channel')
                    if name not in channels or (event_kind == 'attempt.input-admitted') != (name == 'stdin'):
                        raise OSError('provider admission channel undeclared/wrong role')
            else:
                stored = connection.execute('SELECT octet_length(process_identity_json), CASE WHEN octet_length(process_identity_json)<=? THEN process_identity_json END FROM run_attempts WHERE attempt_id=?', (limits.document_bytes, identity)).fetchone()
                if stored[0] is None or stored[0] > limits.document_bytes:
                    raise SnapshotResourceRefusal('durable process identity missing/oversized')
                if strict_json_loads(stored[1]) != process:
                    raise OSError('durable process publication differs from sealed attempt')
                if control_values['process.json'] != process or files['target-environment.json']['content_ref'] != 'lattice:blob/' + process['target_environment_sha256']:
                    raise OSError('durable process/environment control binding differs')
                launch, plan = control_values['launch.json'], control_values['unit-plan.json']
                if launch != _expected_run_launch(connection, owner, identity, limits):
                    raise OSError('durable launch control disagrees with sealed attempt')
                # The plan records the initial frontier. Later admitted unit
                # progress changes the current frontier, never this control.
                if plan.get('attempt_id') != identity or plan.get('run_id') != owner:
                    raise OSError('durable plan belongs to another attempt')
            stream_prefixes = {}
            worker_boundary = {'worker_event_count': 0, 'terminal_event_ref': None, 'terminal_event_type': None}
            for channel in sorted(channels):
                declaration = channels[channel]
                event_kind = ('attempt.input-admitted' if channel == 'stdin' else 'attempt.chunk') if provider else 'durable-run-attempt.' + ('worker-admitted' if channel == 'worker' else channel + '-admitted')
                # Hash the channel name so arbitrary sidecar names cannot
                # escape the projection namespace or collide with controls.
                projection = _Projection(base + '/channels/' + hashlib.sha256(channel.encode()).hexdigest() + '.log', capture)
                offset = sequence = raw_end = 0
                source_identity = None
                terminal = None
                try:
                    for event_seq, _, receipt in _events(connection, subject, identity, (event_kind,), limits):
                        if provider and receipt.get('channel') != channel:
                            continue
                        if event_seq <= seq:
                            raise OSError('admitted bytes precede initial membership publication')
                        # The protocol bounds the JSON body; custody includes
                        # its LF delimiter. Body decoding below remains decisive.
                        if not provider and (type(receipt.get('byte_count')) is not int or not 0 < receipt['byte_count'] <= (MAX_WORKER_EVENT_BYTES + 1 if channel == 'worker' else 64 * 1024)):
                            raise OSError('durable admission byte count exceeds channel contract')
                        raw = _cas(root, receipt, limits, check=check)
                        if provider:
                            if receipt.get('sha256') != receipt['content_ref'][13:]:
                                raise OSError('provider admitted digest missing/different')
                            if receipt.get('invocation_id') != owner or any(receipt.get(key) != declaration[key] for key in ('stream_id', 'role', 'parser')):
                                raise OSError('provider admitted stream identity differs')
                            if channel == 'stdin' and any(receipt.get(key) != value for key, value in {'acceptance': 'local-attempted-delivery', 'delivery': 'unresolved', 'replay': 'never'}.items()):
                                raise OSError('provider input delivery/replay qualification differs')
                            if declaration.get('continuity') == 'observed-prefix':
                                source = receipt.get('source')
                                if not isinstance(source, dict) or set(source) != {'device', 'inode'} or any(type(value) is not int or value < 0 for value in source.values()) or (source_identity is not None and source != source_identity):
                                    raise OSError('provider sidecar source continuity differs')
                                source_identity = source
                        elif receipt.get('attempt_id') != identity or receipt.get('contract_version') != ('RunWorkerAdmission/1.0' if channel == 'worker' else 'RunStreamAdmission/1.0'):
                            raise OSError('durable admission contract/attempt differs')
                        if not provider and channel == 'worker':
                            sequence += 1
                            if type(receipt.get('raw_offset')) is not int or receipt['raw_offset'] < raw_end or type(receipt.get('worker_sequence')) is not int or receipt['worker_sequence'] != sequence or terminal is not None:
                                raise OSError('durable worker sequence/offset continuity differs')
                            raw_end = receipt['raw_offset'] + len(raw)
                            if not raw.endswith(b'\n'):
                                raise OSError('durable worker frame lacks LF boundary')
                            from .run_protocol import decode_worker_event
                            event = decode_worker_event(raw[:-1]).model_dump(mode='json')
                            if event['sequence'] != sequence or event['event_type'] != receipt.get('event_type'):
                                raise OSError('durable worker frame identity differs')
                            if event['event_type'] in {'run_completed', 'run_failed'}:
                                terminal = {'content_ref': receipt['content_ref'], 'event_type': event['event_type']}
                        elif type(receipt.get('offset')) is not int or receipt['offset'] != offset or (not provider and (receipt.get('channel') != channel or not 0 < len(raw) <= 64 * 1024)):
                            raise OSError('admitted channel prefix contains a gap/overlap')
                        projection.append(raw)
                        yield {'kind': 'chunk', 'table': table, 'id': identity, 'channel': channel, 'event_seq': event_seq, 'offset': offset, 'receipt': receipt}
                        offset += len(raw)
                    descriptor = projection.finish()
                finally:
                    projection.close()
                stream_prefixes[channel] = offset
                if channel == 'worker':
                    worker_boundary = {'worker_event_count': sequence, 'terminal_event_ref': terminal['content_ref'] if terminal else None, 'terminal_event_type': terminal['event_type'] if terminal else None}
                yield {'kind': 'channel', 'table': table, 'id': identity, 'channel': channel,
                       'declaration': declaration, 'admitted_bytes': offset, 'worker_sequence': sequence,
                       'source_identity': source_identity, 'raw_end': raw_end if channel == 'worker' else None,
                       'terminal_event': terminal, 'projection': descriptor}

            yield {'kind': 'attempt-boundary', 'table': table, 'id': identity, 'through_seq': ceiling,
                   'stream_prefixes': stream_prefixes, **worker_boundary, 'input_replay': 'never',
                   'native_continuation_qualified': False, 'disposition': 'historical-detached'}


def historical_state_rows(connection, limits):
    """Exact row commitments for the restore unit, resolved in the sealed DB.

    Rows retain their native schema; this stream is a census/binding, not a new
    request format. IDs and hashes permit a consumer to retrieve exact pending
    requests, imports, dispatch members and inherited database records without
    asking the live Store. No row is filtered by present priority or state.
    """
    tables = ('attempts', 'run_attempts', 'run_units', 'invocations', 'runs', 'leases',
              'native_session_leases', 'workflow_commands', 'workflow_triggers',
              'conversations', 'conversation_rounds', 'conversation_executions',
              'conversation_checkpoints', 'conversation_steering', 'conversation_mutations',
              'conversation_imports', 'conversation_import_turns', 'historical_execution_imports',
              'external_operations', 'invocation_batches', 'invocation_batch_members')
    for table in tables:
        if not _present(connection, table):
            continue
        columns = list(connection.execute(f'PRAGMA table_info("{table}")'))
        names = [row[1] for row in columns]
        # Column names come from a validated SQLite schema; quote identifiers
        # even though recognized native tables normally have fixed names.
        quoted = ['"' + name.replace('"', '""') + '"' for name in names]
        size = '+'.join('coalesce(octet_length(' + name + '),0)' for name in quoted)
        values = ','.join(f'CASE WHEN ({size})<=? THEN {name} END' for name in quoted)
        keys = [row[1] for row in sorted(columns, key=lambda r: r[5]) if row[5]]
        order = ','.join('"' + key.replace('"', '""') + '"' for key in keys) or 'rowid'
        for row in connection.execute(f'SELECT ({size}),{values} FROM "{table}" ORDER BY {order}', (limits.document_bytes,) * len(names)):
            if row[0] > limits.document_bytes:
                raise SnapshotResourceRefusal(f'historical execution row exceeds document budget: {table}')
            value = dict(zip(names, row[1:]))
            yield {'kind': 'state', 'table': table, 'key': {key: value[key] for key in keys},
                   'state': value.get('state'), 'row_sha256': hashlib.sha256(canonical_bytes(value)).hexdigest(),
                   'disposition': 'historical-detached'}
