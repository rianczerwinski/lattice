"""Bounded preservation evidence and a one-use, parent-owned migration handover.

A saved receipt cannot authorize reuse. The migration process must rendezvous
with the still-running installer over an inherited socket before its first DDL.
The installer checks its retained SQLite sentinel and kernel exclusion then;
EOF, a lost lease, a second request, or a mismatched root refuses before writes.
"""
from __future__ import annotations

from contextlib import closing
from dataclasses import dataclass
import hashlib
import json
import math
import threading
import tempfile
from contextvars import ContextVar
from contextlib import contextmanager
import os
from pathlib import Path
import re
import socket
import sqlite3
import stat
import time

from .canonical import canonical_bytes


@dataclass(frozen=True)
class PreparationLimits:
    seconds: float = 600
    spool_bytes: int = 1024 * 1024 * 1024
    row_bytes: int = 16 * 1024 * 1024
    files: int = 250_000
    watch_files: int = 4096  # Legacy caller compatibility; no per-file watches.
    qualified_entries: int = 1_000_000

    def __post_init__(self):
        if (type(self.seconds) not in (int, float) or not 0 < self.seconds <= threading.TIMEOUT_MAX
            or not math.isfinite(self.seconds)
            or any(type(v) is not int or not 0 < v <= 2**63-1 for v in
                   (self.spool_bytes, self.row_bytes, self.files, self.watch_files, self.qualified_entries))):
            raise ValueError('preparation limits require finite positive numbers within socket/SQLite bounds')

    @classmethod
    def from_mapping(cls, value):
        if type(value) is not dict or set(value)-set(cls.__dataclass_fields__):
            raise ValueError('preparation limits must be an object with known numeric fields')
        return cls(**value)

    def identity(self):
        return dict(limits=vars(self), sha256=hashlib.sha256(canonical_bytes(vars(self))).hexdigest())


_ACTIVE_LIMITS = ContextVar('installer_preparation_limits', default=PreparationLimits())


def current_preparation_limits():
    return _ACTIVE_LIMITS.get()


@contextmanager
def preparation_scope(limits, *, independent=False):
    if not isinstance(limits, PreparationLimits):
        raise ValueError('expected validated PreparationLimits')
    from .snapshot_index import JobResources, current_resources, SnapshotResourceRefusal
    previous = current_resources()
    deadline = time.monotonic() + limits.seconds
    # Recovery has its own bounded work even when preparation exhausted its
    # allowance. Ordinary nested preparation still shares its parent's deadline.
    if not independent and previous is not None and previous.deadline is not None:
        deadline = min(deadline, previous.deadline)
    temporary = tempfile.TemporaryDirectory(prefix="lattice-preparation-")
    job = JobResources(directory=temporary.name, max_spool_bytes=limits.spool_bytes, deadline=deadline)
    token = _ACTIVE_LIMITS.set(limits)
    try:
        with job.activate():
            job.poll(force=True)
            yield limits
            job.poll(force=True)
    except SnapshotResourceRefusal as error:
        raise PreparationDeferred(str(error)) from error
    finally:
        _ACTIVE_LIMITS.reset(token)
        temporary.cleanup()


class PreparationDeferred(OSError):
    """Budget exhausted; no cutover is authorized by partial evidence."""


def preparation_deadline(seconds=None):
    from .snapshot_index import current_resources
    job = current_resources()
    local = time.monotonic() + (current_preparation_limits().seconds if seconds is None else seconds)
    return min(local, job.deadline) if job is not None and job.deadline is not None else local


def remaining_seconds(deadline):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise PreparationDeferred('migration permit deadline expired; no authorization')
    return remaining


def receive_permit_message(channel, deadline):
    """Bound fragmented IPC reads by one shared deadline and message ceiling."""
    raw = bytearray()
    while len(raw) <= 64 * 1024:
        channel.settimeout(remaining_seconds(deadline))
        chunk = channel.recv(min(4096, 64 * 1024 + 1 - len(raw)))
        remaining_seconds(deadline)
        if not chunk:
            break
        raw.extend(chunk)
        if b'\n' in chunk:
            break
    if not raw.endswith(b'\n') or len(raw) > 64 * 1024 or b'\n' in raw[:-1]:
        raise OSError('migration permit peer lost or response exceeds message budget')
    return bytes(raw)


def preparation_error(error):
    """Classify SQLite's resource refusals, preserving other database faults."""
    if isinstance(error, sqlite3.Error) and (getattr(error, 'sqlite_errorcode', 0) & 255) in (
        sqlite3.SQLITE_FULL, sqlite3.SQLITE_NOMEM, sqlite3.SQLITE_INTERRUPT):
        return PreparationDeferred('preparation SQLite resource/deadline refusal: '+str(error))
    return error


class PreparationBudget:
    """One aggregate allowance for retained qualification/preservation work."""
    def __init__(self, limits):
        self.limits, self.paths = limits, []

    def add(self, path):
        if Path(path) not in self.paths:
            self.paths.append(Path(path))
            from .snapshot_index import current_resources
            if job := current_resources():
                job.register(path, sqlite=True)

    def check(self):
        from .snapshot_index import check_resources
        check_resources()
        total = 0
        for path in self.paths:
            for suffix in ('', '-journal', '-wal', '-shm'):
                try:
                    total += Path(str(path)+suffix).stat().st_size
                except FileNotFoundError:
                    pass
        if total > self.limits.spool_bytes:
            raise PreparationDeferred('aggregate preparation spool budget exhausted')


def quote(name):
    return '"' + name.replace('"', '""') + '"'


def file_digest(path):
    from .snapshot_index import check_resources
    check_resources()
    result = hashlib.sha256()
    with Path(path).open('rb') as stream:
        while raw := stream.read(1024 * 1024):
            check_resources()
            result.update(raw)
    check_resources()
    return result.hexdigest()


def inert_status(path, value):
    """Local operational state, never an exported copy of rows or environment."""
    temporary = path.with_suffix('.pending')
    with temporary.open('w') as stream:
        os.chmod(temporary, 0o600)
        json.dump(value, stream, sort_keys=True)
        stream.flush()
        os.fsync(stream.fileno())
    temporary.replace(path)


def files(root):
    """Yield unique lexical paths under cooperative immutable ownership.

    The three fixed roots are disjoint. Scoped installer work uses a disk queue;
    unscoped compatibility callers retain os.walk's per-directory lists and no
    extra disk allocation. Both visit lexical entries once and refuse symlink
    aliases. Hard links are distinct members. Concurrent uncooperative writers
    are outside this proof.
    """
    from .snapshot_index import SnapshotIndex, check_resources, current_resources
    if current_resources() is None:
        # Compatibility callers have no auxiliary-spool allowance. Preserve
        # their allocation-free disk behavior and per-directory os.walk lists.
        for name in ('operator-token', 'blobs', 'model-runs'):
            start = root / name
            if not start.exists():
                continue
            if start.is_symlink():
                raise OSError('migration source contains a symlink: ' + str(start))
            if start.is_file():
                yield start
            else:
                # os.walk's per-directory names are not a history-sized row buffer.
                for directory, directories, names in os.walk(start, followlinks=False):
                    for child in directories:
                        if (Path(directory) / child).is_symlink():
                            raise OSError('migration source contains a directory symlink')
                    for child in names:
                        path = Path(directory) / child
                        if path.is_symlink() or not path.is_file():
                            raise OSError('migration source contains an unsupported file')
                        yield path
        return
    with SnapshotIndex() as index:
        for name in ('operator-token', 'blobs', 'model-runs'):
            start = root / name
            check_resources()
            if start.is_symlink():
                raise OSError('migration source contains a symlink: ' + str(start))
            if not start.exists():
                continue
            if start.is_file():
                yield start
            else:
                for relative, kind in index.walk(start):
                    if kind == 'file':
                        yield start / relative


class Preservation:
    """Exact original rows/prefixes in a private, bounded, retained SQLite spool.

    The source transaction is pinned while copying. Verification merges one
    source row and one current row at a time. Only immutable profiles from the
    separately read candidate catalog may be added to an original table.
    """
    def __init__(self, path: Path, *, limits=PreparationLimits(), budget=None):
        self.path, self.limits = Path(path), limits
        self.budget = budget or PreparationBudget(limits)
        self.budget.add(self.path)
        self.status_path = self.path.with_suffix('.status.json')
        self.started = time.monotonic()
        self.rows = self.file_count = self.bytes = 0
        self.phase = 'preparing'

    def tick(self, *, force=False):
        self.budget.check()
        elapsed = time.monotonic() - self.started
        if elapsed > self.limits.seconds:
            raise PreparationDeferred('migration preparation wall-time budget exhausted')
        if self.path.exists() and self.path.stat().st_size > self.limits.spool_bytes:
            raise PreparationDeferred('migration preservation spool budget exhausted')
        if force or self.rows % 100 == 0:
            inert_status(self.status_path, dict(phase=self.phase, rows=self.rows, files=self.file_count,
                hashed_bytes=self.bytes, elapsed_seconds=elapsed, limits=vars(self.limits)))

    def _progress(self):
        from .snapshot_index import SnapshotResourceRefusal
        try:
            self.budget.check()
            remaining_seconds(self.started + self.limits.seconds)
            return 0
        except (PreparationDeferred, SnapshotResourceRefusal):
            return 1

    def open(self, *, readonly=False):
        from .snapshot_index import job_connect
        db = job_connect(self.path.as_uri() + '?mode=ro', uri=True) if readonly else job_connect(self.path)
        db.execute('PRAGMA cache_size=-2048')
        db.execute('PRAGMA temp_store=FILE')
        db.execute('PRAGMA mmap_size=0')
        if not readonly:
            db.execute('PRAGMA page_size=4096')
            db.execute('PRAGMA max_page_count=' + str(max(1, self.limits.spool_bytes // 4096)))
        db.set_progress_handler(self._progress, 100)
        return db

    def encode(self, row):
        raw = canonical_bytes(list(row))
        if len(raw) > self.limits.row_bytes:
            raise PreparationDeferred('migration preservation row budget exhausted')
        self.rows += 1
        self.tick()
        return raw

    def select_rows(self, db, table, columns, keys):
        size = '+'.join('coalesce(length(CAST('+quote(c)+' AS BLOB)),0)' for c in columns)
        selected = ','.join('CASE WHEN ('+size+')<=? THEN '+quote(c)+' END' for c in columns)
        query = 'SELECT ('+size+'),'+selected+' FROM '+quote(table)+' ORDER BY '+','.join(map(quote, keys))
        for row in db.execute(query, (self.limits.row_bytes,)*len(columns)):
            if row[0] > self.limits.row_bytes:
                raise PreparationDeferred('migration preservation row budget exhausted')
            yield row[1:]

    def capture(self, root):
        root = Path(root).resolve(strict=True)
        if self.path.exists():
            raise FileExistsError(self.path)
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        # Reserve privately before sqlite opens, avoiding umask-dependent rows.
        descriptor = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        os.close(descriptor)
        from .snapshot_index import job_connect
        try:
            with closing(self.open()) as spool, closing(job_connect((root/'lattice.sqlite3').as_uri()+'?mode=ro', uri=True)) as db:
                db.execute('BEGIN')
                spool.executescript('''CREATE TABLE contracts(name TEXT PRIMARY KEY,columns_json TEXT,keys_json TEXT,prefix INTEGER);
                    CREATE TABLE originals(name TEXT,ordinal INTEGER,row BLOB,PRIMARY KEY(name,ordinal));
                    CREATE TABLE files(path TEXT PRIMARY KEY,sha TEXT,size INTEGER);''')
                streams = {'events': 'seq', 'ledger_changes': 'seq', 'append_integrity': 'seq', 'schema_migrations': 'version'}
                tracked = {r[0] for r in db.execute("SELECT tbl_name FROM sqlite_master WHERE type='trigger' AND name LIKE 'ledger_%_insert'")}
                tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")}
                if tables != tracked | streams.keys() or not tracked:
                    raise OSError('migration preservation has unclassified/missing tables')
                for table in sorted(tables):
                    info = list(db.execute('PRAGMA table_info('+quote(table)+')'))
                    columns = [r[1] for r in info]
                    keys = [r[1] for r in sorted(info, key=lambda x:x[5]) if r[5]]
                    if not keys:
                        raise OSError('migration preservation table has no primary key: ' + table)
                    spool.execute('INSERT INTO contracts VALUES(?,?,?,?)', (table,json.dumps(columns),json.dumps(keys),int(table in streams)))
                    for ordinal,row in enumerate(self.select_rows(db, table, columns, keys)):
                        spool.execute('INSERT INTO originals VALUES(?,?,?)', (table,ordinal,self.encode(row)))
                    self.tick()
                    spool.commit()
                    self.tick()
                self.phase = 'hashing-immutable-files'
                for path in files(root):
                    self.file_count += 1
                    if self.file_count > self.limits.files:
                        raise PreparationDeferred('migration file-count budget exhausted')
                    size = path.stat().st_size
                    self.bytes += size
                    spool.execute('INSERT INTO files VALUES(?,?,?)', (path.relative_to(root).as_posix(),file_digest(path),size))
                    self.tick(force=self.file_count % 100 == 0)
                self.tick()
                spool.commit()
                self.tick()
            self.phase = 'prepared'
            self.tick(force=True)
        except BaseException as error:
            classified = preparation_error(error)
            inert_status(self.status_path, dict(phase='failed',error=f'{type(error).__name__}: {error}',rows=self.rows,files=self.file_count))
            if classified is not error:
                raise classified from error
            raise
        return self

    def counts(self):
        with closing(self.open(readonly=True)) as db:
            return {name: count for name,count in db.execute('SELECT name,count(*) FROM originals GROUP BY name')}

    def verify(self, root, *, catalog):
        self.started = time.monotonic()
        self.phase = 'verifying-canonical-outcome'
        try:
            root = Path(root).resolve(strict=True)
            from .snapshot_index import job_connect
            with closing(self.open(readonly=True)) as spool, closing(job_connect((root/'lattice.sqlite3').as_uri()+'?mode=ro',uri=True)) as db:
                db.execute('BEGIN')
                for name,columns_json,keys_json,prefix in spool.execute('SELECT * FROM contracts ORDER BY name'):
                    columns,keys = json.loads(columns_json),json.loads(keys_json)
                    original = iter(spool.execute('SELECT row FROM originals WHERE name=? ORDER BY ordinal',(name,)))
                    wanted = next(original, None)
                    actual = iter(self.select_rows(db, name, columns, keys))
                    if prefix:
                        for raw, in (() if wanted is None else _prepend(wanted,original)):
                            row = next(actual,None)
                            if row is None or self.encode(row) != raw:
                                raise OSError('Lattice migration rewrote append-only history in '+name)
                    else:
                        for row in actual:
                            encoded = self.encode(row)
                            if wanted is not None and encoded == wanted[0]:
                                wanted = next(original,None)
                                continue
                            value = dict(zip(columns,row,strict=True))
                            created = value.pop('created_at',None)
                            if (name != 'provider_profiles' or not isinstance(created,str)
                                or re.fullmatch(r'[0-9]{8}T[0-9]{6}',created) is None
                                or value != catalog.get(value.get('profile_id'))):
                                raise OSError('Lattice migration changed source-schema rows in '+name)
                        if wanted is not None:
                            raise OSError('Lattice migration changed source-schema rows in '+name)
                # files() visits disjoint lexical roots once and refuses symlinks.
                # Under cooperative immutable ownership its paths are unique, so
                # matching each member plus exact cardinality proves set equality.
                # Hard links have distinct lexical paths and remain distinct members.
                actual_count = 0
                for path in files(root):
                    relative = path.relative_to(root).as_posix()
                    expected = spool.execute('SELECT sha,size FROM files WHERE path=?',(relative,)).fetchone()
                    if expected != (file_digest(path),path.stat().st_size):
                        raise OSError('Lattice migration changed immutable blob, journal, or operator-token bytes')
                    actual_count += 1
                    self.tick()
                if actual_count != spool.execute('SELECT count(*) FROM files').fetchone()[0]:
                    raise OSError('Lattice migration immutable file cardinality changed (missing or duplicate files)')
            self.phase = 'canonical-preservation-verified'
            self.tick(force=True)
        except sqlite3.Error as error:
            classified = preparation_error(error)
            if classified is not error:
                raise classified from error
            raise


def _prepend(first, rest):
    yield first
    yield from rest


class MigrationPermit:
    """Inherited socket capability; deliberately impossible to restore from JSON."""
    def __init__(self, descriptor: int, *, deadline=None, rehearsal=False):
        self.socket = socket.socket(fileno=os.dup(descriptor))
        self.deadline = deadline if deadline is not None else time.monotonic()+PreparationLimits().seconds
        self.socket.settimeout(max(0.001,self.deadline-time.monotonic()))
        self.used = False
        self.rehearsal = rehearsal
        self.rehearsal_authorized = False

    def consume(self, data_root: Path, *, current_schema: int, target_schema: int):
        if self.used:
            raise OSError('migration permit already consumed')
        self.used = True
        from . import store
        request = dict(contract='LatticeMigrationRehearsal/1.0' if self.rehearsal else 'LatticeMigrationReuse/1.0', root=str(data_root.resolve(strict=True)),
                       current_schema=current_schema,target_schema=target_schema,
                       module=str(Path(store.__file__).resolve(strict=True)), pid=os.getpid())
        if self.rehearsal:
            request['destination_identity'] = destination_identity(data_root)
        try:
            self.socket.settimeout(remaining_seconds(self.deadline))
            self.socket.sendall(canonical_bytes(request)+b'\n')
            raw = receive_permit_message(self.socket, self.deadline)
            if time.monotonic() >= self.deadline:
                raise OSError('migration permit deadline expired')
            result = json.loads(raw)
            if result.get('request') != request or result.get('approved') is not True:
                raise OSError('migration permit was refused')
            snapshot = Path(result['snapshot'])
            digest = hashlib.sha256()
            with (snapshot/'snapshot.json').open('rb') as stream:
                while raw := stream.read(1024*1024):
                    if time.monotonic() >= self.deadline:
                        raise OSError('migration permit deadline expired while hashing manifest')
                    digest.update(raw)
            if time.monotonic() >= self.deadline:
                raise OSError('migration permit deadline expired')
            if digest.hexdigest() != result['manifest_sha256']:
                raise OSError('migration permit snapshot manifest drift')
            if self.rehearsal:
                if request['destination_identity'] != destination_identity(data_root):
                    raise OSError('rehearsal destination identity changed')
                self.rehearsal_authorized = True
            return snapshot
        finally:
            self.socket.close()


def destination_identity(root):
    """Bind rehearsal authority to the isolated directory and database, never its copied hold."""
    root = Path(root).resolve(strict=True)
    directory, database = root.stat(), (root/'lattice.sqlite3').stat()
    return dict(root=str(root), root_device=directory.st_dev, root_inode=directory.st_ino,
                database_device=database.st_dev, database_inode=database.st_ino)
