"""Resumable Backup/4 declarations, distinct from payload/recovery evidence.

Only snapshot.json and inventory.jsonl are read. Custody retains publication,
source-free semantic recovery, retention and retirement authority. Existing
Backup/2 readers and frozen historical helpers are not reinterpreted here.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
import fcntl
import hashlib
import importlib.util
from importlib.metadata import version
import json
import os
from pathlib import Path
import resource
import re
import sqlite3
import stat
import sys
import time
from typing import Callable

from .canonical import canonical_bytes, generated_object, strict_json_loads, validate_generated_object_envelope
from .snapshot_index import DEFAULT_LIMITS, SnapshotResourceRefusal, checked_item

CONTRACT = 'LatticeBackup4Catalogue/1.0'
MAX_FILES = 1_000_000
MAX_INVENTORY_BYTES = 512 * 1024**2
MAX_DATABASE_BYTES = 2 * 1024**3
DEFAULT_DATABASE_BYTES = 512 * 1024**2
HEADER_BYTES = 1024**2
MAX_META_BYTES = 8 * 1024**2
BATCH_ROWS = 128
# DELETE rollback journalling may retain an entire old database. Reserve that
# in addition to the main DB; fixed headroom covers schema/control publications.
CONTROL_ALLOWANCE = 16 * 1024**2
SCHEMA = '''
CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE entry(ordinal INTEGER PRIMARY KEY, path TEXT UNIQUE NOT NULL,
                  byte_count INTEGER NOT NULL, sha256 TEXT NOT NULL, mode INTEGER NOT NULL);
'''


def _exact(path):
    path = Path(path).absolute()
    if path.resolve() != path:
        raise ValueError('redirected catalogue/source path')
    return path


def _token(info):
    # Native inode/time counters exceed RFC8785's interoperable integer range.
    # Decimal strings preserve their exact values in sealed JSON.
    return [str(info.st_dev), str(info.st_ino), str(info.st_size), str(info.st_mtime_ns),
            str(info.st_ctime_ns), stat.S_IMODE(info.st_mode), info.st_nlink]


@contextmanager
def _regular(path):
    path = _exact(path)
    before = path.lstat()
    if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1:
        raise ValueError('unaliased regular catalogue/source file required')
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, 'rb') as stream:
        if _token(os.fstat(stream.fileno())) != _token(before):
            raise ValueError('source changed before reading')
        yield stream
        if _token(os.fstat(stream.fileno())) != _token(before) or _token(path.lstat()) != _token(before):
            raise ValueError('source changed while reading')


def _hash(stream):
    digest = hashlib.sha256()
    while block := stream.read(1024**2):
        digest.update(block)
    return digest.hexdigest()


def _sha(path):
    with _regular(path) as stream:
        return _hash(stream)


def _digest(value):
    return isinstance(value, str) and len(value) == 64 and all(c in '0123456789abcdef' for c in value)


def planned_bytes(max_database_bytes):
    if type(max_database_bytes) is not int or not 65536 <= max_database_bytes <= MAX_DATABASE_BYTES:
        raise ValueError('catalogue database cap must be 64KiB through 2GiB')
    return 2 * max_database_bytes + CONTROL_ALLOWANCE


def _producer():
    home = Path(__file__).parent
    return {'code_home': str(home), 'sources': {name: _sha(home / name) for name in
                        ('backup4_catalogue.py', 'canonical.py', 'snapshot_index.py', 'file_birth.py', '__about__.py')},
            'python': sys.version, 'sqlite': sqlite3.sqlite_version, 'rfc8785': version('rfc8785')}


def _inspect(source):
    source = _exact(source)
    root_token = _token(source.lstat())
    if (not source.is_dir() or source.parent.name != 'backups'
            or re.fullmatch(r'\d{8}T\d{6}-[0-9a-f-]+', source.name) is None):
        raise ValueError('finalized original backup root required')
    manifest_path = source / 'snapshot.json'
    manifest_token = _token(manifest_path.lstat())
    with _regular(manifest_path) as stream:
        raw = stream.read(HEADER_BYTES + 1)
    if len(raw) > HEADER_BYTES:
        raise SnapshotResourceRefusal('Backup/4 header exceeds document cap')
    value = strict_json_loads(raw)
    if not isinstance(value, dict) or value.get('contract_version') != 'LatticeBackup/4.0':
        raise ValueError('original LatticeBackup/4.0 required')
    inventory, database = value.get('inventory'), value.get('database')
    if (not isinstance(inventory, dict) or set(inventory) != {'path', 'encoding', 'sha256', 'byte_count', 'item_count'}
            or inventory['path'] != 'inventory.jsonl' or inventory['encoding'] != 'canonical-jsonl-v1'
            or not _digest(inventory['sha256']) or type(inventory['byte_count']) is not int
            or not 1 <= inventory['byte_count'] <= MAX_INVENTORY_BYTES
            or type(inventory['item_count']) is not int or not 1 <= inventory['item_count'] <= MAX_FILES
            or not isinstance(database, dict) or database.get('path') != 'lattice.sqlite3.gz'
            or database.get('encoding') != 'gzip' or not _digest(database.get('sha256'))
            or type(database.get('byte_count')) is not int or not 512 <= database['byte_count'] <= 2**53 - 1):
        raise ValueError('invalid Backup/4 original descriptor')
    inventory_path = source / inventory['path']
    inventory_token = _token(inventory_path.lstat())
    # Rehash this bounded metadata file on re-entry, not admitted payloads or
    # parsed prefixes. hashlib internal state is deliberately not serialized.
    with _regular(inventory_path) as stream:
        if os.fstat(stream.fileno()).st_size != inventory['byte_count'] or _hash(stream) != inventory['sha256']:
            raise ValueError('original inventory byte identity differs')
    controls = {}
    for name, sha in [('snapshot.json', hashlib.sha256(raw).hexdigest()), ('inventory.jsonl', inventory['sha256'])]:
        info = (source / name).lstat()
        controls[name] = {'sha256': sha, 'byte_count': info.st_size, 'mode': stat.S_IMODE(info.st_mode), 'token': _token(info)}
    if (controls['inventory.jsonl']['token'] != inventory_token
            or controls['snapshot.json']['token'] != manifest_token or _token(source.lstat()) != root_token):
        raise ValueError('original controls changed during admission')
    return ({'source': str(source), 'source_root_token': root_token, 'controls': controls,
             'inventory': inventory, 'database': database, 'backup_contract': value['contract_version']}, raw)


def _unchanged(binding):
    source = Path(binding['source'])
    if _token(source.lstat()) != binding['source_root_token']:
        raise ValueError('original root changed since admission')
    for name, identity in binding['controls'].items():
        if _token((source / name).lstat()) != identity['token']:
            raise ValueError('original control changed since admission')


def _get(db, key):
    row = db.execute('SELECT length(CAST(value AS BLOB)), CASE WHEN length(CAST(value AS BLOB))<=? THEN value END FROM meta WHERE key=?', (MAX_META_BYTES, key)).fetchone()
    if row is None:
        raise ValueError('catalogue initialization is incomplete or foreign')
    if row[0] > MAX_META_BYTES:
        raise SnapshotResourceRefusal('catalogue metadata exceeds document cap')
    return strict_json_loads(row[1])


def _put(db, key, value):
    db.execute('INSERT OR REPLACE INTO meta VALUES(?,?)', (key, canonical_bytes(value).decode()))


def _members(db):
    for ordinal, path, size, sha, mode in db.execute('SELECT ordinal,path,byte_count,sha256,mode FROM entry ORDER BY ordinal'):
        yield ordinal, {'path': path, 'byte_count': size, 'sha256': sha, 'mode': mode}


def _validate_rows(db, binding, progress):
    """Independent original-inventory hash, not a producer count assertion."""
    header_raw = _get(db, 'original_header').encode('utf-8')
    header = strict_json_loads(header_raw)
    if (hashlib.sha256(header_raw).hexdigest() != binding['controls']['snapshot.json']['sha256']
            or len(header_raw) != binding['controls']['snapshot.json']['byte_count']
            or header.get('contract_version') != 'LatticeBackup/4.0'
            or header.get('inventory') != binding['inventory'] or header.get('database') != binding['database']):
        raise ValueError('catalogue original header binding differs')
    digest = hashlib.sha256()
    total = size = count = 0
    for ordinal, item in _members(db):
        if ordinal != count:
            raise ValueError('catalogue ordinal population differs')
        checked_item(item)
        if item['path'] in binding['controls']:
            raise ValueError('reserved control path in original inventory')
        raw = canonical_bytes(item) + b'\n'
        digest.update(raw)
        size += len(raw)
        total += item['byte_count']
        count += 1
    descriptor = binding['inventory']
    if (count != descriptor['item_count'] or size != descriptor['byte_count'] or digest.hexdigest() != descriptor['sha256']
            or count != progress['committed_rows'] or size != progress['committed_offset'] or total != progress['declared_payload_bytes']):
        raise ValueError('catalogue membership differs from original inventory')
    if db.execute('SELECT 1 FROM entry WHERE path=?', (binding['database']['path'],)).fetchone() is None:
        raise ValueError('original database declaration missing')
    # Binary UTF-8 ordering places all path + '/' descendants in this
    # half-open index range; '-' siblings cannot hide a parent collision.
    if db.execute("SELECT 1 FROM entry p WHERE EXISTS(SELECT 1 FROM entry c WHERE c.path >= p.path || '/' AND c.path < p.path || '0') LIMIT 1").fetchone():
        raise ValueError('original file path is also a directory prefix')
    return total


def _measurement(path):
    logical = allocated = 0
    for name in (str(path), str(path) + '-journal', str(path) + '-wal', str(path) + '-shm'):
        try:
            info = Path(name).stat()
        except FileNotFoundError:
            continue
        logical += info.st_size
        allocated += info.st_blocks * 512
    usage = resource.getrusage(resource.RUSAGE_SELF)
    return {'logical_bytes': logical, 'reported_allocated_bytes': allocated,
            'process_peak_rss_bytes': int(usage.ru_maxrss * (1 if sys.platform == 'darwin' else 1024)),
            'process_cpu_seconds': usage.ru_utime + usage.ru_stime}


@contextmanager
def _gate(path):
    # Keep our operation lock off the DB inode: Darwin SQLite may itself use
    # flock, and an independent lock on that inode would block our connection.
    lock = Path(str(path) + '.lock')
    fd = os.open(lock, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError('foreign catalogue operation lock')
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield
    finally:
        os.close(fd)


@contextmanager
def _writer(path, intent, cap, header_raw):
    path = _exact(path)
    created = False
    try:
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        created = True
    except FileExistsError:
        fd = os.open(path, os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK)
    db = None
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size > cap:
            raise ValueError('foreign or oversized catalogue file')
        db = sqlite3.connect(path)
        db.execute('PRAGMA journal_mode=DELETE')
        db.execute('PRAGMA synchronous=FULL')
        db.execute('PRAGMA temp_store=FILE')
        db.execute('PRAGMA cache_size=-8192')
        db.execute('PRAGMA mmap_size=0')
        db.execute('PRAGMA trusted_schema=OFF')
        db.execute('PRAGMA max_page_count=' + str(cap // db.execute('PRAGMA page_size').fetchone()[0]))
        if created:
            db.executescript(SCHEMA)
            _put(db, 'intent', intent)
            _put(db, 'original_header', header_raw.decode('utf-8'))
            _put(db, 'progress', {'state': 'active', 'committed_rows': 0, 'committed_offset': 0,
                                 'declared_payload_bytes': 0, 'elapsed_seconds': 0, 'peak_work_bytes': 0})
            _put(db, 'envelope', generated_object(kind='lattice-backup4-catalogue', schema_name='lattice-backup4-catalogue',
                 subject=intent['binding']['source'], sources=[
                     {'ref': str(Path(intent['binding']['source']) / name), 'revision': None, 'sha256': row['sha256']}
                     for name, row in intent['binding']['controls'].items()]))
            db.commit()
            directory = os.open(path.parent, os.O_RDONLY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        if _get(db, 'intent') != intent or _get(db, 'original_header').encode('utf-8') != header_raw:
            raise ValueError('catalogue source/code/configuration binding differs')
        yield db
    finally:
        if db is not None:
            db.close()
        os.close(fd)


def build_catalogue(source, catalogue, *, admission: Callable, expected_snapshot_sha256, max_database_bytes=DEFAULT_DATABASE_BYTES,
                    on_checkpoint=None, max_batches=None):
    """Admit before metadata/SQLite work; resume only exact source/code/config.

    ``admission(path, planned_bytes)`` must return the owning native disk lease
    context. The CLI uses AXISVI storage.reservation; custody supplies its same
    existing gate. No library default can silently bypass that boundary.
    ``max_batches`` provides a bounded scheduling/interruption boundary.
    """
    budget = planned_bytes(max_database_bytes)
    if not _digest(expected_snapshot_sha256):
        raise ValueError('exact expected original snapshot SHA-256 required')
    if max_batches is not None and (type(max_batches) is not int or max_batches < 1):
        raise ValueError('max_batches must be a positive integer')
    catalogue = _exact(catalogue)
    if catalogue.is_relative_to(_exact(source)):
        raise ValueError('catalogue must remain outside the original source')
    with admission(catalogue.parent, budget):
        binding, header_raw = _inspect(source)
        if binding['controls']['snapshot.json']['sha256'] != expected_snapshot_sha256:
            raise ValueError('original snapshot differs from pinned request')
        intent = {'contract_version': CONTRACT, 'binding': binding, 'producer': _producer(),
                  'max_database_bytes': max_database_bytes, 'planned_peak_bytes': budget, 'batch_rows': BATCH_ROWS}
        with _gate(catalogue), _writer(catalogue, intent, max_database_bytes, header_raw) as db:
            progress = _get(db, 'progress')
            if progress['state'] == 'complete':
                _validate_rows(db, binding, progress)
                return progress
            start = time.monotonic()
            initial_elapsed = progress['elapsed_seconds']
            batches = 0
            with _regular(Path(binding['source']) / 'inventory.jsonl') as stream:
                stream.seek(progress['committed_offset'])
                while progress['committed_rows'] < binding['inventory']['item_count']:
                    # Mutate a copy: a rolled-back batch never advances the
                    # externally published committed cursor.
                    next_progress = dict(progress)
                    for _ in range(min(BATCH_ROWS, binding['inventory']['item_count'] - progress['committed_rows'])):
                        raw = stream.readline(DEFAULT_LIMITS.row_bytes + 1)
                        if len(raw) > DEFAULT_LIMITS.row_bytes or not raw.endswith(b'\n'):
                            raise ValueError('bounded canonical inventory row required')
                        item = checked_item(strict_json_loads(raw[:-1]))
                        if raw != canonical_bytes(item) + b'\n' or item['path'] in binding['controls']:
                            raise ValueError('noncanonical or reserved original inventory row')
                        try:
                            db.execute('INSERT INTO entry VALUES(?,?,?,?,?)',
                                       (next_progress['committed_rows'], item['path'], item['byte_count'], item['sha256'], item['mode']))
                        except sqlite3.IntegrityError as error:
                            raise ValueError('duplicate original inventory file') from error
                        next_progress['committed_rows'] += 1
                        next_progress['committed_offset'] = stream.tell()
                        next_progress['declared_payload_bytes'] += item['byte_count']
                    _unchanged(binding)
                    measured = _measurement(catalogue)
                    next_progress['measurement'] = measured
                    next_progress['peak_work_bytes'] = max(progress['peak_work_bytes'], measured['logical_bytes'], measured['reported_allocated_bytes'])
                    next_progress['elapsed_seconds'] = initial_elapsed + time.monotonic() - start
                    next_progress['remaining_rows'] = binding['inventory']['item_count'] - next_progress['committed_rows']
                    rate = next_progress['committed_rows'] / next_progress['elapsed_seconds']
                    next_progress['rows_per_second'] = rate
                    next_progress['eta_seconds'] = next_progress['remaining_rows'] / rate
                    if next_progress['peak_work_bytes'] > budget:
                        raise SnapshotResourceRefusal('catalogue work exceeds admitted peak')
                    _put(db, 'progress', next_progress)
                    db.commit()
                    progress = next_progress
                    batches += 1
                    if on_checkpoint:
                        on_checkpoint(dict(progress))
                    if max_batches is not None and batches >= max_batches and progress['committed_rows'] < binding['inventory']['item_count']:
                        return progress
                if stream.read(1) or stream.tell() != binding['inventory']['byte_count']:
                    raise ValueError('inventory tail differs from original descriptor')
                _validate_rows(db, binding, progress)
                _unchanged(binding)
                progress = {**progress, 'state': 'complete'}
                _put(db, 'progress', progress)
                db.commit()
            return progress


@contextmanager
def open_catalogue(descriptor, *, catalogue_path=None):
    """Verify sealed bytes and original inventory independently, source-free."""
    if isinstance(descriptor, (str, Path)):
        with _regular(descriptor) as stream:
            raw = stream.read(HEADER_BYTES + 1)
        if len(raw) > HEADER_BYTES:
            raise ValueError('catalogue descriptor exceeds cap')
        descriptor = strict_json_loads(raw)
    if descriptor.get('contract_version') != CONTRACT or descriptor.get('proof_scope') != 'original-declarations-only':
        raise ValueError('unsupported catalogue proof scope')
    validate_generated_object_envelope(descriptor['generated_object'])
    if (descriptor['generated_object']['schema'] != {'name': 'lattice-backup4-catalogue', 'version': 1}
            or descriptor['generated_object']['kind'] != 'lattice-backup4-catalogue'
            or descriptor['generated_object']['role'] != 'canonical'):
        raise ValueError('catalogue envelope schema differs')
    # A restored local location is explicit; immutable original locator bytes
    # remain in the descriptor and its source bindings.
    path = _exact(catalogue_path if catalogue_path is not None else descriptor['catalogue']['path'])
    with _regular(path) as stream:
        if any(Path(str(path) + suffix).exists() for suffix in ('-journal', '-wal', '-shm')):
            raise ValueError('sealed catalogue has SQLite companions')
        if os.fstat(stream.fileno()).st_size != descriptor['catalogue']['byte_count'] or _hash(stream) != descriptor['catalogue']['sha256']:
            raise ValueError('sealed catalogue byte identity differs')
        db = sqlite3.connect(path.as_uri() + '?mode=ro', uri=True)
        try:
            db.execute('PRAGMA trusted_schema=OFF')
            db.execute('PRAGMA query_only=ON')
            db.execute('PRAGMA cache_size=-8192')
            db.execute('PRAGMA mmap_size=0')
            db.execute('BEGIN')
            intent, progress = _get(db, 'intent'), _get(db, 'progress')
            if intent != descriptor['intent'] or progress != descriptor['progress'] or progress['state'] != 'complete':
                raise ValueError('sealed catalogue intent/completion differs')
            envelope = dict(_get(db, 'envelope'))
            envelope['sources'] = _sources(intent, descriptor['catalogue'])
            if envelope != descriptor['generated_object']:
                raise ValueError('catalogue envelope source bindings differ')
            if db.execute('PRAGMA integrity_check').fetchone() != ('ok',):
                raise ValueError('catalogue SQLite integrity differs')
            _validate_rows(db, intent['binding'], progress)
            yield db
        finally:
            db.close()


def _sources(intent, catalogue):
    return [{'ref': str(Path(intent['binding']['source']) / name), 'revision': None, 'sha256': row['sha256']}
            for name, row in intent['binding']['controls'].items()] + [
                {'ref': catalogue['path'], 'revision': None, 'sha256': catalogue['sha256']}] + [
                {'ref': str(Path(intent['producer']['code_home']) / name), 'revision': None, 'sha256': sha}
                for name, sha in intent['producer']['sources'].items()]


def seal_catalogue(catalogue):
    """Return a compact descriptor only after source-free row verification.

    The caller publishes this descriptor immutably. The DB is then frozen;
    recovery/remote validation must bind these bytes rather than modify it.
    """
    path = _exact(catalogue)
    with _regular(path) as stream:
        if any(Path(str(path) + suffix).exists() for suffix in ('-journal', '-wal', '-shm')):
            raise ValueError('sealed catalogue has SQLite companions')
        identity = {'path': str(path), 'byte_count': os.fstat(stream.fileno()).st_size, 'sha256': _hash(stream)}
        db = sqlite3.connect(path.as_uri() + '?mode=ro', uri=True)
        try:
            intent, progress, envelope = _get(db, 'intent'), _get(db, 'progress'), _get(db, 'envelope')
        finally:
            db.close()
    envelope['sources'] = _sources(intent, identity)
    descriptor = {'contract_version': CONTRACT, 'proof_scope': 'original-declarations-only', 'catalogue': identity,
                  'intent': intent, 'progress': progress, 'generated_object': envelope}
    with open_catalogue(descriptor):
        pass
    return descriptor


def iter_entries(connection, *, after_ordinal=-1, limit=None):
    """Yield bounded ordinal pages from an already verified open_catalogue."""
    if type(after_ordinal) is not int or after_ordinal < -1 or (limit is not None and (type(limit) is not int or not 1 <= limit <= MAX_FILES)):
        raise ValueError('invalid catalogue page boundary')
    rows = connection.execute('SELECT ordinal,path,byte_count,sha256,mode FROM entry WHERE ordinal>? ORDER BY ordinal LIMIT ?',
                              (after_ordinal, MAX_FILES if limit is None else limit))
    for ordinal, path, size, sha, mode in rows:
        yield {'ordinal': ordinal, 'path': path, 'byte_count': size, 'sha256': sha, 'mode': mode}


def _storage(path):
    path = _exact(path)
    spec = importlib.util.spec_from_file_location('backup4_capacity', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', type=Path, required=True)
    parser.add_argument('--catalogue', type=Path, required=True)
    parser.add_argument('--capacity-tool', type=Path, required=True)
    parser.add_argument('--expected-snapshot-sha256', required=True)
    parser.add_argument('--max-database-bytes', type=int, default=DEFAULT_DATABASE_BYTES)
    parser.add_argument('--max-batches', type=int)
    args = parser.parse_args(argv)
    storage = _storage(args.capacity_tool)
    emit = lambda value: print(json.dumps(value, sort_keys=True), flush=True)
    try:
        result = build_catalogue(args.source, args.catalogue, expected_snapshot_sha256=args.expected_snapshot_sha256, max_database_bytes=args.max_database_bytes,
                                max_batches=args.max_batches, on_checkpoint=emit,
                                admission=lambda path, size: storage.reservation(path, size, owner='lattice-backup4-catalogue'))
    except storage.InsufficientSpace as error:
        emit({'state': 'deferred', 'reason': str(error), 'planned_peak_bytes': planned_bytes(args.max_database_bytes)})
        return 0
    emit({'result': result})
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
