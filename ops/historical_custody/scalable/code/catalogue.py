"""Bounded Backup/4 declarations and restartable original-file proofs.

This is the inventory phase of historical custody, not a backup framework.
The caller holds the existing native operation lock and capacity reservation.
SQLite FULL transactions admit bounded batches; all population joins stay on
its disk-backed keys. Original manifests and payload encodings are never edited.
"""
from __future__ import annotations

from contextlib import closing, contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat

if __package__:
    from . import initialization as init
else:
    import initialization as init

MAX_FILES = 1_000_000
MAX_INVENTORY_BYTES = 512 * 1024**2
MAX_DATABASE_BYTES = 2 * 1024**3
LINE_BYTES = 65536
HEADER_BYTES = 1024**2
CHECKPOINT_FILES = 128
SCHEMA = """
CREATE TABLE meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
CREATE TABLE declaration(ordinal INTEGER PRIMARY KEY,path TEXT UNIQUE NOT NULL,
    bytes INTEGER NOT NULL,sha256 TEXT NOT NULL,mode INTEGER NOT NULL);
CREATE TABLE observed(path TEXT PRIMARY KEY,kind TEXT NOT NULL,bytes INTEGER NOT NULL,
    sha256 TEXT,mode INTEGER NOT NULL,token TEXT NOT NULL);
CREATE TABLE directory(path TEXT PRIMARY KEY,done INTEGER NOT NULL DEFAULT 0);
"""


def exact(path):
    path = Path(path).absolute()
    if path.resolve() != path:
        raise ValueError('redirected historical catalogue path: ' + str(path))
    return path


def token(info):
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns,
            info.st_ctime_ns, stat.S_IMODE(info.st_mode), info.st_nlink)


@contextmanager
def regular_stream(path, *, unaliased=True):
    path = exact(path)
    before = path.lstat()
    if not stat.S_ISREG(before.st_mode) or (unaliased and before.st_nlink != 1):
        raise ValueError('unaliased regular file required: ' + str(path))
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(descriptor, 'rb') as stream:
        if token(os.fstat(stream.fileno())) != token(before):
            raise ValueError('file changed before reading: ' + str(path))
        yield stream
        if token(path.lstat()) != token(before):
            raise ValueError('file changed while reading: ' + str(path))


def digest(path, *, unaliased=True):
    """Hash bounded blocks while refusing a changed or redirected file."""
    path = exact(path)
    before = path.lstat()
    if not stat.S_ISREG(before.st_mode) or (unaliased and before.st_nlink != 1):
        raise ValueError('unaliased regular file required: ' + str(path))
    result = hashlib.sha256()
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(descriptor, 'rb') as stream:
        if token(os.fstat(stream.fileno())) != token(before):
            raise ValueError('file changed before hashing: ' + str(path))
        while block := stream.read(1024**2):
            result.update(block)
    if token(path.lstat()) != token(before):
        raise ValueError('file changed while hashing: ' + str(path))
    return result.hexdigest()


def loads(raw):
    def unique(pairs):
        value = {}
        for key, item in pairs:
            if key in value:
                raise ValueError('duplicate JSON field: ' + key)
            value[key] = item
        return value
    return json.loads(raw, object_pairs_hook=unique)


def relative(value):
    if not isinstance(value, str) or not value or '\x00' in value:
        raise ValueError('unsafe inventory address')
    path = Path(value)
    if (len(os.fsencode(value)) > 4096 or path.is_absolute()
            or path.as_posix() != value or '..' in path.parts or value == '.'):
        raise ValueError('unsafe inventory address')
    return value


def declaration(raw):
    value = loads(raw)
    path = relative(value['path'])
    if path in {'snapshot.json', 'inventory.jsonl'}:
        raise ValueError('reserved control-file declaration')
    size, sha, mode = value['byte_count'], value['sha256'], value['mode']
    if (type(size) is not int or not 0 <= size < 2**63
            or not isinstance(sha, str) or not re.fullmatch('[0-9a-f]{64}', sha)
            or type(mode) is not int or not 0 <= mode <= 0o7777):
        raise ValueError('invalid inventory file identity')
    return path, size, sha, mode


def header(source):
    source = exact(source)
    if (source.parent.name != 'backups' or not source.is_dir()
            or not re.fullmatch(r'\d{8}T\d{6}-[0-9a-f-]+', source.name)):
        raise ValueError('exact finalized Backup/4 generation required')
    manifest = exact(source/'snapshot.json')
    with regular_stream(manifest) as stream:
        raw = stream.read(HEADER_BYTES + 1)
    if len(raw) > HEADER_BYTES:
        raise ValueError('historical manifest exceeds bounded document size')
    value = loads(raw)
    descriptor, database = value.get('inventory', {}), value.get('database', {})
    if (value.get('contract_version') != 'LatticeBackup/4.0'
            or descriptor.get('path') != 'inventory.jsonl'
            or descriptor.get('encoding') != 'canonical-jsonl-v1'
            or type(descriptor.get('item_count')) is not int
            or not 1 <= descriptor['item_count'] <= MAX_FILES
            or type(descriptor.get('byte_count')) is not int
            or not 1 <= descriptor['byte_count'] <= MAX_INVENTORY_BYTES
            or not isinstance(descriptor.get('sha256'), str)
            or not re.fullmatch('[0-9a-f]{64}', descriptor['sha256'])
            or database.get('path') != 'lattice.sqlite3.gz'
            or database.get('encoding') != 'gzip'
            or type(database.get('byte_count')) is not int
            or not 512 <= database['byte_count'] < 2**63
            or not isinstance(database.get('sha256'), str)
            or not re.fullmatch('[0-9a-f]{64}', database['sha256'])):
        raise ValueError('unsupported historical descriptor')
    return value


def inspect_generation(source):
    """Read-only admission estimate; the catalogue later proves uniqueness."""
    source = exact(source)
    manifest = source/'snapshot.json'
    manifest_token = token(manifest.lstat())
    value = header(source)
    descriptor = value['inventory']
    inventory = exact(source/'inventory.jsonl')
    before = token(inventory.lstat())
    if inventory.stat().st_size != descriptor['byte_count']:
        raise ValueError('inventory byte count differs')
    total, count, database_seen, identity = 0, 0, False, hashlib.sha256()
    with regular_stream(inventory) as stream:
        while raw := stream.readline(LINE_BYTES + 1):
            if len(raw) > LINE_BYTES or count >= MAX_FILES:
                raise ValueError('bounded inventory row population exceeded')
            path, size, _sha, _mode = declaration(raw)
            count += 1
            total += size
            database_seen |= path == value['database']['path']
            identity.update(raw)
    if (token(inventory.lstat()) != before or count != descriptor['item_count']
            or identity.hexdigest() != descriptor['sha256'] or not database_seen):
        raise ValueError('original inventory identity/count differs')
    controls = sum((source/name).stat().st_size for name in ('snapshot.json', 'inventory.jsonl'))
    manifest_sha = digest(manifest)
    if token(manifest.lstat()) != manifest_token or token(inventory.lstat()) != before:
        raise ValueError('historical descriptors changed during inspection')
    return value, {'source_bytes': total + controls, 'file_count': count + 2,
                   'manifest_sha256': manifest_sha,
                   'inventory_sha256': identity.hexdigest()}


class Catalogue:
    """One plan-bound producer catalogue; close before publishing its digest."""

    def __init__(self, home, source, plan_sha256, *, max_database_bytes=MAX_DATABASE_BYTES):
        self.home, self.source = exact(home), exact(source)
        self.header, self.summary = inspect_generation(self.source)
        self.intent = {'contract_version': 'HistoricalCatalogue/1.0',
                       'source': str(self.source), 'source_root': list(token(self.source.stat())),
                       'plan_sha256': plan_sha256, **self.summary,
                       'max_database_bytes': max_database_bytes}
        if type(max_database_bytes) is not int or not 65536 <= max_database_bytes <= MAX_DATABASE_BYTES:
            raise ValueError('bounded catalogue byte ceiling required')
        if not self.home.exists():
            # Serialize only the tiny initial schema, never a population. The
            # native initializer publishes the database and owner atomically.
            with closing(sqlite3.connect(':memory:')) as initial:
                initial.executescript(SCHEMA)
                initial.execute('INSERT INTO meta VALUES(?,?)', ('intent', json.dumps(self.intent, sort_keys=True)))
                initial.commit()
                raw = initial.serialize()
            init.owned_directory(self.home, self.intent, files={'index.sqlite': raw})
        else:
            init.owned_directory(self.home, self.intent)
        self.path = exact(self.home/'index.sqlite')
        if self.path.stat().st_size > max_database_bytes or self.path.stat().st_nlink != 1:
            raise ValueError('catalogue database exceeds ownership/capacity boundary')
        self.db = sqlite3.connect(self.path.as_uri()+'?mode=rw', uri=True)
        try:
            self.db.execute('PRAGMA synchronous=FULL')
            self.db.execute('PRAGMA temp_store=FILE')
            self.db.execute('PRAGMA cache_size=-8192')
            self.db.execute('PRAGMA mmap_size=0')
            size = self.db.execute('PRAGMA page_size').fetchone()[0]
            self.db.execute('PRAGMA max_page_count='+str(max_database_bytes//size))
            if json.loads(self.db.execute("SELECT value FROM meta WHERE key='intent'").fetchone()[0]) != self.intent:
                raise ValueError('catalogue input binding differs')
        except BaseException:
            self.db.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *_error):
        self.db.close()  # An uncommitted active batch rolls back.

    def get(self, key, default=None):
        row = self.db.execute('SELECT value FROM meta WHERE key=?', (key,)).fetchone()
        return default if row is None else json.loads(row[0])

    def put(self, key, value):
        self.db.execute('INSERT OR REPLACE INTO meta VALUES(?,?)', (key, json.dumps(value, sort_keys=True)))

    def import_declarations(self, *, on_checkpoint=None):
        if self.get('declarations_complete', False):
            return
        count, offset = self.get('declared_count', 0), self.get('declared_offset', 0)
        with regular_stream(self.source/'inventory.jsonl') as stream:
            stream.seek(offset)
            while raw := stream.readline(LINE_BYTES + 1):
                if len(raw) > LINE_BYTES or count >= self.header['inventory']['item_count']:
                    raise ValueError('bounded declaration stream differs')
                row = declaration(raw)
                try:
                    self.db.execute('INSERT INTO declaration VALUES(?,?,?,?,?)', (count, *row))
                except sqlite3.IntegrityError as error:
                    raise ValueError('duplicate historical declaration') from error
                count += 1
                if count % CHECKPOINT_FILES == 0:
                    self.put('declared_count', count)
                    self.put('declared_offset', stream.tell())
                    self.db.commit()
                    if on_checkpoint:
                        on_checkpoint({'phase': 'declarations', 'committed_files': count})
            if count != self.header['inventory']['item_count']:
                raise ValueError('original declaration count differs')
        for ordinal, name in enumerate(('snapshot.json', 'inventory.jsonl'), count):
            path = self.source/name
            self.db.execute('INSERT INTO declaration VALUES(?,?,?,?,?)',
                            (ordinal, name, path.stat().st_size, digest(path), stat.S_IMODE(path.stat().st_mode)))
        self.put('declarations_complete', True)
        self.db.execute("INSERT INTO directory(path) VALUES('')")
        self.db.commit()

    def _unchanged(self):
        if list(token(self.source.stat())) != self.intent['source_root']:
            raise ValueError('frozen source root changed')
        for path, saved in self.db.execute('SELECT path,token FROM observed'):
            if list(token(exact(self.source/path).lstat())) != json.loads(saved):
                raise ValueError('frozen source changed since checkpoint: '+path)

    def scan(self, *, on_checkpoint=None, on_activity=None):
        self.import_declarations(on_checkpoint=on_checkpoint)
        self._unchanged()
        if self.get('complete', False):
            self._prove_complete()
            return self.statistics()
        new_files = new_entries = 0
        stats = self.statistics()
        while pending := self.db.execute('SELECT path FROM directory WHERE done=0 ORDER BY path LIMIT 1').fetchone():
            directory = exact(self.source/pending[0])
            before = token(directory.stat())
            with os.scandir(directory) as entries:
                for entry in entries:
                    path = exact(Path(entry.path))
                    key = relative(path.relative_to(self.source).as_posix())
                    info = path.lstat()
                    kind = 'file' if stat.S_ISREG(info.st_mode) else 'directory' if stat.S_ISDIR(info.st_mode) else None
                    if kind is None or (kind == 'file' and info.st_nlink != 1):
                        raise ValueError('unsupported historical entry: '+key)
                    previous = self.db.execute('SELECT token FROM observed WHERE path=?', (key,)).fetchone()
                    if previous is not None:
                        if json.loads(previous[0]) != list(token(info)):
                            raise ValueError('frozen source changed since checkpoint: '+key)
                        continue
                    sha = None
                    if kind == 'file':
                        declared = self.db.execute('SELECT bytes,sha256,mode FROM declaration WHERE path=?', (key,)).fetchone()
                        if declared is None:
                            raise ValueError('undeclared historical payload: '+key)
                        if (info.st_size, stat.S_IMODE(info.st_mode)) != (declared[0], declared[2]):
                            raise ValueError('source size/mode disagrees with original inventory: '+key)
                        if on_activity:
                            on_activity({'phase': 'hashing', 'path': key, 'byte_count': info.st_size})
                        sha = digest(path)
                        if declared != (info.st_size, sha, stat.S_IMODE(info.st_mode)):
                            raise ValueError('source disagrees with original inventory: '+key)
                        new_files += 1
                    else:
                        self.db.execute('INSERT INTO directory(path) VALUES(?)', (key,))
                    self.db.execute('INSERT INTO observed VALUES(?,?,?,?,?,?)',
                                    (key, kind, info.st_size if kind == 'file' else 0, sha,
                                     stat.S_IMODE(info.st_mode), json.dumps(token(info))))
                    new_entries += 1
                    stats['committed_entries'] += 1
                    if kind == 'file':
                        stats['committed_files'] += 1
                        stats['committed_bytes'] += info.st_size
                    if stats['committed_entries'] > 2*self.summary['file_count']+1024:
                        raise ValueError('historical directory population exceeds admission')
                    if new_entries % CHECKPOINT_FILES == 0:
                        self.put('statistics', stats)
                        self.db.commit()
                        if on_checkpoint:
                            on_checkpoint({'phase': 'inventory', **stats, 'new_files': new_files})
            if token(directory.stat()) != before:
                raise ValueError('historical directory changed while scanning')
            self.db.execute('UPDATE directory SET done=1 WHERE path=?', (pending[0],))
            self.put('statistics', stats)
            self.db.commit()
        self._unchanged()
        self._prove_complete()
        self.put('complete', True)
        self.db.commit()
        return self.statistics()

    def _prove_complete(self):
        if (not self.get('declarations_complete', False)
                or self.db.execute('SELECT count(*) FROM declaration').fetchone()[0] != self.summary['file_count']):
            raise ValueError('incomplete original declaration population')
        missing = self.db.execute("SELECT d.path FROM declaration d WHERE NOT EXISTS(SELECT 1 FROM observed o WHERE o.path=d.path AND o.kind='file' AND o.bytes=d.bytes AND o.sha256=d.sha256 AND o.mode=d.mode) LIMIT 1").fetchone()
        if missing:
            raise ValueError('missing or mismatched original historical payload: '+missing[0])
        extra = self.db.execute("SELECT o.path FROM observed o WHERE o.kind NOT IN ('file','directory') OR (o.kind='file' AND NOT EXISTS(SELECT 1 FROM declaration d WHERE d.path=o.path)) LIMIT 1").fetchone()
        if extra:
            raise ValueError('undeclared historical proof: '+extra[0])
        files, size = self.db.execute("SELECT count(*),coalesce(sum(bytes),0) FROM observed WHERE kind='file'").fetchone()
        actual = {'committed_files': files, 'committed_bytes': size,
                  'committed_entries': self.db.execute('SELECT count(*) FROM observed').fetchone()[0]}
        if actual != self.statistics() or actual['committed_entries'] > 2*self.summary['file_count']+1024:
            raise ValueError('catalogue checkpoint counters differ from rows')

    def statistics(self):
        return self.get('statistics', {'committed_files': 0, 'committed_bytes': 0, 'committed_entries': 0})
