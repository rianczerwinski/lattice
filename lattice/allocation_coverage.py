"""Durable cooperative writer intent, independent of allocation credit.

Registration commits before an admitted writer runs. Connection/process loss
never closes a writer. Closure needs the existing lifecycle authority; accepting
a revision-bound measurement only settles its named registrations. This module
cannot certify a domain or publish an inventory generation.
"""
from contextlib import closing, contextmanager
from dataclasses import dataclass
import json
from pathlib import Path
import sqlite3
import stat
import time
import uuid

from .durability import sync_directory
from .file_birth import birth, lstat as allocation_lstat


SCHEMA = 1
LIMIT = 256


class CoverageChanged(OSError):
    """The captured writer set is no longer a settlement authority."""


@dataclass(frozen=True)
class Registration:
    owner: str
    token: str
    revision: int


@dataclass(frozen=True)
class Measurement:
    epoch: str
    revision: int
    scopes: tuple[str, ...]
    registrations: tuple[Registration, ...]


def _text(value):
    if not isinstance(value, str) or not value or len(value.encode()) > 4096:
        raise ValueError('bounded nonempty coverage identity/reference required')
    return value


def _path(value):
    path = Path(value)
    if (not path.is_absolute() or path.resolve() != path or
            len(path.parts) > 256 or len(str(path).encode()) > 4096):
        raise OSError('unredirected bounded absolute coverage scope required')
    return path


def _anchor(path):
    info = allocation_lstat(path)
    if not stat.S_ISDIR(info.st_mode):
        raise OSError('coverage root must be an existing directory')
    return [info.st_dev, info.st_ino]


def _member(path):
    info = allocation_lstat(path)
    return (info.st_dev, info.st_ino,
            birth(info))


def family(home):
    """Fixed SQLite family; no directory enumeration or payload read."""
    home = Path(home)
    database = home / 'ledger.sqlite3'
    return (home, database, *(Path(str(database) + suffix)
                            for suffix in ('-journal', '-wal', '-shm')))


class WriterCoverage:
    def __init__(self, repository, control, lease, *, outputs=(), resources=None,
                 observer=None, check=lambda: None):
        self.repository, self.control = _path(repository), _path(control)
        self.lease, self.check = lease, check
        lease.validate(self.repository)
        self.roots = tuple(dict.fromkeys(map(_path, (repository, control, *outputs))))
        self.anchors = {str(path): _anchor(path) for path in self.roots}
        binding = json.dumps({str(path): self.anchors[str(path)]
                              for path in (self.repository, self.control)}, sort_keys=True)
        self.home = _path(self.control / 'allocation-inventory')
        self.path = self.home / 'ledger.sqlite3'
        self.resources, self.tracked, self.db = resources, None, None
        self.observer = observer
        # Capture existing allocation before mkdir, open, recovery or migration.
        # The ordinary ledger retains its own original inode bases/highwaters.
        self.preopen = []
        for path in family(self.home):
            _path(path)
            try:
                info = allocation_lstat(path)
            except FileNotFoundError:
                continue
            if not (stat.S_ISREG(info.st_mode) or
                    path == self.home and stat.S_ISDIR(info.st_mode)):
                raise OSError('special coverage control family member')
            self.preopen.append((str(path), info.st_dev, info.st_ino,
                                 max(info.st_size, info.st_blocks * 512)))
        try:
            # Queue observation outside this connection's transactions. Keep
            # the finite family mutable, including after resource unregister.
            if observer is not None:
                from .installed_accounting import preopen_family
                preopen_family(observer, family(self.home))
            if resources is not None:
                self.tracked = resources.register(self.path, sqlite=True)
                resources.poll(force=True)
            self.home.mkdir(mode=0o700, exist_ok=True)
            sync_directory(self.control)
            self.db = sqlite3.connect(self.path, timeout=0.1, isolation_level=None)
            self.store_identity, self.home_identity = _member(self.path), _member(self.home)
            self.db.executescript('''
                PRAGMA journal_mode=PERSIST; PRAGMA journal_size_limit=-1;
                PRAGMA synchronous=FULL; PRAGMA fullfsync=ON;
                PRAGMA cache_size=-1024; PRAGMA temp_store=MEMORY;
            ''')
            if resources is not None:
                size = self.db.execute('PRAGMA page_size').fetchone()[0]
                self.db.execute('PRAGMA max_page_count=' + str(max(1, resources.max_spool_bytes // size)))
            with self._transaction():
                version = self.db.execute('PRAGMA user_version').fetchone()[0]
                # Shared inventory will add versioned tables later. Never reset
                # another component's user_version or reinterpret a newer DB.
                if version != 0:
                    raise OSError('unsupported shared allocation database version')
                self.db.execute('CREATE TABLE IF NOT EXISTS wc_meta(k TEXT PRIMARY KEY,v TEXT NOT NULL)')
                existing = self._get('schema')
                if existing is not None and existing != str(SCHEMA):
                    raise OSError('unsupported writer coverage schema')
                self.db.execute('''CREATE TABLE IF NOT EXISTS wc_writers(
                    token TEXT PRIMARY KEY,owner TEXT NOT NULL,route TEXT NOT NULL,
                    revision INTEGER NOT NULL,state TEXT NOT NULL,
                    scopes TEXT NOT NULL,closure TEXT,measurement TEXT)''')
                self.db.execute('''CREATE INDEX IF NOT EXISTS wc_dirty_tokens
                    ON wc_writers(token) WHERE state!='settled' ''')
                self.db.execute('''CREATE TABLE IF NOT EXISTS wc_scopes(
                    path TEXT NOT NULL,token TEXT NOT NULL,PRIMARY KEY(path,token))''')
                self.db.execute('CREATE INDEX IF NOT EXISTS wc_scope_tokens ON wc_scopes(token)')
                self.db.execute('''CREATE TABLE IF NOT EXISTS wc_barriers(
                    key TEXT PRIMARY KEY,scope TEXT NOT NULL,reason TEXT NOT NULL,revision INTEGER NOT NULL)''')
                self.db.execute('CREATE INDEX IF NOT EXISTS wc_barrier_scopes ON wc_barriers(scope,key)')
                if existing is None:
                    for key, value in (('schema', str(SCHEMA)), ('binding', binding),
                                       ('epoch', uuid.uuid4().hex), ('revision', '0'),
                                       ('dirty', '0'), ('active', '0')):
                        self._put(key, value)
                elif self._get('binding') != binding:
                    raise OSError('writer coverage repository/control identity changed')
                # No route in this layer can clear these barriers. In particular,
                # an old executable can still write without opening this DB.
                for root in self.roots:
                    key = 'unqualified:' + str(root)
                    if self.db.execute('SELECT 1 FROM wc_barriers WHERE key=?', (key,)).fetchone() is None:
                        self.db.execute('INSERT INTO wc_barriers VALUES(?,?,?,?)',
                            (key, str(root), 'legacy/preparation/tail writers not yet mediated; reuse disabled', self._bump()))
            sync_directory(self.home)
            if resources is not None:
                resources.poll(force=True)
        except BaseException:
            self.close()
            raise

    def _get(self, key):
        row = self.db.execute('SELECT v FROM wc_meta WHERE k=?', (key,)).fetchone()
        return row[0] if row else None

    def _put(self, key, value):
        self.db.execute('INSERT OR REPLACE INTO wc_meta VALUES(?,?)', (key, str(value)))

    def _bump(self):
        value = int(self._get('revision')) + 1
        self._put('revision', value)
        return value

    def _count(self, key, delta):
        self._put(key, int(self._get(key)) + delta)

    @contextmanager
    def _transaction(self):
        self.check()
        self.lease.validate(self.repository)
        for path in self.roots:
            if _anchor(_path(path)) != self.anchors[str(path)]:
                raise OSError('coverage ownership root replaced')
        if (_member(_path(self.path)) != self.store_identity or
                _member(_path(self.home)) != self.home_identity):
            raise OSError('writer coverage database/home replaced')
        self.db.execute('BEGIN IMMEDIATE')
        try:
            yield
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def validate_inventory(self, number, *, excluded=()):
        """Reject dirty reopening of a skipped scope through ANY connection.

        New/current scopes remain supported. A closed historical scope may be
        written after durable registration between jobs, but cannot authorize a
        complete observation against the older pin until entry reconciles it.
        Caller already owns this connection's transaction.
        """
        if number is None or self.db.execute("SELECT 1 FROM sqlite_master WHERE name='inv_members'").fetchone() is None:
            return
        cursor=''
        began=time.monotonic()
        while True:
            rows=self.db.execute("SELECT token,scopes FROM wc_writers INDEXED BY wc_dirty_tokens WHERE state!='settled' AND token>? ORDER BY token LIMIT 256",(cursor,)).fetchall()
            if not rows:
                break
            self.check()
            if time.monotonic()-began>=6.0:
                raise CoverageChanged('inventory coverage validation stale')
            for token,raw in rows:
                for scope in map(Path,json.loads(raw)):
                    if any(scope.is_relative_to(p) for p in excluded):
                        continue
                    # Descendant checks cover a broad writer over closed history;
                    # ancestor lookups cover a narrow file reopened inside it.
                    low=str(scope).rstrip('/')+'/'
                    row=self.db.execute("""SELECT 1 FROM inv_members WHERE path>=? AND path<?
                        AND start<=? AND (until IS NULL OR until>?)
                        AND domain='control' AND kind='directory' AND recurring=0 AND mutable=0 LIMIT 1""",
                        (low,low[:-1]+'0',number,number)).fetchone()
                    if row:
                        raise CoverageChanged('closed shared history reopened; reconcile before sampling')
                    for path in (scope,*scope.parents):
                        if path in (self.repository,self.control):
                            break
                        row=self.db.execute("""SELECT recurring,mutable,domain,kind FROM inv_members WHERE path=?
                            AND start<=? AND (until IS NULL OR until>?) ORDER BY start DESC LIMIT 1""",
                            (str(path),number,number)).fetchone()
                        if row==(0,0,'control','directory'):
                            raise CoverageChanged('closed shared history reopened; reconcile before sampling')

            cursor=rows[-1][0]

    def _scopes(self, scopes):
        scopes = tuple(sorted(set(str(_path(path)) for path in scopes)))
        if not scopes or len(scopes) > 32:
            raise ValueError('one to 32 coverage scopes required')
        if any(not any(Path(path).is_relative_to(root) for root in self.roots) for path in scopes):
            raise OSError('coverage scope outside declared ownership')
        return scopes

    def _revoke_retired(self, scopes):
        if self.db.execute("SELECT 1 FROM sqlite_master WHERE name='wc_retired'").fetchone() is None:
            return
        for scope in scopes:
            prefix = scope.rstrip('/') + '/'
            self.db.execute("UPDATE wc_retired SET state='invalid' WHERE scope>=? AND scope<?",
                            (prefix, prefix[:-1]+'0'))
            for parent in (Path(scope), *Path(scope).parents):
                self.db.execute("UPDATE wc_retired SET state='invalid' WHERE scope=?", (str(parent),))

    def begin(self, owner, token, scopes, *, route):
        owner, token, route = _text(owner), _text(token), _text(route)
        scopes = self._scopes(scopes)
        raw = json.dumps(scopes)
        guard=getattr(self,'inventory_guard',None)
        if guard is not None:
            guard(scopes)
        with self._transaction():
            row = self.db.execute('SELECT owner,route,scopes,revision,state FROM wc_writers WHERE token=?', (token,)).fetchone()
            if row is not None:
                if row[:3] != (owner, route, raw) or row[4] != 'active':
                    raise CoverageChanged('writer token collision/reopen requires exact revision')
                return Registration(owner, token, row[3])
            self._revoke_retired(scopes)
            revision = self._bump()
            self.db.execute('INSERT INTO wc_writers VALUES(?,?,?,?,?,?,NULL,NULL)',
                            (token, owner, route, revision, 'active', raw))
            self.db.executemany('INSERT INTO wc_scopes VALUES(?,?)', ((path, token) for path in scopes))
            self._count('dirty', 1)
            self._count('active', 1)
        return Registration(owner, token, revision)

    def _writer(self, registration):
        row = self.db.execute('SELECT owner,revision,state,scopes FROM wc_writers WHERE token=?',
                              (registration.token,)).fetchone()
        if row is None or row[:2] != (registration.owner, registration.revision):
            raise CoverageChanged('writer owner/token/revision changed')
        return row

    def closed(self, registration, *, closure_ref):
        """Caller supplies qualified closure; a normal return/PID is insufficient."""
        _text(closure_ref)
        with self._transaction():
            row = self._writer(registration)
            if row[2] != 'active':
                raise CoverageChanged('writer is not active')
            revision = self._bump()
            self.db.execute("UPDATE wc_writers SET state='closed',revision=?,closure=? WHERE token=?",
                            (revision, closure_ref, registration.token))
            self._count('active', -1)
        return Registration(registration.owner, registration.token, revision)

    def reopen(self, registration):
        with self._transaction():
            row = self._writer(registration)
            guard=getattr(self,'inventory_guard',None)
            if guard is not None:
                guard(json.loads(row[3]))
            if row[2] == 'active':
                raise CoverageChanged('writer is already active')
            self._revoke_retired(json.loads(row[3]))
            revision = self._bump()
            self.db.execute("UPDATE wc_writers SET state='active',revision=?,closure=NULL,measurement=NULL WHERE token=?",
                            (revision, registration.token))
            self.db.executemany('INSERT OR IGNORE INTO wc_scopes VALUES(?,?)',
                                ((path, registration.token) for path in json.loads(row[3])))
            self._count('active', 1)
            if row[2] == 'settled':
                self._count('dirty', 1)
        return Registration(registration.owner, registration.token, revision)

    def invalidate(self, scope, *, key, reason):
        """A mediated legacy launch calls this BEFORE its first effect."""
        scope, = self._scopes((scope,))
        _text(key); _text(reason)
        with self._transaction():
            old = self.db.execute('SELECT scope FROM wc_barriers WHERE key=?', (key,)).fetchone()
            if old is not None and old[0] != scope:
                raise CoverageChanged('invalidation key cannot replace a different affected scope')
            self._revoke_retired((scope,))
            revision = self._bump()
            self.db.execute('INSERT OR REPLACE INTO wc_barriers VALUES(?,?,?,?)',
                            (key, scope, reason, revision))

    def _overlap(self, scopes):
        tokens = set()
        for scope in scopes:
            prefix = scope.rstrip('/') + '/'
            queries = [('SELECT token FROM wc_scopes WHERE path>=? AND path<? LIMIT ?',
                        (prefix, prefix[:-1] + '0', LIMIT + 1))]
            for parent in (Path(scope), *Path(scope).parents):
                queries.append(('SELECT token FROM wc_scopes WHERE path=? LIMIT ?',
                                (str(parent), LIMIT + 1)))
            for sql, arguments in queries:
                rows = self.db.execute(sql, arguments).fetchall()
                if len(rows) > LIMIT:
                    raise OSError('overlapping writer coverage exceeds bounded measurement')
                tokens.update(row[0] for row in rows)
                if len(tokens) > LIMIT:
                    raise OSError('overlapping writer coverage exceeds bounded measurement')
        registrations = []
        for token in sorted(tokens):
            owner, revision, state, raw = self.db.execute(
                'SELECT owner,revision,state,scopes FROM wc_writers WHERE token=?', (token,)).fetchone()
            if state != 'closed':
                raise CoverageChanged('overlapping unresolved writer remains active')
            if any(not any(Path(path).is_relative_to(scope) for scope in scopes) for path in json.loads(raw)):
                raise CoverageChanged('measurement omits part of an overlapping registration')
            registrations.append(Registration(owner, token, revision))
        return tuple(registrations)

    def capture(self, scopes):
        """Capture BEFORE independent measurement; no filesystem census here."""
        scopes = self._scopes(scopes)
        with self._transaction():
            return Measurement(self._get('epoch'), int(self._get('revision')),
                               scopes, self._overlap(scopes))

    def settle(self, captured, *, measurement_ref):
        """Settle intent only. Inventory rows/totals/publication are absent here."""
        _text(measurement_ref)
        scopes = self._scopes(captured.scopes)
        with self._transaction():
            if (captured.epoch != self._get('epoch') or
                    captured.revision != int(self._get('revision'))):
                raise CoverageChanged('measurement generation changed; remeasure')
            if not captured.registrations or captured.registrations != self._overlap(scopes):
                raise CoverageChanged('measurement omits/changes covered writer revisions')
            revision = self._bump()
            for registration in captured.registrations:
                self.db.execute("UPDATE wc_writers SET state='settled',revision=?,measurement=? WHERE token=?",
                                (revision, measurement_ref, registration.token))
                self.db.execute('DELETE FROM wc_scopes WHERE token=?', (registration.token,))
            self._count('dirty', -len(captured.registrations))
        return revision

    def pending(self, *, after='', limit=LIMIT):
        if type(limit) is not int or not 1 <= limit <= LIMIT:
            raise ValueError('bounded coverage page required')
        if after:
            _text(after)
        with self._transaction():
            rows = self.db.execute("SELECT token,owner,revision,state,scopes FROM wc_writers WHERE state!='settled' AND token>? ORDER BY token LIMIT ?",
                                   (after, limit + 1)).fetchall()
            return dict(epoch=self._get('epoch'), revision=int(self._get('revision')),
                        dirty=int(self._get('dirty')), active=int(self._get('active')),
                        rows=rows[:limit], consumed=len(rows[:limit]),
                        has_more=len(rows) > limit, next_cursor=rows[limit-1][0] if len(rows) > limit else None,
                        reuse_enabled=False, recurring_pruning_enabled=False,
                        reason='coverage activation/inventory publication/recurring retirement not implemented')

    def close(self):
        try:
            if self.db is not None:
                if self.observer is not None:
                    from .installed_accounting import preopen_family
                    preopen_family(self.observer, family(self.home))
                self.db.close()
                self.db = None
        finally:
            try:
                if self.tracked is not None:
                    tracked, self.tracked = self.tracked, None
                    self.resources.unregister(tracked)
            finally:
                if self.observer is not None:
                    from .installed_accounting import preopen_family
                    preopen_family(self.observer, family(self.home))


@contextmanager
def observed_writers(repository, control, lease, *, execution, attempt_id,
                     outputs, resources, observer, check):
    """Admit one observed block; never infer full writer closure on return.

    Entry preparation, excluded ledgers, native descendants and post-block tails
    prevent this block's return from proving whole-scope quiescence. Leave the
    registration active for a future qualified lifecycle adapter, also on error.
    """
    with observer.activate(), closing(WriterCoverage(repository, control, lease, outputs=outputs,
            resources=resources, observer=observer, check=check)) as coverage:
        registration = coverage.begin(execution + ':' + (attempt_id or 'unspecified'),
            uuid.uuid4().hex, (repository, control, *outputs), route='observed_operation')
        yield registration
