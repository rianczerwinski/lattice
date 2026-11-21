"""Incremental named allocation for qualified, exclusively mediated capture trees.

No receipt certifies installed routes by itself. The injected qualifier must
bind code, roots, exclusive writers and legacy exclusion, including reentry.
The execution ledger retains its original baseline and positive inode maxima.
"""
from contextlib import contextmanager
from contextvars import ContextVar
import json
from pathlib import Path
import stat
import time
import uuid

from functools import wraps

from .backup_allocation import signature, birth
from .file_birth import lstat as allocation_lstat
from .snapshot_index import SnapshotResourceRefusal

PAGE = 256
DEPTH = 64
# At most 64 * 64 named paths stay live: below the unchanged 8192 sample
# arena, with room for roots and other observations. Existing PAGE also holds.
PUBLICATION_MEMBERS = 64
_PUBLICATION_GROUP = ContextVar('capture_publication_group', default=None)


def ledger_serialized(method):
    @wraps(method)
    def call(self, *args, **kwargs):
        with self.ledger.observation(), self.ledger.serialized():
            self.ledger.lease.validate(self.ledger.repository)
            return method(self,*args,**kwargs)
    return call


class MemberAccounting:
    def __init__(self, ledger, qualifier):
        if qualifier is None:
            raise OSError('capture member accounting requires installed-route qualification')
        self.ledger, self.qualifier = ledger, qualifier
        with ledger.serialized():
            ledger.db.executescript('''
                CREATE TABLE IF NOT EXISTS member_roots(
                    scope TEXT PRIMARY KEY,token TEXT NOT NULL,binding TEXT NOT NULL,
                    revision INTEGER NOT NULL,state TEXT NOT NULL,cursor TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS member_paths(
                    scope TEXT,path TEXT,identity TEXT NOT NULL,PRIMARY KEY(scope,path));
                CREATE TABLE IF NOT EXISTS member_effects(
                    token TEXT PRIMARY KEY,scope TEXT NOT NULL,revision INTEGER NOT NULL,
                    paths TEXT NOT NULL,state TEXT NOT NULL);
                CREATE INDEX IF NOT EXISTS member_effect_scope ON member_effects(scope);
            ''')
        ledger.member_accounting = self

    def owner(self, path):
        path = Path(path)
        for candidate in (path, *path.parents):
            row = self.ledger.db.execute('SELECT scope FROM member_roots WHERE scope=?', (str(candidate),)).fetchone()
            if row:
                return row[0]
        return None

    def _root(self, scope):
        row = self.ledger.db.execute('SELECT token,binding,revision,state,cursor FROM member_roots WHERE scope=?', (str(scope),)).fetchone()
        if row is None:
            raise OSError('unknown capture tree; legacy scan required')
        if self.qualifier.validate(json.loads(row[1]), self.ledger.lease) is not True:
            raise OSError('capture member route/legacy qualification unavailable')
        return row

    def require_effect(self, path):
        scope = self.owner(path)
        self._root(scope)
        rows = self.ledger.db.execute('SELECT paths,state FROM member_effects WHERE scope=? LIMIT ?', (scope,PAGE+1)).fetchall()
        if len(rows) > PAGE or not any(state == 'active' and str(path) in json.loads(paths) for paths,state in rows):
            raise OSError('capture writer requires committed member intent before effects')

    @ledger_serialized
    def claim(self, path):
        scope = str(self.ledger.safe(path))
        if self.ledger.get('phase') != 'sealed' or self.ledger.domain(Path(scope)) != 'control':
            raise OSError('capture member claim requires sealed control baseline')
        if Path(scope).exists() or Path(scope).is_symlink():
            raise OSError('existing capture needs explicit qualified reentry; no legacy adoption')
        roots = self.ledger.db.execute('SELECT scope FROM member_roots LIMIT ?', (PAGE+1,)).fetchall()
        if len(roots) >= PAGE or any(Path(scope).is_relative_to(p) or Path(p).is_relative_to(scope) for (p,) in roots):
            raise OSError('overlapping or over-bound capture root')
        binding = self.qualifier.capture_scope(Path(scope), self.ledger.lease)
        if (binding.get('scope') != scope or binding.get('execution') != self.ledger.execution
                or binding.get('baseline') != self.ledger.baseline
                or self.qualifier.validate(binding, self.ledger.lease) is not True):
            raise OSError('capture member qualification binding differs')
        token = uuid.uuid4().hex
        self.ledger.db.execute('INSERT INTO member_roots VALUES(?,?,?,1,?,?)',
            (scope,token,json.dumps(binding,sort_keys=True),'active',''))
        self.ledger.db.commit()  # Before mkdir or any payload effect.
        return token

    def _paths(self, scope, targets):
        paths = set()
        for target in map(Path, targets):
            self.ledger.safe(target)
            if not target.is_relative_to(scope):
                raise OSError('member effect crosses capture scope')
            while True:
                paths.add(str(target))
                if str(target) == scope:
                    break
                target = target.parent
        if len(paths) > DEPTH:
            raise SnapshotResourceRefusal('capture member effect path bound exceeded')
        return sorted(paths)

    def begin(self, scope, targets):
        return self.begin_many(scope, (targets,))[0]

    @ledger_serialized
    def begin_many(self, scope, targets):
        with self.ledger.observation() as began:
            return self._begin_many(scope, targets, began)

    def _begin_many(self, scope, targets, began):
        targets = list(targets)
        if not 1 <= len(targets) <= PUBLICATION_MEMBERS:
            raise SnapshotResourceRefusal('capture publication group bound exceeded')
        token, binding, revision, state, cursor = self._root(scope)
        if state != 'active':
            raise OSError('capture frozen for closure; reopen exact generation first')
        rows = self.ledger.db.execute('SELECT token FROM member_effects LIMIT ?', (PAGE+1,)).fetchall()
        if len(rows)+len(targets) > PAGE:
            raise SnapshotResourceRefusal('capture outstanding member bound exceeded')
        pending = self.ledger.db.execute('SELECT 1 FROM member_effects WHERE scope=? LIMIT 1', (str(scope),)).fetchone()
        self._fence(str(scope), pending=pending is not None)
        effects = [(uuid.uuid4().hex, self._paths(str(scope), paths)) for paths in targets]
        self._group_check(began)
        try:
            self.ledger.db.executemany('INSERT INTO member_effects VALUES(?,?,?,?,?)',
                ((effect,str(scope),revision,json.dumps(paths),'active') for effect,paths in effects))
            self.ledger.db.commit()  # All exact intents precede every effect.
        except BaseException:
            self.ledger.db.rollback()
            raise
        self._group_check(began)  # A slow intent commit admits no payload effect.
        return [(effect, revision) for effect, paths in effects]

    @ledger_serialized
    def use(self, effect, revision, scope, targets):
        row = self.ledger.db.execute('SELECT scope,revision,paths,state FROM member_effects WHERE token=?', (effect,)).fetchone()
        root = self._root(scope)
        if (row is None or row[:2] != (str(scope),revision) or root[2] != revision
                or root[3] != 'active' or row[3] != 'active'
                or not set(map(str,targets)) <= set(json.loads(row[2]))):
            raise OSError('capture publication lacks exact active intent/generation')
        self.ledger.check()

    def _observe(self, scope, path, *, verify=False, info=None):
        path = Path(path)
        # Completed/absent aliases are covered by the root and outstanding
        # member intents. Do not retain one ordinary watch per historical file.
        self.ledger.db.execute('DELETE FROM state WHERE k=?', ('watch:'+str(path),))
        if info is None:
            try:
                info = allocation_lstat(path)
            except FileNotFoundError:
                if verify:
                    raise OSError('closed capture member disappeared outside mediated effect')
                return  # No deletion credits, including replaced temporary aliases.
        key = json.dumps([*signature(info),birth(info),info.st_size,info.st_blocks])
        old = self.ledger.db.execute('SELECT identity FROM member_paths WHERE scope=? AND path=?', (scope,str(path))).fetchone()
        if verify and old is not None and old[0] != key:
            raise OSError('closed capture member changed outside mediated effect')
        self.ledger._record(path,self.ledger.domain(path),info=info)
        # _record never alters old baseline credit or lowers inode highwaters.
        self.ledger.db.execute('INSERT OR REPLACE INTO member_paths VALUES(?,?,?)', (scope,str(path),key))
        self.ledger.db.execute('UPDATE files SET mutable=0 WHERE path=?', (str(path),))
        if stat.S_ISDIR(info.st_mode):
            self.ledger.db.execute('UPDATE dirs SET recurring=0,scanned=1,offset=0,skipped=0 WHERE path=?', (str(path),))

    def finish(self, effect, revision):
        self.finish_many(((effect, revision),))

    @ledger_serialized
    def finish_many(self, effects):
        effects = list(effects)
        if not 1 <= len(effects) <= PUBLICATION_MEMBERS:
            raise SnapshotResourceRefusal('capture publication group bound exceeded')
        # No token is removed until every named measurement is complete. A
        # refused measurement can retain positive charges with all intent live.
        with self.ledger.observation() as began:
            paths = set()
            for effect, revision in effects:
                row = self.ledger.db.execute('SELECT scope,revision,paths,state FROM member_effects WHERE token=?', (effect,)).fetchone()
                if row is None or row[1] != revision or self._root(row[0])[2] != revision:
                    raise OSError('stale capture member generation')
                if row[3] != 'active':
                    raise OSError('failed member effect requires qualified recovery')
                paths.update((row[0], path) for path in json.loads(row[2]))
            measured = []
            drained, anonymous = list(self.ledger.pending), dict(self.ledger.pending_anonymous)
            flushed = False
            try:
                self.ledger._flush()
                flushed = True
                for scope, path in sorted(paths):
                    self._group_check(began)
                    # Queue finite observations if storage aborts their commit.
                    try:
                        info = allocation_lstat(Path(path))
                    except FileNotFoundError:
                        info = None
                    if info is not None:
                        measured.append(('charge',Path(path),self.ledger.domain(Path(path)),info,False))
                    self._observe(scope,path,info=info)
                self._group_check(began)
            except BaseException:
                self._retain_group_measurements(measured, drained if flushed else (), anonymous if flushed else {})
                raise
            try:
                self.ledger.db.executemany('DELETE FROM member_effects WHERE token=? AND revision=?', effects)
                self._group_check(began)
                self.ledger.db.commit()  # Charges + only these intent settlements.
            except BaseException:
                self.ledger.db.rollback()
                self._queue_group_measurements(measured, drained, anonymous)
                raise
            # A slow fsync cannot turn an old result into successful progress.
            self._group_check(began)

    def _group_check(self, began):
        self.ledger.check()
        if time.monotonic()-began >= self.ledger.freshness:
            raise SnapshotResourceRefusal('capture publication settlement stale')

    def _queue_group_measurements(self, measured, drained, anonymous):
        self.ledger.pending[:0] = drained
        self.ledger.pending.extend(measured)
        for identity, amount in anonymous.items():
            self.ledger.pending_anonymous[identity] = max(amount, self.ledger.pending_anonymous.get(identity, 0))

    def _retain_group_measurements(self, measured, drained, anonymous):
        # A SQLite error may already have aborted the implicit transaction.
        # Replay captured metadata through the idempotent positive-charge path;
        # successful commit() alone does not prove earlier SQL survived.
        self.ledger.db.rollback()
        self._queue_group_measurements(measured, drained, anonymous)
        saved, saved_anonymous = list(self.ledger.pending), dict(self.ledger.pending_anonymous)
        flushed = False
        try:
            self.ledger._flush()
            flushed = True
            self.ledger.db.commit()  # No intent deletion has been submitted.
        except BaseException:
            self.ledger.db.rollback()
            if flushed:
                self._queue_group_measurements((), saved, saved_anonymous)
            raise

    def failed(self, effect):
        self.failed_many((effect,))

    @ledger_serialized
    def failed_many(self, effects):
        drained, anonymous = list(self.ledger.pending), dict(self.ledger.pending_anonymous)
        flushed = False
        try:
            self.ledger._flush()
            flushed = True
            self.ledger.db.executemany("UPDATE member_effects SET state='failed' WHERE token=?", ((effect,) for effect in effects))
            self.ledger.db.commit()
        except BaseException:
            self.ledger.db.rollback()
            if flushed:
                self._queue_group_measurements((), drained, anonymous)
            raise

    @contextmanager
    def effect(self, scope, targets):
        effect, revision = self.begin(scope, targets)
        try:
            yield
            self.finish(effect,revision)
        except BaseException:
            self.failed(effect)
            raise

    @ledger_serialized
    def recover(self, effect):
        row = self.ledger.db.execute('SELECT scope,revision,paths FROM member_effects WHERE token=?', (effect,)).fetchone()
        if row is None or self.qualifier.recover(json.loads(self._root(row[0])[1]),effect,self.ledger.lease) is not True:
            raise OSError('member recovery requires independent writer closure')
        self.ledger.db.execute("UPDATE member_effects SET state='active' WHERE token=?", (effect,))
        self.finish(effect,row[1])

    @ledger_serialized
    def reopen(self, scope, token, revision):
        old = self._root(scope)
        if old[0] != token or old[2] != revision:
            raise OSError('stale capture reopen generation')
        if self.ledger.db.execute('SELECT 1 FROM member_effects WHERE scope=? LIMIT 1', (str(scope),)).fetchone():
            raise OSError('capture reopen overlaps unresolved effect')
        if old[3] == 'closed':
            # A durable closed marker may precede a refused completion check.
            # Revalidate its bounded tail before making it writable again.
            self.close_step(scope)
        self._fence(str(scope), pending=False)
        if self.qualifier.reopen(json.loads(old[1]),self.ledger.lease) is not True:
            raise OSError('capture reopen lacks independent ownership qualification')
        replacement = getattr(self.qualifier, 'rebind', lambda binding, lease: binding)(json.loads(old[1]), self.ledger.lease)
        self.ledger.db.execute("UPDATE member_roots SET revision=revision+1,state='active',cursor='',binding=? WHERE scope=?",
            (json.dumps(replacement,sort_keys=True),str(scope)))
        self.ledger.db.commit()
        return revision+1

    @ledger_serialized
    def reenter(self, scope):
        """Validate retained ownership before the resumed producer's first write.

        Pending intent requires explicit independent recovery first. A closing
        tree resumes its cursor instead of silently becoming writable again.
        """
        root = self._root(scope)
        if self.ledger.db.execute('SELECT 1 FROM member_effects WHERE scope=? LIMIT 1', (str(scope),)).fetchone():
            raise OSError('capture reentry requires pending member recovery')
        if root[3] == 'closing':
            raise OSError('capture reentry requires finishing closure before reopen')
        return self.reopen(scope, root[0], root[2])

    @ledger_serialized
    def close_step(self, scope):
        began = time.monotonic()
        root = self._root(scope)
        if self.ledger.db.execute('SELECT 1 FROM member_effects WHERE scope=? LIMIT 1', (str(scope),)).fetchone():
            raise OSError('capture closure overlaps unresolved member effect')
        # This qualifier establishes closed handles and excludes late/unmediated
        # writers. The durable closing state prohibits supported new effects.
        if self.qualifier.close(json.loads(root[1]),root[2],self.ledger.lease) is not True:
            raise OSError('capture closure authority unavailable')
        if root[3] != 'closed':
            self.ledger.db.execute("UPDATE member_roots SET state='closing' WHERE scope=?", (str(scope),))
            self.ledger.db.commit()  # Freeze survives a refused observation.
        if root[3] == 'closed':
            # Commit can finish after its deadline, or the operator can vanish
            # before checking it. Closed is therefore not an acceptance receipt.
            # Recheck at most one indexed tail page, including an exact-PAGE end.
            rows = self.ledger.db.execute('SELECT path FROM member_paths WHERE scope=? AND path<=? ORDER BY path DESC LIMIT ?',
                (str(scope),root[4],PAGE)).fetchall()
            rows.reverse()
        else:
            rows = self.ledger.db.execute('SELECT path FROM member_paths WHERE scope=? AND path>? ORDER BY path LIMIT ?',
                (str(scope),root[4],PAGE)).fetchall()
        try:
            for (path,) in rows:
                self.ledger.check()
                if time.monotonic()-began >= self.ledger.freshness:
                    raise SnapshotResourceRefusal('capture closure page stale')
                self._observe(str(scope),path,verify=True)
            self.ledger.check()
            if time.monotonic()-began >= self.ledger.freshness:
                raise SnapshotResourceRefusal('capture closure page stale')
        except BaseException:
            # Keep valid positive measurements, without advancing this page's
            # cursor or accepting it. Retrying must never grant new base credit.
            self.ledger.db.commit()
            raise
        done = root[3] == 'closed' or len(rows) < PAGE
        self.ledger.db.execute('UPDATE member_roots SET state=?,cursor=? WHERE scope=?',
            ('closed' if done else 'closing',rows[-1][0] if rows else root[4],str(scope)))
        self.ledger.db.commit()
        self.ledger.check()
        if time.monotonic()-began >= self.ledger.freshness:
            raise SnapshotResourceRefusal('capture closure page stale')
        self.last_close_work = len(rows)
        return done

    def sample(self, budget):
        roots = self.ledger.db.execute('SELECT scope FROM member_roots ORDER BY scope LIMIT ?', (PAGE+1,)).fetchall()
        if len(roots) > PAGE:
            raise SnapshotResourceRefusal('capture member root bound exceeded')
        for (scope,) in roots:
            budget('capture-member-roots')
            self._root(scope)
            # Root identity remains a live fence. No directory signature claims
            # to detect arbitrary in-place edits by a bypass same-user writer.
            pending = self.ledger.db.execute('SELECT 1 FROM member_effects WHERE scope=? LIMIT 1', (scope,)).fetchone()
            self._fence(scope, pending=pending is not None)
        rows = self.ledger.db.execute('SELECT scope,paths,state FROM member_effects ORDER BY token LIMIT ?', (PAGE+1,)).fetchall()
        if len(rows) > PAGE:
            raise SnapshotResourceRefusal('capture outstanding member bound exceeded')
        for scope, paths, state in rows:
            if state != 'active':
                raise OSError('failed capture effect requires recovery')
            for path in json.loads(paths):
                budget('capture-active-members')
                # Active files remain mutable. Sampling does not settle intent
                # or certify the current member as closed.
                self.ledger._record(Path(path),self.ledger.domain(Path(path)))

    def _fence(self, scope, *, pending):
        old = self.ledger.db.execute('SELECT identity FROM member_paths WHERE scope=? AND path=?', (scope,scope)).fetchone()
        try:
            info = allocation_lstat(Path(scope))
        except FileNotFoundError:
            if old:
                raise OSError('capture member root replaced') from None
            return  # A committed claim may precede its first creation effect.
        if old:
            observed = [*signature(info),birth(info)]
            expected = json.loads(old[0])
            if observed[:2] != expected[:2] or observed[4] != expected[4]:
                raise OSError('capture member root replaced')
            if not pending and observed != expected[:5]:
                raise OSError('capture root membership changed outside mediated effect')


def sample_members(ledger, budget):
    exists = ledger.db.execute("SELECT 1 FROM sqlite_master WHERE name='member_roots'").fetchone()
    if exists and ledger.db.execute('SELECT 1 FROM member_roots LIMIT 1').fetchone():
        adapter = getattr(ledger,'member_accounting',None)
        if adapter is None:
            raise OSError('capture ledger requires bound member adapter on reentry')
        adapter.sample(budget)


def bound_members(ledger, path):
    """Resolve persistent ownership even when a replacement omitted its adapter."""
    if ledger is None:
        return None
    adapter = getattr(ledger, 'member_accounting', None)
    if adapter is not None:
        return adapter if adapter.owner(path) is not None else None
    exists = ledger.db.execute("SELECT 1 FROM sqlite_master WHERE name='member_roots'").fetchone()
    if exists:
        for parent in (Path(path), *Path(path).parents):
            if ledger.db.execute('SELECT 1 FROM member_roots WHERE scope=?', (str(parent),)).fetchone():
                raise OSError('capture write requires bound member adapter on reentry')
    return None


def reenter_capture(path):
    from .backup_allocation import current
    adapter = bound_members(current(), path)
    if adapter is not None:
        if adapter.owner(path) != str(path):
            raise OSError('capture reentry requires exact managed root')
        adapter.reenter(path)


@contextmanager
def member_effect(*targets):
    """Only an explicitly claimed fresh capture uses this fast path."""
    from .backup_allocation import current
    ledger = current()
    adapters = {bound_members(ledger, path) for path in targets}
    adapters.discard(None)
    adapter = next(iter(adapters)) if adapters else None
    scopes = {adapter.owner(path) for path in targets} if adapter is not None else set()
    scopes.discard(None)
    if len(scopes) > 1:
        raise OSError('capture effect spans independently owned trees')
    if scopes:
        scope = scopes.pop()
        paths = [path for path in targets if Path(path).is_relative_to(scope)]
        group = _PUBLICATION_GROUP.get()
        if group is not None and group.adapter is adapter and group.scope == scope:
            with group.effect(paths):
                yield
        else:
            with adapter.effect(scope,paths):
                yield
    else:
        yield  # Original conservative path; no root has been retired here.


def settle_capture(observer, path):
    """Each page releases the ledger gate and starts its own freshness window.

    The root's closing cursor is an operational status surface, not a claim of
    publication or independent payload validation. No recursive discovery runs.
    """
    adapter = bound_members(observer, path)
    if adapter is not None and adapter.owner(path) == str(path):
        while not adapter.close_step(path):
            observer.check()
    else:
        observer.settle(path)


class PublicationGroup:
    """Ephemeral batching over ordinary durable per-effect recovery records."""
    def __init__(self, adapter, scope, targets):
        self.adapter, self.scope = adapter, scope
        self.effects = dict(zip(map(str,targets),adapter.begin_many(scope,((path,) for path in targets))))
        self.used, self.inflight = set(), set()
        self.failed = False

    @contextmanager
    def effect(self, targets):
        if len(targets) != 1 or str(targets[0]) not in self.effects:
            raise OSError('unplanned capture publication inside group')
        path = str(targets[0])
        if path in self.used or path in self.inflight:
            raise OSError('capture group target already used')
        self.adapter.use(*self.effects[path], self.scope, targets)
        self.inflight.add(path)
        try:
            yield
            self.used.add(path)
        except BaseException:
            self.failed = True
            self.adapter.failed(self.effects[path][0])
            raise
        finally:
            self.inflight.discard(path)

    def settle(self, *, remaining=False):
        if self.failed:
            raise OSError('failed capture group requires qualified recovery')
        if self.inflight:
            raise OSError('capture checkpoint overlaps open member writer')
        paths = list(self.effects) if remaining else sorted(self.used)
        if not paths:
            return
        self.adapter.finish_many([self.effects[path] for path in paths])
        for path in paths:
            del self.effects[path]
            self.used.discard(path)


@contextmanager
def publication_group(targets):
    """Predeclare known copy cursor targets without holding a gate during I/O.

    Missing mediation keeps the old conservative path. Persisted managed roots
    with a missing adapter still refuse through bound_members, never fall back.
    The in-memory group is not recovery authority; member_effects is unchanged.
    """
    from .backup_allocation import current
    targets = list(map(Path,targets))
    if not targets or len(targets)>PUBLICATION_MEMBERS or len(set(targets))!=len(targets):
        raise OSError('bounded distinct capture publication targets required')
    ledger = current()
    adapters = {bound_members(ledger,path) for path in targets}
    if adapters == {None}:
        yield
        return
    if len(adapters)!=1 or None in adapters:
        raise OSError('capture publication group crosses writer domains')
    adapter = adapters.pop()
    scopes = {adapter.owner(path) for path in targets}
    if len(scopes)!=1 or None in scopes or _PUBLICATION_GROUP.get() is not None:
        raise OSError('capture publication group requires one nonnested owner')
    group = PublicationGroup(adapter,scopes.pop(),targets)
    token = _PUBLICATION_GROUP.set(group)
    try:
        yield
        # Unused declarations have no effect; reconcile their bounded names
        # too, before releasing intent. Used ones require a filesystem barrier.
        if group.used:
            raise OSError('capture publication group missing filesystem checkpoint')
        group.settle(remaining=True)
    except BaseException:
        group.adapter.failed_many(effect for effect,revision in group.effects.values())
        raise
    finally:
        _PUBLICATION_GROUP.reset(token)


def settle_publication_group():
    group = _PUBLICATION_GROUP.get()
    if group is not None:
        group.settle()
