"""Bounded recurring retirement, without changing execution baseline credit.

Qualification is an injected independent lifecycle/installed-route authority.
There is deliberately no production default. A terminal status is not one.
Adoption writes only ordinary positive observations and private checkpoints.
Incomplete adoption or reactivation cannot authorize a complete sample.
"""
from contextlib import contextmanager, ExitStack, nullcontext
from contextvars import ContextVar
from functools import wraps
import json
import hashlib
from pathlib import Path
import time
import uuid

from .allocation_coverage import CoverageChanged, Measurement

PAGE = 256
_ACTIVE = ContextVar('allocation_route_coverage', default=None)


def _range(path):
    prefix = str(path).rstrip('/') + '/'
    return prefix, prefix[:-1] + '0'


@contextmanager
def route_coverage(coverage):
    """Install before early writes; child processes must install independently."""
    token = _ACTIVE.set(coverage)
    try:
        yield
    finally:
        _ACTIVE.reset(token)


def before_effect(scopes, route):
    coverage = _ACTIVE.get()
    scopes = tuple(map(str, scopes))
    from .production_writer_boundary import before_effect as supported_effect
    supported_effect(scopes, route, coverage)
    if coverage is None:
        return None  # Unmediated routes cannot be qualified for retirement.
    scopes = tuple(map(str, scopes))
    if route == 'repository.atomic':
        from .backup_allocation import current
        from .allocation_members import bound_members
        ledger = current()
        # The exact qualified atomic helper enters member_effect before opening
        # its temporary. Member intent owns this publication, not an additional
        # permanent shared registration for each completed payload member.
        if scopes and all(bound_members(ledger, path) is not None for path in scopes):
            return None
    token = hashlib.sha256(json.dumps([route, sorted(scopes)]).encode()).hexdigest()
    registration = coverage.begin('route:' + route, 'route-' + token, scopes, route=route)
    return registration


def write_route(scopes, route):
    """Register actual route entry; return never asserts descriptor closure."""
    def decorate(function):
        @wraps(function)
        def call(*args, **kwargs):
            before_effect(scopes(*args, **kwargs), route)
            return function(*args, **kwargs)
        return call
    return decorate


class RecurringRetirement:
    def __init__(self, ledger, coverage, qualifier):
        self.ledger, self.coverage, self.qualifier = ledger, coverage, qualifier
        if qualifier is None:
            raise CoverageChanged('independent closure and future-route qualification required')
        if ledger.repository != coverage.repository or ledger.lease is not coverage.lease:
            raise CoverageChanged('retirement ownership differs')
        with ledger.serialized():
            ledger.db.execute('''CREATE TABLE IF NOT EXISTS recurring_adoption(
                scope TEXT PRIMARY KEY, token TEXT NOT NULL, phase TEXT NOT NULL,
                cursor TEXT NOT NULL, binding TEXT NOT NULL, captured TEXT NOT NULL)''')
            ledger.db.commit()
        with coverage._transaction():
            coverage.db.execute('''CREATE TABLE IF NOT EXISTS wc_retired(
                scope TEXT PRIMARY KEY, token TEXT NOT NULL, state TEXT NOT NULL,
                binding TEXT NOT NULL)''')

    def _validate(self, binding):
        # Implementations verify immutable code/root/route epoch bindings and
        # exclude bypass legacy routes. No status/mtime inference is accepted.
        if self.qualifier.validate(binding, self.coverage.lease) is not True:
            raise CoverageChanged('retirement route qualification unavailable/changed')

    def start(self, scope):
        ledger, coverage = self.ledger, self.coverage
        scope = str(ledger.safe(scope))
        # Repository objects, own ledgers, shared SQLite, and live outputs need
        # their existing separate observation, never closed-tree retirement.
        if (ledger.domain(Path(scope)) != 'control' or
                any(Path(scope).is_relative_to(p) or Path(p).is_relative_to(scope)
                    for p in (*ledger.excluded, coverage.home, *ledger.volatile_roots)) or
                scope in ledger.roots):
            raise CoverageChanged('scope is not an eligible closed historical control tree')
        if not Path(scope).is_dir():
            raise CoverageChanged('closed historical scope must be an existing directory')
        # A live ancestor tree watch independently traverses this scope even
        # after its own flags/watches retire. Never hide that missing boundary.
        for ancestor in Path(scope).parents:
            row = ledger.db.execute('SELECT v FROM state WHERE k=?',('watch:'+str(ancestor),)).fetchone()
            if row is not None and json.loads(row[0]).get('tree'):
                raise CoverageChanged('live ancestor watch still traverses closed history')
        binding = self.qualifier.closed_scope(Path(scope), coverage.lease)
        self._validate(binding)
        if binding.get('scope') != scope:
            raise CoverageChanged('closure qualification scope differs')
        token = uuid.uuid4().hex
        with ledger.serialized(), coverage._transaction():
            if ledger.get('phase') != 'sealed':
                raise CoverageChanged('original allocation baseline must remain sealed')
            if ledger.db.execute('SELECT 1 FROM recurring_adoption WHERE scope=?', (scope,)).fetchone():
                raise CoverageChanged('resume existing adoption instead of restarting')
            captured = Measurement(coverage._get('epoch'), int(coverage._get('revision')), (scope,), coverage._overlap((scope,)))
            # closed_scope independently resolves the exact legacy barriers;
            # the B3 barriers themselves remain present and are not cleared.
            barriers = self._barriers(scope)
            if binding.get('barriers') != barriers:
                raise CoverageChanged('unqualified legacy mediation/barrier set')
            existing_scopes = coverage.db.execute('SELECT scope FROM wc_retired ORDER BY scope LIMIT ?', (PAGE,)).fetchall()
            if len(existing_scopes) >= PAGE:
                raise CoverageChanged('shared retirement certificate bound reached')
            raw = json.dumps(binding, sort_keys=True)
            coverage.db.execute('INSERT INTO wc_retired VALUES(?,?,?,?)',
                                (scope, token, 'preparing', raw))
            capture = json.dumps(dict(epoch=captured.epoch, revision=captured.revision,
                registrations=[r.__dict__ for r in captured.registrations], barriers=barriers), sort_keys=True)
            ledger.db.execute('INSERT INTO recurring_adoption VALUES(?,?,?,?,?,?)',
                              (scope, token, 'directories', '', raw, capture))
            ledger.db.commit()
        return token

    def _barriers(self, scope):
        coverage = self.coverage
        low, high = _range(scope)
        # Bound both rows and SQL work; B3's barrier table needs this index.
        rows = coverage.db.execute('''SELECT key,scope,reason,revision FROM wc_barriers
            WHERE scope>=? AND scope<? ORDER BY scope,key LIMIT ?''', (low, high, PAGE+1)).fetchall()
        for parent in (Path(scope), *Path(scope).parents):
            rows.extend(coverage.db.execute('SELECT key,scope,reason,revision FROM wc_barriers WHERE scope=? LIMIT ?',
                                           (str(parent), PAGE+1)).fetchall())
            if len(rows) > PAGE:
                raise CoverageChanged('legacy barrier qualification exceeds bound')
        return [list(row) for row in sorted(rows)]

    def _guard_one(self, scope, token, binding, captured):
        coverage = self.coverage
        self._validate(json.loads(binding))
        row = coverage.db.execute('SELECT token,state,binding FROM wc_retired WHERE scope=?', (scope,)).fetchone()
        if row != (token, 'preparing', binding) and row != (token, 'ready', binding):
            raise CoverageChanged('closed scope reopened/invalidated; bounded reactivation required')
        expected = json.loads(captured)
        now = Measurement(coverage._get('epoch'), int(coverage._get('revision')), (scope,), coverage._overlap((scope,)))
        if (now.epoch != expected['epoch'] or
                [r.__dict__ for r in now.registrations] != expected['registrations'] or
                self._barriers(scope) != expected['barriers']):
            raise CoverageChanged('closed writer/barrier set changed')

    def _rows(self, table, columns, scope, cursor, limit=PAGE, inclusive=False):
        # Exact root + one indexed descendant range. No OR sort/materialization
        # over the historical population on each checkpoint.
        db = self.ledger.db
        root = [] if cursor and not (inclusive and cursor == scope) else db.execute(
            f'SELECT {columns} FROM {table} WHERE path=?', (scope,)).fetchall()
        low, high = _range(scope)
        op = '>=' if inclusive else '>'
        rows = db.execute(f'SELECT {columns} FROM {table} WHERE path>=? AND path<? AND path{op}? ORDER BY path LIMIT ?',
                          (low, high, cursor, limit-len(root))).fetchall()
        return root + rows

    def step(self, scope):
        """Bounded metadata work; call outside sample admission.

        Directories batch <=256 pages under a shared <=0.2s deadline; the
        remaining phases retain their original <=256-row checkpoints.

        Independent enumeration discovers namespace changes; the second pass
        stats all indexed members for in-place growth. All writes use the old
        ledger's original base and monotonically positive highwaters.
        """
        ledger, coverage = self.ledger, self.coverage
        scope = str(scope)
        with ledger.observation(), ledger.serialized(), coverage._transaction():
            row = ledger.db.execute('SELECT token,phase,cursor,binding,captured FROM recurring_adoption WHERE scope=?', (scope,)).fetchone()
            if row is None:
                raise CoverageChanged('adoption checkpoint missing')
            token, phase, cursor, binding, captured = row
            self._guard_one(scope, token, binding, captured)
            if phase == 'restored':
                return True
            if phase == 'ready':
                coverage.db.execute("UPDATE wc_retired SET state='ready' WHERE scope=? AND token=?", (scope, token))
                return True
            low, high = _range(scope)
            if phase == 'directories':
                return self._directory_batch(scope, token, cursor, binding, captured)
            elif phase == 'files':
                rows = self._rows('files', 'path,domain', scope, cursor)
                for name, domain in rows:
                    ledger.check()
                    ledger._record(Path(name), domain)
                    cursor = name
                if not rows:
                    phase, cursor = 'retire', ''
            elif phase == 'retire':
                rows = self._rows('dirs', 'path', scope, cursor)
                for (name,) in rows:
                    ledger.db.execute('UPDATE dirs SET recurring=0 WHERE path=?', (name,))
                    cursor = name
                if not rows:
                    # Finite explicit mutable file rows also need retirement.
                    phase, cursor = 'mutable', ''
            elif phase == 'mutable':
                rows = self._rows('files', 'path', scope, cursor)
                for (name,) in rows:
                    ledger.db.execute('UPDATE files SET mutable=0 WHERE path=?', (name,))
                    cursor = name
                if not rows:
                    phase, cursor = 'watches', ''
            elif phase == 'watches':
                # Qualified closure already measured this population. Remove
                # old recursive watches in indexed bounded pages; calling the
                # old settle(tree) here would walk the entire archive again.
                prefix = 'watch:' + scope
                rows = ledger.db.execute(
                    'SELECT k FROM state WHERE k>=? AND k<? AND k>? ORDER BY k LIMIT ?',
                    (prefix+'/', prefix+'0', cursor, PAGE)).fetchall()
                if not cursor:
                    ledger.db.execute('DELETE FROM state WHERE k=?', (prefix,))
                for (key,) in rows:
                    ledger.db.execute('DELETE FROM state WHERE k=?', (key,))
                    cursor = key
                if not rows:
                    phase = 'ready'
                    coverage.db.execute("UPDATE wc_retired SET state='ready' WHERE scope=? AND token=?", (scope, token))
            else:
                raise CoverageChanged('unknown adoption phase')
            ledger.db.execute('UPDATE recurring_adoption SET phase=?,cursor=? WHERE scope=?', (phase, cursor, scope))
            ledger.db.commit()
            # If the following coverage commit fails, its preparing state
            # refuses sampling. Resume can finish without rebasing any charge.
            return phase == 'ready'

    def _directory_batch(self, scope, token, cursor, binding, captured):
        """Commit at most PAGE directory pages under the original 0.2s budget.

        Called inside the existing ledger exclusion and coverage transaction.
        Cursors share the membership/charge transaction; coverage acceptance
        remains a later, separate phase. Requires the C5 buffered ledger seam.
        """
        ledger = self.ledger
        deadline = time.monotonic() + min(0.2, ledger.freshness)

        def checkpoint(phase, position):
            ledger.db.execute('UPDATE recurring_adoption SET phase=?,cursor=? WHERE scope=?',
                              (phase, position, scope))

        def persist():
            events, anonymous = list(ledger.pending), dict(ledger.pending_anonymous)
            flushed = False
            try:
                ledger._flush()
                flushed = True
                ledger.db.commit()
            except BaseException:
                if flushed:
                    # _flush restores its own failures; a later commit failure
                    # must also retain the drained positive measurements.
                    ledger.pending = events + ledger.pending
                    for identity, amount in anonymous.items():
                        ledger.pending_anonymous[identity] = max(
                            amount, ledger.pending_anonymous.get(identity, 0))
                raise

        previous = getattr(ledger, '_inventory_recording', False)
        # Reuse C5's finite pending-measurement path while _page calls _record.
        # Restore before flushing, so replay cannot append itself indefinitely.
        ledger._inventory_recording = True
        try:
            if not cursor:
                ledger._record(Path(scope), ledger.domain(Path(scope)))
            for _ in range(PAGE):
                ledger.lease.validate(ledger.repository)
                ledger.check()
                self._guard_one(scope, token, binding, captured)
                if time.monotonic() >= deadline:
                    break
                rows = self._rows('dirs', 'path,domain,dev,ino,mtime,ctime,offset,skipped',
                                  scope, cursor, 1, True)
                if not rows:
                    checkpoint('files', '')
                    break
                found = rows[0]
                name = found[0]
                key = 'adoption-page:' + token
                if ledger.get(key) != name:
                    found = (*found[:6], 0, 0)
                    ledger.put(key, name)
                old = ledger.max_entries
                ledger.max_entries = min(old, PAGE)
                try:
                    complete = ledger._page(found, baseline=False, deadline=deadline)
                finally:
                    ledger.max_entries = old
                cursor = name + '\x01' if complete else name
                checkpoint('directories', cursor)
                if time.monotonic() >= deadline:
                    break
        except BaseException:
            ledger._inventory_recording = previous
            # Keep completed pages and observed positive charges. If SQLite
            # aborted, only its surviving cursor can be committed; never rebuild
            # a progress claim from the local cursor after rollback.
            persist()
            raise
        finally:
            ledger._inventory_recording = previous
        persist()
        return False

    def reactivate_step(self, scope):
        """Restore the conservative path before retrying a reopened writer.

        Restoration may itself exceed the old recurring safety budget. That is
        an explicit unavailable sample, never permission to skip active work.
        """
        ledger = self.ledger
        scope = str(scope)
        with ledger.serialized():
            row = ledger.db.execute('SELECT phase,cursor FROM recurring_adoption WHERE scope=?', (scope,)).fetchone()
            if row is None:
                raise CoverageChanged('reactivation checkpoint missing')
            phase, cursor = row
            if phase == 'restored':
                return True
            if phase not in ('rearm-dirs', 'rearm-files'):
                phase, cursor = 'rearm-dirs', ''
            table, column = ('dirs', 'recurring') if phase == 'rearm-dirs' else ('files', 'mutable')
            rows = self._rows(table, 'path', scope, cursor)
            for (name,) in rows:
                ledger.check()
                ledger.db.execute(f'UPDATE {table} SET {column}=1 WHERE path=?', (name,))
                cursor = name
            if not rows:
                phase, cursor = ('rearm-files', '') if phase == 'rearm-dirs' else ('restored', '')
            ledger.db.execute('UPDATE recurring_adoption SET phase=?,cursor=? WHERE scope=?', (phase, cursor, scope))
            ledger.db.commit()
            return phase == 'restored'

    @contextmanager
    def sample_guard(self):
        ledger, coverage = self.ledger, self.coverage
        with (nullcontext() if coverage.db.in_transaction else coverage._transaction()):
            rows = ledger.db.execute('SELECT scope,token,phase,binding,captured FROM recurring_adoption ORDER BY scope LIMIT ?', (PAGE+1,)).fetchall()
            if len(rows) > PAGE:
                raise CoverageChanged('recurring certificate population exceeds bound')
            for scope, token, phase, binding, captured in rows:
                if phase == 'restored':
                    continue
                if phase != 'ready':
                    raise CoverageChanged('recurring adoption incomplete; sample unavailable')
                self._guard_one(scope, token, binding, captured)
                if coverage.db.execute('SELECT state FROM wc_retired WHERE scope=?', (scope,)).fetchone() != ('ready',):
                    raise CoverageChanged('retirement publication incomplete')
            yield


@contextmanager
def recurring_guard(ledger):
    with ExitStack() as guards:
        entry = getattr(ledger, 'inventory_entry', None)
        if entry is not None and entry.enabled:
            guards.enter_context(entry.sample_guard())
        pending = ledger.db.execute("SELECT 1 FROM sqlite_master WHERE name='recurring_adoption'").fetchone()
        adapter = getattr(ledger, 'recurring_retirement', None)
        if pending and ledger.db.execute('SELECT 1 FROM recurring_adoption LIMIT 1').fetchone():
            if adapter is None:
                raise CoverageChanged('retired ledger requires its bound coverage adapter on reentry')
            guards.enter_context(adapter.sample_guard())
        yield


def guarded_sample(function):
    @wraps(function)
    def call(ledger, *args, **kwargs):
        previous = ledger.busy
        ledger.busy = True
        guard = recurring_guard(ledger)
        try:
            guard.__enter__()
        except BaseException:
            ledger.last = None
            raise
        finally:
            ledger.busy = previous
        try:
            result = function(ledger, *args, **kwargs)
        except BaseException:
            import sys
            guard.__exit__(*sys.exc_info())
            ledger.last = None
            raise
        try:
            guard.__exit__(None, None, None)
        except BaseException:
            ledger.last = None
            if getattr(ledger, 'sampling_work', None) is not None:
                ledger.sampling_work['complete'] = False
            raise
        return result
    return call
