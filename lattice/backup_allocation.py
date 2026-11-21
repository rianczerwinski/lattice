"""Ownership-bound allocation ledger; metadata only, never payload contents.

Inventory runs before writers under repository exclusion. Directory cursors
checkpoint each bounded page. Sampling visits directory signatures, changed
membership and explicit mutable writers; unchanged retained files are not walked.
The native backend is append-only Restic (no prune/unlock/repair). Existing
native objects are immutable; in-place application writers must register.
"""
from contextlib import ExitStack, closing, contextmanager, nullcontext
from contextvars import ContextVar
import hashlib
import json
import math
import os
from pathlib import Path
import sqlite3
import stat
import time
from time import time as wall_time
import subprocess
import uuid
import shutil
import fcntl
import threading
from functools import wraps

from .backup_attribution import CONTRACT, DOMAINS, owned_growth
from .canonical import stamp
from .file_birth import birth, identity_policy, lstat as allocation_lstat
from .allocation_retirement import guarded_sample
from .snapshot_index import SnapshotResourceRefusal

_ACTIVE = ContextVar('backup_allocation', default=None)
_OBSERVATION = ContextVar('backup_allocation_observation', default=None)
from .backup_observation import DescriptorObserverState

_descriptor_state = DescriptorObserverState()


def current():
    return _ACTIVE.get()


def allocation(info):
    return max(info.st_size, info.st_blocks * 512)


def signature(info):
    return (info.st_dev, info.st_ino, info.st_mtime_ns, info.st_ctime_ns)


def ledger_serialized(method):
    @wraps(method)
    def call(self, *args, **kwargs):
        with self.observation(), self.serialized():
            return method(self, *args, **kwargs)
    return call


class AllocationLedger:
    """A persistent pre-write baseline and conservative positive inode ledger.

    Retired increments stay charged until this execution lineage ends. This
    deliberately grants no deletion credits, including between retries. The
    ledger is SQLite application state, not a payload disposal authority.
    """
    def __init__(self, home, *, roots, execution, lease, repository,
                 excluded=(), freshness=6.0, max_entries=8192, check=lambda: None, volatile_roots=(),
                 max_sample_entries=8192, persistent_journal=False):
        self.persistent_journal = persistent_journal
        self.home, self.repository = Path(home), Path(repository)
        self.lease, self.execution, self.check = lease, execution, check
        self.roots = {str(Path(p)): d for p, d in roots.items()}
        if not self.roots or any(d not in DOMAINS for d in self.roots.values()):
            raise ValueError('explicit owned roots/domains required')
        self.volatile_roots = tuple(map(Path, volatile_roots))
        self.excluded = tuple(str(Path(p)) for p in excluded)
        self.freshness, self.max_entries = freshness, max_entries
        if type(max_sample_entries) is not int or max_sample_entries < 1:
            raise ValueError('positive allocation sampling work bound required')
        # Inventory page size remains independent of the aggregate sample bound.
        self.max_sample_entries = max_sample_entries
        self.native = {}
        self.native_guardian = None
        self.native_observer = None
        self.resources = None
        self.observation_path = self.home / "observation.json"
        self.last_tick = 0.0
        self.busy = False
        self.last = None
        self.startup_observation = None
        self._startup_outputs = []
        # Fences restart on reopen. Persisted visibility never authorizes
        # skipping validation after an interruption or ownership reacquisition.
        self._baseline_fence_cursor = None
        self.pending = []
        self.pending_anonymous = {}
        self.lease.validate(self.repository)
        for root in (*self.roots, *self.excluded, str(self.home)):
            self.safe(root)
        if any(Path(a).is_relative_to(b) or Path(b).is_relative_to(a)
               for a in self.roots for b in self.roots if a != b):
            raise ValueError('overlapping accounting roots')
        self.home.mkdir(mode=0o700, parents=True, exist_ok=True)
        # Each process opens its own lock description. Repository EX is shared
        # across the supervisor/child; this gate serializes their ledger SQL.
        self._serial = threading.RLock()
        self._depth = 0
        self.waiting = False
        self.required_peer = None
        self._gate = os.open(self.home/'ledger.lock', os.O_RDWR|os.O_CREAT|os.O_NOFOLLOW, 0o600)
        try:
            with self.serialized():
                self._initialize(execution, excluded)
        except BaseException:
            if hasattr(self, 'db'):
                self.db.close()
            os.close(self._gate)
            raise

    def _initialize(self, execution, excluded):
        self.db = sqlite3.connect(self.home/'ledger.sqlite3')
        self._registered = None
        self._primary_resources = None
        mode = 'PERSIST' if self.persistent_journal else 'DELETE'
        self.db.execute('PRAGMA journal_mode='+mode)
        self.db.executescript('''PRAGMA synchronous=FULL;
            PRAGMA fullfsync=ON; PRAGMA cache_size=-2048; PRAGMA temp_store=MEMORY;
            CREATE TABLE IF NOT EXISTS state(k TEXT PRIMARY KEY,v TEXT);
            CREATE TABLE IF NOT EXISTS files(path TEXT PRIMARY KEY,domain TEXT,dev INTEGER,ino INTEGER,birth TEXT,base INTEGER,amount INTEGER,mutable INTEGER DEFAULT 0);
            CREATE TABLE IF NOT EXISTS dirs(path TEXT PRIMARY KEY,domain TEXT,dev INTEGER,ino INTEGER,mtime INTEGER,ctime INTEGER,offset INTEGER DEFAULT 0,skipped INTEGER DEFAULT 0,scanned INTEGER DEFAULT 0);
            CREATE TABLE IF NOT EXISTS totals(domain TEXT PRIMARY KEY,base INTEGER DEFAULT 0,growth INTEGER DEFAULT 0);
            CREATE TABLE IF NOT EXISTS growth(domain TEXT,dev INTEGER,ino INTEGER,birth TEXT,amount INTEGER,PRIMARY KEY(dev,ino,birth));
            CREATE INDEX IF NOT EXISTS file_identity ON files(dev,ino,birth);
            CREATE INDEX IF NOT EXISTS mutable_files ON files(mutable) WHERE mutable=1;
            CREATE INDEX IF NOT EXISTS pending_dirs ON dirs(scanned,path);
        ''')
        if 'recurring' not in {row[1] for row in self.db.execute('PRAGMA table_info(dirs)')}:
            self.db.execute('ALTER TABLE dirs ADD COLUMN recurring INTEGER NOT NULL DEFAULT 1')
        # Legacy/control membership remains active until its replacement coverage
        # and qualified lifecycle retirement land together. No domain is disabled.
        self.db.executescript('''
            CREATE INDEX IF NOT EXISTS recurring_directories ON dirs(path) WHERE recurring=1;
            CREATE INDEX IF NOT EXISTS recurring_pages ON dirs(scanned,path) WHERE recurring=1;
        ''')
        config = json.dumps({'execution': execution, 'roots': self.roots,
            'anchors': {p: list(signature(Path(p).stat())[:2]) for p in self.roots},
            'excluded': self.excluded, 'volatile_roots': list(map(str,self.volatile_roots))}, sort_keys=True)
        found = self.get('config')
        policy = self.get('allocation-birth-policy')
        expected_policy = identity_policy()
        if found is not None:
            if policy is None:
                # Old Linux stat assigned every root the same missing birth.
                # Check only the bounded root roster by its primary key; never
                # rescan population-sized historical files on ordinary retry.
                roots = [self.db.execute('SELECT birth FROM files WHERE path=?', (path,)).fetchone()
                         for path in self.roots]
                if expected_policy == 'linux-native-handle-v1' or any(row == ('unknown',) for row in roots):
                    raise OSError('legacy allocation birth identity is ambiguous; retained ledger requires owner reconciliation')
            elif policy != expected_policy:
                raise OSError('allocation birth identity policy changed; retain original ledger')
        if policy is None:
            self.put('allocation-birth-policy', expected_policy)
        self.new_execution = found is None
        if found is not None and found != config:
            raise OSError('allocation baseline execution/root identity drift')
        if found is None:
            self.put('config', config)
            self.put('phase', 'inventory')
            for domain in DOMAINS:
                self.db.execute('INSERT OR IGNORE INTO totals(domain) VALUES(?)',(domain,))
            for path, domain in self.roots.items():
                self._record(Path(path), domain, baseline=True)
            self.db.commit()
        for domain in DOMAINS:
            self.db.execute('INSERT OR IGNORE INTO totals(domain) VALUES(?)',(domain,))
        if self.get('repository-temp-discovery') != '1':
            # One upgrade pass over indexed repository members; never rebase an
            # existing inode or replay this population on recurring observations.
            for (name,) in self.db.execute("SELECT path FROM files WHERE domain='native-repository' AND instr(path,'-tmp-')>0"):
                if '-tmp-' in Path(name).name:
                    self.db.execute('UPDATE files SET mutable=1 WHERE path=?',(name,))
            self.put('repository-temp-discovery','1')
        self.db.execute('CREATE TABLE IF NOT EXISTS command_history(id TEXT PRIMARY KEY,attempt TEXT,record TEXT NOT NULL)')
        self.db.commit()
        self.baseline = self.get('baseline')

    @contextmanager
    def observation(self, *, started=None):
        """Retain the oldest measurement start across nested locks and writers."""
        now = time.monotonic()
        started = now if started is None else started
        if (type(started) not in (int, float) or not math.isfinite(started)
                or not 0 <= started <= now):
            raise SnapshotResourceRefusal('allocation observation start invalid')
        outer = _OBSERVATION.get()
        if outer is not None and outer[0] is self:
            started = min(started, outer[1])
        token = _OBSERVATION.set((self, started))
        try:
            yield started
        finally:
            _OBSERVATION.reset(token)

    @contextmanager
    def serialized(self):
        with self._serial:
            if self._depth:
                self._depth += 1
                try:
                    yield
                finally:
                    self._depth -= 1
                return
            outer = _OBSERVATION.get()
            began = outer[1] if outer is not None and outer[0] is self else time.monotonic()
            self.waiting = True
            try:
                while True:
                    try:
                        fcntl.flock(self._gate, fcntl.LOCK_EX|fcntl.LOCK_NB)
                        break
                    except BlockingIOError:
                        self.check()
                        if time.monotonic()-began >= self.freshness:
                            raise SnapshotResourceRefusal('allocation ledger serialization unavailable/stale')
                        time.sleep(0.01)
                self.waiting = False
                self._depth = 1
                try:
                    yield
                finally:
                    self._depth = 0
                    fcntl.flock(self._gate, fcntl.LOCK_UN)
            finally:
                self.waiting = False

    def close(self):
        try:
            # Persist the already observed finite batch even after a deadline.
            # This does not admit work or turn failed observation into success.
            self.db.set_progress_handler(None, 0)
            with self.serialized():
                self._flush()
                self.db.commit()
        finally:
            self.db.close()
            os.close(self._gate)
            if self._registered is not None:
                self._primary_resources.unregister(self._registered)
                self._registered = None

    def bind_resources(self, resources):
        self._primary_resources = resources
        self.resources = resources
        self._registered = resources.register(self.home/'ledger.sqlite3', sqlite=True)
        self.db.execute('PRAGMA max_page_count='+str(max(1, resources.max_spool_bytes//4096)))
        # The ledger is not a job_connect connection: poll resource constraints
        # during its SQL without recursively entering this same connection.
        def progress():
            # Never reenter ledger SQL from a SQLite progress callback.
            previous = self.busy
            self.busy = True
            try:
                return resources.progress()
            finally:
                self.busy = previous
        self.db.set_progress_handler(progress, 1000)

    def prepare_native(self, repository, control, home, arguments):
        if self.native_guardian is None:
            return None
        from .native_lifecycle import NativeCommand
        return NativeCommand(self, repository, control, home, arguments)

    def prepare_readback(self, repository, control, target, snapshot):
        # Preserve pre-mkdir ownership checks on both ordinary and explicit
        # guardian routes. The restore command independently retains this scope.
        if Path(repository) != self.repository:
            raise OSError('readback repository differs from allocation owner')
        self.domain(target)
        self.watch(target, tree=True)

    @ledger_serialized
    def retire_resource_paths(self, paths, resources):
        """Close final resource references and membership in one ledger gate.

        Ordinary JobResources has active refcounts, without rehearsal pins.
        Overlapping unresolved command scopes retain independent H2 authority.
        """
        paths = tuple(map(Path, paths))
        before = {path: resources.paths[path] for path in paths}
        retiring = [path for path, count in before.items()
                    if count == 1 and not path.is_relative_to(self.home)]
        self._closed_measurement(retiring)
        self.tick(force=True)
        try:
            self.db.execute('BEGIN IMMEDIATE')
            self._retire_membership(retiring)
            for path, count in before.items():
                if resources.paths.get(path) != count:
                    raise OSError('resource references changed during closure')
                if count == 1:
                    del resources.paths[path]
                else:
                    resources.paths[path] = count - 1
            if time.monotonic()-_OBSERVATION.get()[1] >= self.freshness:
                raise SnapshotResourceRefusal('resource retirement stale')
            self.db.commit()
        except BaseException:
            self.db.rollback()
            resources.paths.update(before)
            raise

    @staticmethod
    def safe(path):
        path = Path(path)
        if not path.is_absolute() or path.resolve() != path:
            raise OSError('redirected/nonabsolute allocation path: '+str(path))
        return path

    @ledger_serialized
    def get(self, key):
        row = self.db.execute('SELECT v FROM state WHERE k=?', (key,)).fetchone()
        return row[0] if row else None

    @ledger_serialized
    def put(self, key, value):
        self.db.execute('INSERT OR REPLACE INTO state VALUES(?,?)', (key, value))
        if self._depth == 1:
            self.db.commit()

    def domain(self, path):
        path = self.safe(path)
        if any(path.is_relative_to(p) for p in self.excluded):
            raise OSError('write attempted in bound read-only allocation exclusion')
        for root, domain in self.roots.items():
            if path.is_relative_to(root):
                return domain
        raise OSError('writer outside allocation ownership: '+str(path))

    def _record(self, path, domain, *, baseline=False, mutable=False, info=None):
        if info is None:
            try:
                info = allocation_lstat(path)
            except FileNotFoundError:
                return
        if not (stat.S_ISREG(info.st_mode) or stat.S_ISDIR(info.st_mode)):
            raise OSError('special/redirected allocation member: '+str(path))
        if info.st_dev != Path(next(p for p in self.roots if path.is_relative_to(p))).stat().st_dev:
            raise OSError('allocation crossed volume')
        amount = allocation(info)
        if baseline and any(path.is_relative_to(p) for p in self.volatile_roots):
            baseline = False  # Live operator logs never become retained credit.
        if not baseline and getattr(self, '_inventory_recording', False):
            # Reuse the finite pending-measurement path if SQLite aborts this
            # inventory transaction. Positive observations are not rollback credit.
            self.pending.append(('record', path, domain, info, False))
        row = self.db.execute('SELECT dev,ino,birth,base,mutable FROM files WHERE path=?', (str(path),)).fetchone()
        same = row is not None and tuple(row[:3]) == (info.st_dev, info.st_ino, birth(info))
        base = row[3] if same else amount if baseline else 0
        shared = getattr(self, 'inventory_entry', None)
        if not baseline and not same and shared is not None and not path.is_relative_to(shared.coverage.home):
            retained = self.db.execute('SELECT domain,base FROM files WHERE dev=? AND ino=? AND birth=? LIMIT 1',
                (info.st_dev,info.st_ino,birth(info))).fetchone()
            if retained is None:
                retained = shared.baseline_inode((info.st_dev, info.st_ino, birth(info)))
            if retained is not None:
                base = retained[1]
        self.db.execute('INSERT OR REPLACE INTO files VALUES(?,?,?,?,?,?,?,?)',
            (str(path),domain,info.st_dev,info.st_ino,birth(info),base,amount,int(mutable or (same and row[4]))))
        if baseline and row is None:
            self.db.execute('UPDATE totals SET base=base+? WHERE domain=?',(base,domain))
        if not baseline:
            previous=self.db.execute('SELECT amount,domain FROM growth WHERE dev=? AND ino=? AND birth=?',
                (info.st_dev,info.st_ino,birth(info))).fetchone()
            delta=max(0,amount-base)-(previous[0] if previous else 0)
            if delta>0:
                self.db.execute('UPDATE totals SET growth=growth+? WHERE domain=?',(delta,previous[1] if previous else domain))
            self.db.execute('''INSERT INTO growth VALUES(?,?,?,?,?) ON CONFLICT(dev,ino,birth)
                DO UPDATE SET amount=max(amount,excluded.amount)''',
                (domain,info.st_dev,info.st_ino,birth(info),max(0,amount-base)))
        if stat.S_ISDIR(info.st_mode):
            if baseline and shared is not None and shared.skip_directory(path, info):
                return
            self.db.execute('INSERT OR IGNORE INTO dirs(path,domain,dev,ino,mtime,ctime) VALUES(?,?,?,?,?,?)',
                (str(path),domain,*signature(info)))
            members = getattr(self, 'member_accounting', None)
            if members is not None and members.owner(path) is not None:
                self.db.execute('UPDATE dirs SET recurring=0,scanned=1 WHERE path=?', (str(path),))

    def _page(self, row, *, baseline, deadline, visit=lambda: None):
        """Use PayloadScratch's kernel-block/in-block directory cursor rule."""
        name, domain, dev, ino, mtime, ctime, offset, skipped = row
        path = self.safe(name)
        if baseline and any(path.is_relative_to(p) for p in self.volatile_roots):
            self.db.execute('UPDATE dirs SET scanned=1 WHERE path=?',(name,))
            return True
        if not baseline:
            self._record(path,domain)
        try:
            fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        except FileNotFoundError:
            if baseline or name in self.roots:
                raise
            # Disposal may finish after this directory was queued. Keep its
            # inode fence and all charged high waters; only finish the cursor.
            self.db.execute('UPDATE dirs SET offset=0,skipped=0,scanned=1 WHERE path=?',(name,))
            return True
        try:
            sig = signature(os.fstat(fd))
            if sig != (dev,ino,mtime,ctime):
                if baseline:
                    raise OSError('pre-write baseline directory changed')
                offset = skipped = 0
            os.lseek(fd, offset, os.SEEK_SET)
            block = end = offset
            used = count = 0
            replay = skipped
            complete = True
            with os.scandir(fd) as entries:
                for child in entries:
                    visit()  # Kernel-block replay also consumes discovery work.
                    observed = os.lseek(fd, 0, os.SEEK_CUR)
                    if observed != end:
                        block,end,used = end,observed,0
                    used += 1
                    if replay:
                        replay -= 1
                        continue
                    self.check()
                    target = path/child.name
                    shared = getattr(self, 'inventory_entry', None)
                    omitted = shared is not None and target.is_relative_to(shared.coverage.home)
                    if not omitted and not any(target.is_relative_to(p) for p in self.excluded):
                        self._record(target,domain,baseline=baseline,
                            mutable=domain == 'native-repository' and '-tmp-' in target.name)
                    count += 1
                    if count >= self.max_entries or time.monotonic() >= deadline:
                        complete = False
                        break
            if signature(os.fstat(fd)) != sig:
                # No partial membership can authorize a complete observation.
                if baseline:
                    raise OSError('pre-write baseline changed during inventory')
                self.db.execute('UPDATE dirs SET offset=0,skipped=0,scanned=0 WHERE path=?',(name,))
                return False
            self.db.execute('UPDATE dirs SET dev=?,ino=?,mtime=?,ctime=?,offset=?,skipped=?,scanned=? WHERE path=?',
                (*sig,0 if complete else block,0 if complete else used,int(complete),name))
            return complete
        finally:
            os.close(fd)

    @ledger_serialized
    def startup_check(self, growth_bytes=None):
        # No application writer is enabled yet. Charge new inventory/control
        # allocations while the retained repository baseline is still paging.
        began = time.monotonic()
        def bounded():
            self.check()
            if time.monotonic()-began >= self.freshness:
                raise SnapshotResourceRefusal('startup allocation accounting stale')
        for path in self.volatile_roots:
            self._tree_writers(path,bounded)
        own = max(int(self.get('control_highwater') or 0),
            sum(allocation(p.stat()) for p in self.home.iterdir() if p.is_file()))
        self.put('control_highwater',str(own))
        growth = own + sum(n for (n,) in self.db.execute('SELECT growth FROM totals'))
        self.db.commit()
        if growth_bytes is not None and growth > growth_bytes:
            raise SnapshotResourceRefusal('startup owned allocation growth budget exceeded')
        self.startup_observation = {'owned_growth_bytes': growth,
            'sampled_monotonic': time.monotonic(), 'sampled_at': stamp(),
            'basis': 'startup controls and volatile outputs; not a complete allocation sample'}
        return growth

    def inventory_step(self, seconds=0.25, *, progress=None):
        """Publish only committed bounded work, outside ledger SQL/locks.

        The optional callback must not sample the ledger. Its failures propagate
        before any payload writer is enabled; existing no-argument checks and
        callers without a progress callback retain their contract.
        """
        deadline = time.monotonic()+seconds
        while time.monotonic() < deadline:
            done, checkpoint = self._inventory_checkpoint(deadline)
            if progress is not None:
                progress(checkpoint)
            if done:
                return True
        return False

    def _baseline_checkpoint(self, stage, cursor, **work):
        # O(1) additive state, with no census/backfill on legacy partial ledgers.
        # These count work since tracking began, never total inventory coverage.
        previous = json.loads(self.get('baseline-progress') or '{}')
        counts = dict(previous.get('work_since_tracking', {}))
        for key, value in work.items():
            counts[key] = counts.get(key, 0) + value
        checkpoint = {'execution': self.execution, 'sequence': previous.get('sequence', 0)+1,
            'checkpoint_at': stamp(), 'checkpoint_epoch': wall_time(), 'stage': stage, 'cursor': cursor,
            'work_since_tracking': counts,
            'work_basis': 'committed work since first progress checkpoint; repeats included; legacy prior work unknown',
            'total_entries': None, 'remaining_entries': None, 'eta_seconds': None,
            'unknown_reason': 'no complete population census during baseline construction',
            'allocation_sample_complete': False}
        self.put('baseline-progress', json.dumps(checkpoint, sort_keys=True))
        self.db.commit()
        # startup_check has its own measurement boundary and age; it is not
        # baseline coverage and cannot satisfy owned_growth's sample contract.
        return dict(checkpoint, startup_allocation=self.startup_observation,
            spool_resources=self.resources.metrics() if self.resources is not None else None)

    def note_startup_output(self, path):
        """Queue metadata of a public status inode before atomic replacement.

        Called outside ledger SQL; no sampling, traversal or SQL is permitted
        here. Both temporary and published names are in the volatile job scope.
        """
        path = Path(path)
        if not any(path.is_relative_to(root) for root in self.volatile_roots):
            raise OSError('baseline publication outside volatile outputs')
        if len(self._startup_outputs) >= 2:
            raise OSError('baseline publication metadata batch exceeded')
        self._startup_outputs.append((path, allocation_lstat(path)))

    @ledger_serialized
    def charge_startup_outputs(self):
        # Drain after the publication callback returns, including on failure.
        # Saved inode metadata retains the temporary's charge after rename.
        for path, info in self._startup_outputs:
            self._record(path, self.domain(path), info=info)
        self.db.commit()
        self._startup_outputs.clear()

    @ledger_serialized
    def _inventory_checkpoint(self, deadline):
        self.lease.validate(self.repository)
        self.check()
        if self.get('phase') == 'sealed':
            return True, self._baseline_checkpoint('sealed', {'baseline': self.baseline})
        row = self.db.execute('SELECT path,domain,dev,ino,mtime,ctime,offset,skipped FROM dirs WHERE scanned=0 LIMIT 1').fetchone()
        if row is not None:
            pages = visited = 0
            cursor = None
            def visit():
                nonlocal visited
                visited += 1
            def persist(*, checkpoint=True):
                events, anonymous = list(self.pending), dict(self.pending_anonymous)
                flushed = False
                try:
                    self._flush()
                    flushed = True
                    if checkpoint:
                        return self._baseline_checkpoint('inventory', cursor,
                            inventory_pages=pages, inventory_entry_visits=visited)
                    self.db.commit()
                except BaseException:
                    if flushed:
                        # _flush restores on its own failure; retain its drained
                        # measurements also when the subsequent commit fails.
                        self.pending = events + self.pending
                        for identity, amount in anonymous.items():
                            self.pending_anonymous[identity] = max(amount, self.pending_anonymous.get(identity, 0))
                    raise
            self._inventory_recording = True
            try:
                while row is not None:
                    self._page(row, baseline=True, deadline=deadline, visit=visit)
                    pages += 1
                    offset, skipped, scanned = self.db.execute(
                        'SELECT offset,skipped,scanned FROM dirs WHERE path=?', (row[0],)).fetchone()
                    cursor = {'path': row[0], 'offset': offset, 'skipped': skipped,
                              'directory_complete': bool(scanned)}
                    # Match the existing hash/fence page scale. Empty pages
                    # consume this bound even when the clock does not advance.
                    if pages >= 256 or time.monotonic() >= deadline:
                        break
                    self.lease.validate(self.repository)
                    self.check()
                    if time.monotonic() >= deadline:
                        break
                    row = self.db.execute('SELECT path,domain,dev,ino,mtime,ctime,offset,skipped FROM dirs WHERE scanned=0 LIMIT 1').fetchone()
            except BaseException:
                self._inventory_recording = False
                # Like sample()/close(), retain observed positive increments;
                # never blanket-rollback a later ownership/resource refusal.
                # persist() below owns draining and restoring measurements.
                if cursor is not None:
                    saved = self.db.execute('SELECT offset,skipped,scanned FROM dirs WHERE path=?',
                                            (cursor['path'],)).fetchone()
                    if saved == (cursor['offset'], cursor['skipped'], int(cursor['directory_complete'])):
                        persist()
                    else:
                        # SQLite itself may have aborted the transaction. Its
                        # rolled-back cursor cannot support completed progress.
                        persist(checkpoint=False)
                else:
                    persist(checkpoint=False)
                raise
            finally:
                self._inventory_recording = False
            return False, persist()
        shared = getattr(self, 'inventory_entry', None)
        if shared is not None and not shared.reconcile_step():
            return False, self._baseline_checkpoint('inventory-delta', {'scope_index': self.get('inventory-dirty-index'), 'path': self.get('inventory-dirty-cursor')})
        if self._baseline_fence_cursor is None:
            # Preserve the existing ordered hash, cursor and legacy baseline.
            cursor = self.get('hash_cursor') or ''
            chain = self.get('hash_chain') or hashlib.sha256(self.get('config').encode()).hexdigest()
            rows = self.db.execute('SELECT path,domain,dev,ino,birth,base FROM files WHERE path>? ORDER BY path LIMIT 256', (cursor,)).fetchall()
            for item in rows:
                self.check()
                chain = hashlib.sha256(bytes.fromhex(chain)+json.dumps(item,separators=(',',':')).encode()+b'\n').hexdigest()
                cursor = item[0]
            self.put('hash_cursor', cursor)
            self.put('hash_chain', chain)
            if not rows:
                self._baseline_fence_cursor = ''
            return False, self._baseline_checkpoint('hash', {'path': cursor}, hash_rows=len(rows))
        # Page the final check without a live SQL cursor across publication.
        # Repository EX remains held. Reopen restarts this entire fence pass.
        rows = self.db.execute('SELECT path,dev,ino,mtime,ctime FROM dirs WHERE path>? ORDER BY path LIMIT 256',
            (self._baseline_fence_cursor,)).fetchall()
        checked = 0
        for name, dev, ino, mtime, ctime in rows:
            self.check()
            if not any(Path(name).is_relative_to(p) for p in self.volatile_roots):
                if signature(self.safe(name).stat()) != (dev,ino,mtime,ctime):
                    raise OSError('pre-write baseline fence changed; preserve incomplete inventory')
                checked += 1
        if rows:
            self._baseline_fence_cursor = rows[-1][0]
            return False, self._baseline_checkpoint('fence', {'path': self._baseline_fence_cursor},
                fence_rows=len(rows), fence_directories_checked=checked)
        self.baseline = self.get('hash_chain')
        self.put('baseline', self.baseline)
        self.put('phase', 'sealed')
        return True, self._baseline_checkpoint('sealed', {'baseline': self.baseline})

    def _queue(self, event):
        # At most one finite writer batch is uncheckpointed. Time-based ticks
        # and final samples persist it; a killed process can lose this batch.
        self.pending.append(event)
        self.tick(force=len(self.pending)+len(self.pending_anonymous) >= 256)

    @ledger_serialized
    def watch(self, path, *, tree=False):
        if self.get('phase') != 'sealed':
            raise OSError('writes forbidden before synchronized allocation baseline')
        path = Path(path)
        domain = self.domain(path)
        from .allocation_members import bound_members
        members = bound_members(self, path)
        if tree and members is not None and members.owner(path) is not None:
            raise OSError('unmediated tree watch inside incremental capture')
        if members is not None:
            members.require_effect(path)
        info = allocation_lstat(path) if path.exists() else None
        self._queue(('watch', path, domain, info, tree))

    @ledger_serialized
    def settle(self, path):
        path = Path(path)
        domain = self.domain(path)
        from .allocation_members import bound_members
        members = bound_members(self, path)
        if members is not None and members.owner(path) == str(path):
            if not members.close_step(path):
                raise SnapshotResourceRefusal('capture closure pending; resume close_step')
            return
        began = _OBSERVATION.get()[1]
        visited = 0
        def budget():
            nonlocal visited
            visited += 1
            self.check()
            if visited > self.max_sample_entries:
                raise SnapshotResourceRefusal('local allocation settlement work bound exceeded')
            if time.monotonic()-began >= self.freshness:
                raise SnapshotResourceRefusal('local allocation settlement stale')
        stack = [path]
        while stack:
            budget()
            member = stack.pop()
            try:
                info = allocation_lstat(member)
            except FileNotFoundError:
                continue
            self._queue(('record', member, domain, info, False))
            if stat.S_ISDIR(info.st_mode):
                with os.scandir(member) as entries:
                    for entry in entries:
                        budget()
                        stack.append(Path(entry.path))
        self._queue(('settle', path, domain, None, False))

    @ledger_serialized
    def replace(self, path):
        path = Path(path)
        self._queue(('replace', path, self.domain(path), None, False))

    def record_anonymous(self, allocations):
        # Resource polling also runs while waiting for another process's ledger
        # lock. Buffer identities without SQL or reacquiring that file lock;
        # the next acquired sample/close persists their positive high waters.
        with self._serial:
            for identity, amount in allocations.items():
                self.pending_anonymous[identity] = max(amount,self.pending_anonymous.get(identity,0))
            if not self.busy and not self.waiting:
                self.tick(force=len(self.pending)+len(self.pending_anonymous) >= 256)

    def _charge_native(self, evidence, pgid):
        # Keep exact native births across homes/retries in this execution. The
        # executing stat birth representation retains named-baseline compatibility;
        # an exact birth/generation collision refuses instead of aliasing history.
        from .backup_observation import descriptor_allocations, descriptor_birth
        allocations = descriptor_allocations(evidence, pgid)
        self._native_births(evidence['files'])
        self._charge_anonymous(allocations, 'native-temporary')

    def _charge_anonymous(self, allocations, default_domain='metadata'):
        for identity, amount in allocations.items():
            dev, ino, born = identity
            old = self.db.execute('SELECT domain,amount FROM growth WHERE dev=? AND ino=? AND birth=?', identity).fetchone()
            named = self.db.execute('SELECT domain,base FROM files WHERE dev=? AND ino=? AND birth=? LIMIT 1', identity).fetchone()
            shared = getattr(self, 'inventory_entry', None)
            if named is None and shared is not None:
                named = shared.baseline_inode(identity)
            domain = old[0] if old else named[0] if named else default_domain
            increment = max(0, amount-(named[1] if named else 0))
            delta = max(0, increment-(old[1] if old else 0))
            self.db.execute('UPDATE totals SET growth=growth+? WHERE domain=?', (delta,domain))
            self.db.execute("""INSERT INTO growth VALUES(?,?,?,?,?) ON CONFLICT(dev,ino,birth)
                DO UPDATE SET amount=max(amount,excluded.amount)""", (domain,dev,ino,born,increment))

    def _flush(self):
        events, self.pending = self.pending, []
        anonymous, self.pending_anonymous = self.pending_anonymous, {}
        try:
            for event in [*events, *(('anonymous', key, amount) for key,amount in anonymous.items())]:
                action = event[0]
                if action == 'anonymous':
                    _, identity, amount = event
                    self._charge_anonymous({identity: amount})
                    continue
                action, path, domain, info, tree = event
                prefix = str(path)
                if action == 'replace':
                    self.db.execute('DELETE FROM files WHERE path=?',(prefix,))
                elif action == 'settle':
                    self.db.execute('UPDATE files SET mutable=0 WHERE path=? OR (path>=? AND path<?)', (prefix,prefix+'/',prefix+'0'))
                    self.db.execute('DELETE FROM state WHERE k=?',('watch:'+prefix,))
                else:
                    if info is not None:
                        self._record(path,domain,mutable=action == 'watch' and not tree,info=info)
                    if action == 'watch':
                        self.db.execute('INSERT OR IGNORE INTO state VALUES(?,?)', ('watch:'+prefix,json.dumps({'domain':domain,'tree':tree})))
        except BaseException:
            self.pending = events + self.pending
            for identity,amount in anonymous.items():
                self.pending_anonymous[identity] = max(amount,self.pending_anonymous.get(identity,0))
            raise

    @contextmanager
    def activate(self):
        token = _ACTIVE.set(self)
        try:
            yield self
        finally:
            _ACTIVE.reset(token)

    @ledger_serialized
    @guarded_sample
    def sample(self, native_observer=None, resources=None):
        if self.busy:
            raise OSError('recursive allocation observation')
        self.busy = True
        began = _OBSERVATION.get()[1]
        work = {'limit':self.max_sample_entries, 'consumed':0, 'by_stage':{},
                'complete':False, 'dropped':0, 'refusals':0}
        self.sampling_work = work
        try:
            self.lease.validate(self.repository)
            if self.get('phase') != 'sealed':
                raise OSError('allocation baseline incomplete')
            shared=getattr(self,'inventory_entry',None)
            if shared is not None and shared.enabled:
                shared.validate_current()
            def budget(stage=None, amount=1):
                self.check()
                if time.monotonic()-began >= self.freshness:
                    raise SnapshotResourceRefusal('allocation inventory stale/incomplete')
                if stage is not None:
                    work['stage'] = stage
                    if amount > self.max_sample_entries-work['consumed']:
                        work['refusals'] += 1
                        raise SnapshotResourceRefusal('allocation sampling work bound exceeded: '+stage)
                    work['consumed'] += amount
                    work['by_stage'][stage] = work['by_stage'].get(stage,0)+amount
            budget('pending-writers', len(self.pending)+len(self.pending_anonymous))
            self._flush()
            config=json.loads(self.get('config'))
            for root,anchor in config['anchors'].items():
                budget('roots')
                info=allocation_lstat(self.safe(root))
                if [info.st_dev,info.st_ino] != anchor:
                    raise OSError('allocation ownership root replaced')
                self._record(Path(root),self.roots[root],info=info)
            from .allocation_members import sample_members
            sample_members(self,budget)
            # BINARY prefix ranges use state.k's index even when native-birth
            # history grows. Default SQLite LIKE need not use that index.
            # Read a bounded registration population once, not once per watch.
            registrations = [(key, json.loads(raw)) for key,raw in self.db.execute(
                "SELECT k,v FROM state WHERE k>='native:' AND k<'native;' ORDER BY k LIMIT ?", (self.max_sample_entries+1,))]
            budget('native-registrations', len(registrations))
            native_homes = {Path(item['home']) for key,item in registrations}
            guardian_homes = {}
            for key,item in registrations:
                if item.get('guardian') is not None:
                    scope = json.dumps(item['guardian'],sort_keys=True)
                    guardian_homes.setdefault(scope,set()).add(Path(item['home']))
            # Unresolved command intent is coverage authority independently of
            # ordinary payload settlement and closed-resource watch retirement.
            # Only transactional command retirement removes this authority.
            command_scopes = set()
            for key,item in registrations:
                for name in item.get('scopes', ()):
                    budget('command-scope-references')
                    path = Path(name)
                    if path not in command_scopes:
                        command_scopes.add(path)
                        self._tree_writers(path,lambda: budget('command-scope-members'))
            for key, raw in self.db.execute("SELECT k,v FROM state WHERE k>='watch:' AND k<'watch;' ORDER BY k LIMIT ?", (self.max_sample_entries+1,)).fetchall():
                budget('watches')
                path=Path(key[6:]); item=json.loads(raw)
                if item['tree'] and path in command_scopes:
                    continue  # Already measured from the independent authority.
                self._record(path,item['domain'],mutable=not item['tree'])
                if item['tree'] and path.exists():
                    self._tree_writers(path,lambda: budget('tree-members'))
            # Legacy numeric registrations have no explicit scopes. Preserve
            # their independent coverage after generic watch removal.
            for key, item in registrations:
                if not item.get('scopes') and item.get('command_state') != 'guardian':
                    budget('legacy-native-scopes')
                    self._tree_writers(Path(item['home']), lambda: budget('legacy-native-members'))
            self._sample_membership(budget, began)
            domains={d:{'coverage':'complete','retained_baseline_bytes':0,'positive_growth_bytes':0} for d in DOMAINS}
            for domain,base,growth in self.db.execute('SELECT domain,base,growth FROM totals'):
                domains[domain]['retained_baseline_bytes']=base
                domains[domain]['positive_growth_bytes']=growth
            # The ledger and its journal are newly owned control allocations.
            measured_control = 0
            for path in self.home.iterdir():
                budget('ledger-controls')
                if path.is_file():
                    measured_control += allocation(path.stat())
            own=max(int(self.get('control_highwater') or 0), measured_control)
            self.put('control_highwater', str(own))
            domains['control']['positive_growth_bytes']+=own
            from .snapshot_index import current_resources
            jobs = {job for job in (resources, self._primary_resources, current_resources()) if job is not None}
            for job in jobs:
                # sample() does not invoke cancellation; caller already polls.
                resource_began = time.monotonic()
                # JobResources.sample walks this set before returning. Refuse
                # an over-bound pinned history before entering that walk.
                budget('resource-paths', len(job.paths))
                job.sample()
                resource_start = getattr(job, 'observed_start', resource_began)
                if (type(resource_start) not in (int, float) or not math.isfinite(resource_start)
                        or not 0 <= resource_start <= time.monotonic()):
                    raise OSError('registered resource observation start unavailable/stale')
                began = min(began, resource_began, resource_start)
                for path in tuple(job.paths):
                    if not Path(path).is_relative_to(self.home):
                        self._record(Path(path), self.domain(path), mutable=True)
                if time.monotonic()-job.last_sample >= self.freshness:
                    raise OSError('registered resource observation stale')
                if job.anonymous_error is not None or job.anonymous_bytes is None or job.anonymous_allocated_bytes is None:
                    raise OSError('registered anonymous allocation unavailable')
                self.record_anonymous(job.anonymous_allocations)
            if not jobs and self.get('writers_active') == 'yes':
                raise OSError('active allocation observer requires JobResources')
            key = 'resources:'+str(os.getpid())
            self._flush()
            self.put(key, json.dumps({'started_monotonic':began, 'sampled_monotonic':time.monotonic()}))
            peer_state = 'not-required'
            if self.required_peer is not None:
                pid, launched = self.required_peer
                raw = self.get('resources:'+str(pid))
                peer_state = 'initializing' if raw is None else 'observed'
                peer = None if raw is None else json.loads(raw)
                since = launched if peer is None else peer.get('started_monotonic')
                finished = since if peer is None else peer.get('sampled_monotonic')
                if (any(type(v) not in (int, float) or not math.isfinite(v) for v in (since, finished))
                        or not 0 <= since <= finished <= time.monotonic()
                        or time.monotonic()-since >= self.freshness):
                    raise OSError('capture child resource accounting stale/unavailable')
                began = min(began, since)
            # Registered writers may have updated the persisted high-water rows.
            for domain,base,growth in self.db.execute('SELECT domain,base,growth FROM totals'):
                domains[domain]['positive_growth_bytes'] = growth + (own if domain == 'control' else 0)
            native=[]
            # State is shared under ledger.lock. Parent queries actual native
            # groups independently, including while the child waits in Restic.
            observed_guardians = set()
            for key,item in registrations:
                home,pgid = Path(item['home']),item['pgid']
                if pgid is None:
                    raise OSError('native pre-dispatch scope awaits PID attachment')
                guardian = item.get('guardian')
                if guardian is not None:
                    scope = json.dumps(guardian,sort_keys=True)
                    if (guardian.get('pgid') != pgid or guardian.get('execution') != self.execution
                            or guardian.get('baseline') != self.baseline):
                        raise OSError('native census guardian registration differs')
                    if scope in observed_guardians:
                        continue  # All row authorities still validated above.
                    anchor = self.get('native-census:'+guardian['settlement_id'])
                    # Legacy rows keep their original per-home census. Only
                    # explicit registration can mint a shared observer anchor.
                    if anchor is not None:
                        anchor = json.loads(anchor)
                        if anchor['guardian'] != guardian or Path(anchor['home']) not in guardian_homes[scope]:
                            raise OSError('native census anchor outside retained guardian coverage')
                        observed_guardians.add(scope)
                        home = Path(anchor['home'])
                if native_observer is None:
                    raise OSError('native open-unlinked observer unavailable')
                budget('native-censuses')
                if native_observer is native_unlinked:
                    evidence = native_observer(pgid, home, retain=lambda batch: self._retain_native(batch, pgid))
                else:
                    # Legacy injected observers retain their two-argument API.
                    evidence = native_observer(pgid, home)
                    for batch in evidence.get('measurements', ()):
                        self._retain_native(batch, pgid)
                self._charge_native(evidence, pgid)
                began = min(began, evidence['started_monotonic'])
                native.append(evidence)
                # Observer telemetry is written and closed by the census itself;
                # charge its final bytes in this observation, including takeover.
                for name in ('allocation-lsof.out','allocation-lsof.err'):
                    budget('native-diagnostics')
                    self._record(home/name,self.domain(home/name))
            self._flush()
            for domain, base, growth in self.db.execute('SELECT domain,base,growth FROM totals'):
                domains[domain]['positive_growth_bytes'] = growth + (own if domain == 'control' else 0)
            budget()
            self.db.commit()
            budget()
            work['complete'] = True
            self.last={'contract_version':CONTRACT,'execution':self.execution,'baseline':self.baseline,
                'state':'complete','started_monotonic':began,'finished_monotonic':time.monotonic(),
                'native_open_unlinked':('fully-charged' if any(row['files'] for row in native) else 'observed-none'),'domains':domains,
                'native_descriptors':native,'native_registration_count':len(registrations),
                'native_census_count':len(native),'sampling_work':work,
                'child_resource_observation':peer_state,'basis':'positive per-inode high water; directory membership and explicit writer boundaries; max(logical,reported blocks), not APFS exclusive'}
            return self.last
        except BaseException as error:
            work['error'] = {'type':type(error).__name__, 'message':str(error)}
            pending = self.db.execute('SELECT path FROM dirs WHERE scanned=0 LIMIT 1').fetchone()
            work['pending_directory'] = pending[0] if pending else None
            self.last=None
            self.db.commit()  # Preserve observed increments, including interrupted samples.
            raise
        finally:
            self.busy=False

    def _sample_membership(self, budget, began):
        """Shared filesystem-only sampler; never implies process/RSS coverage."""
        # Stat directory signatures, never all retained file members.
        for name,dev,ino,mtime,ctime in self.db.execute('SELECT path,dev,ino,mtime,ctime FROM dirs WHERE recurring=1'):
            budget('directories')
            try:
                info=Path(name).lstat()
            except FileNotFoundError:
                continue  # Qualified disposal grants no credit.
            if not stat.S_ISDIR(info.st_mode) or (info.st_dev,info.st_ino)!=(dev,ino):
                raise OSError('allocation directory replaced')
            if signature(info)!=(dev,ino,mtime,ctime):
                self.db.execute('UPDATE dirs SET scanned=0,offset=0,skipped=0 WHERE path=?',(name,))
        while row := self.db.execute('SELECT path,domain,dev,ino,mtime,ctime,offset,skipped FROM dirs WHERE recurring=1 AND scanned=0 LIMIT 1').fetchone():
            budget('directory-pages')
            self._page(row,baseline=False,deadline=began+self.freshness,
                       visit=lambda: budget('membership-entries'))
        for name,domain in self.db.execute('SELECT path,domain FROM files WHERE mutable=1 LIMIT ?', (self.max_sample_entries+1,)).fetchall():
            budget('mutable-writers')
            if not Path(name).exists():
                self.db.execute('UPDATE files SET mutable=0 WHERE path=?',(name,))
            else:
                self._record(Path(name),domain,mutable=True)

    def _tree_writers(self, path, budget):
        stack=[path]
        while stack:
            budget(); path=stack.pop()
            self._record(path,self.domain(path),mutable=False)
            if path.is_dir():
                with os.scandir(path) as entries:
                    for entry in entries:
                        budget(); child=Path(entry.path)
                        if entry.is_dir(follow_symlinks=False):
                            stack.append(child)
                        else:
                            self._record(child,self.domain(child))

    def tick(self, *, force=False):
        # Check before serialized(): wait-time resource callbacks must not
        # recursively acquire the process lock and restart its freshness timer.
        with self.observation(), self._serial:
            if self.busy or self.waiting or getattr(self, "publishing", False) or not self.baseline or (not force and time.monotonic()-self.last_tick < 0.5):
                return
            try:
                with self.serialized():
                    value=self.sample(native_observer=self.native_observer, resources=self.resources)
                    self.publish(value)
                self.last_tick=time.monotonic()
            except BaseException as error:
                self.last = None
                self.publish({'contract_version':CONTRACT,'execution':self.execution,
                    'baseline':self.baseline,'state':'unavailable',
                    'sampling_work':getattr(self,'sampling_work',None),
                    'error':{'type':type(error).__name__,'message':str(error)}})
                raise

    def publish(self, value):
        # Do not invoke the instrumented application atomic() recursively.
        self.publishing = True
        def fresh():
            if value.get('state') == 'complete':
                owned_growth(value, execution=self.execution, baseline=self.baseline,
                    now=time.monotonic(), freshness_seconds=self.freshness)
        try:
            fresh()
            path=self.observation_path
            temporary=path.with_suffix('.next')
            with temporary.open('w') as stream:
                json.dump(value,stream,sort_keys=True);stream.flush();os.fsync(stream.fileno())
            os.replace(temporary,path)
            fd=os.open(path.parent,os.O_RDONLY|os.O_DIRECTORY)
            try: os.fsync(fd)
            finally: os.close(fd)
            fresh()  # Publication and fsync never renew the measurement start.
        except BaseException:
            self.last = None
            raise
        finally:
            self.publishing = False

    @ledger_serialized
    def native_started(self, pid, home, *, pgid, intent=None):
        if intent is not None:
            key='native:command:'+intent
            raw=self.get(key)
            item=json.loads(raw) if raw is not None else {}
            if (item.get('command_state')!='intent' or item.get('home')!=str(home)
                    or pid in self.native or (item.get('guardian') is not None and pgid!=item['guardian']['pgid'])):
                raise OSError('native PID attachment requires exact pre-dispatch intent')
            item.update(pid=pid,pgid=pgid,command_state='attached')
            raw=json.dumps(item);self.put(key,raw);self.db.commit();self.native[pid]=raw
            self.tick(force=True)
            return

        registration = uuid.uuid4().hex
        guardian = self.native_guardian
        if guardian is not None and pgid != guardian['pgid']:
            raise OSError('native command left registered guardian group')
        # Completed guardian rows remain covered; numeric PID reuse must not
        # overwrite them. Ordinary native keys retain their existing contract.
        key = 'native:'+str(pid)+((':'+registration) if guardian is not None else '')
        if self.get(key) is not None:
            raise OSError('native PID already registered; explicit takeover required')
        if pid in self.native:
            raise OSError('native PID still has an active registration')
        if self.get('phase') != 'sealed':
            raise OSError('native registration requires sealed baseline')
        domain = self.domain(home)
        item = {'home':str(home),'pgid':pgid,
            'execution':self.execution,'baseline':self.baseline,
            'attempt_id':self.get('native_attempt'),'registration_id':registration}
        if guardian is not None:
            item.update(guardian=guardian, command_state='registered', pid=pid)
            census = 'native-census:'+guardian['settlement_id']
            anchor = self.get(census)
            if anchor is not None and json.loads(anchor)['guardian'] != guardian:
                raise OSError('native census anchor authority differs')
        raw = json.dumps(item)
        self.native[pid]=raw
        self.put(key,raw)
        if guardian is not None and anchor is None:
            self.put(census,json.dumps({'guardian':guardian,'home':str(home)}))
        # watch() itself may tick. Persist both scope and tree coverage before
        # any sampling/callback can interrupt registration of a spawned child.
        self.db.execute('INSERT OR IGNORE INTO state VALUES(?,?)',
            ('watch:'+str(home),json.dumps({'domain':domain,'tree':True})))
        self.db.commit()  # Registration survives interruption of its first sample.
        self.watch(home,tree=True)
        self.tick(force=True)

    @ledger_serialized
    def native_finished(self, pid, home, *, returncode=None):
        # Caller has reaped the exact owned process (including on refusal).
        local = self.native.get(pid)
        item = json.loads(local) if local is not None else {}
        guardian = item.get('guardian')
        if item.get('active_history_version') == 1:
            key='native:command:'+item['registration_id']
            if self.get(key)!=local or item['home']!=str(home) or type(returncode) is not int:
                raise OSError('native completion registration identity mismatch')
            item.update(command_state='reaped',returncode=returncode)
            self.put(key,json.dumps(item));self.db.commit();self.native.pop(pid)
            return
        key = 'native:'+str(pid)+((':'+item['registration_id']) if guardian is not None else '')
        raw = self.get(key)
        if raw is None or raw != local or item['home'] != str(home):
            raise OSError('native completion registration identity mismatch')
        if guardian is not None:
            if guardian != self.native_guardian or type(returncode) is not int:
                raise OSError('native guardian command must be reaped by its registered importer')
            item.update(command_state='reaped', returncode=returncode)
            self.put(key, json.dumps(item))
            self.db.commit()
            self.native.pop(pid)
            # No group-absence claim and no watch retirement: parent sampling
            # still covers guardian, importer and all surviving descendants.
            self.tick(force=True)
            return
        self.tick(force=True)  # Observe descendants after direct-child reap.
        native_group_absent(json.loads(raw)['pgid'])
        # Keep ownership until ALL bounded settlement/resource checks succeed.
        self.settle(home)
        self.tick(force=True)
        native_group_absent(json.loads(raw)['pgid'])
        self.native.pop(pid,None)
        self.db.execute('DELETE FROM state WHERE k=? AND v=?',(key,raw))
        self.db.commit()
        self.tick(force=True)

    @ledger_serialized
    def reconcile_native(self, takeover, *, attempt_id, guardian=None, final_check=None, settlement_context=None):
        """Settle only the exact predecessor snapshot from a fresh EX launcher.

        Fresh EX excludes inherited-descriptor owners even if a descendant has
        left its original group. Group absence and lsof are additional checks,
        neither independently supplies the takeover authority. No PID is killed.
        """
        self.lease.validate(self.repository)
        if guardian is not None and (
                takeover.get('ledger_home') != str(self.home)
                or getattr(self.lease, '_native_snapshot', None) != json.dumps(takeover, sort_keys=True)
                or guardian.get('execution') != self.execution
                or guardian.get('baseline') != self.baseline
                or guardian.get('contract_version') != 'LatticeImportGuardian/1.0'
                or not guardian.get('settlement_id')):
            raise OSError('guardian settlement requires exact fresh-EX snapshot and explicit authority')
        if (takeover['execution'] != self.execution or takeover['attempt_id'] != attempt_id
                or takeover['repository_identity'] != list(self.lease.identity)
                or not takeover['acquisition']
                or (takeover['registrations'] and takeover['baseline'] != self.baseline)):
            raise OSError('native takeover execution/baseline/attempt identity mismatch')
        expected = [tuple(row) for row in takeover['registrations']]
        def unchanged():
            actual = self.db.execute("SELECT k,v FROM state WHERE k>='native:' AND k<'native;' ORDER BY k").fetchall()
            lineage=takeover.get('command_lineage')
            if lineage is not None and self._lineage(lineage['attempt'])!=lineage:
                raise OSError('completed command lineage changed after takeover snapshot')
            if actual != expected or self.native or self.required_peer is not None:
                raise OSError('native takeover registration scope changed')
        unchanged()
        began = _OBSERVATION.get()[1]
        def budget():
            self.check()
            if time.monotonic()-began >= self.freshness:
                raise SnapshotResourceRefusal('native takeover settlement stale')
        for key,raw in expected:
            budget()
            item=json.loads(raw)
            if item.get('guardian') != guardian:
                raise OSError('native registration route/settlement authority mismatch')
            if (item.get('execution',self.execution) != self.execution
                    or item.get('baseline',self.baseline) != self.baseline):
                raise OSError('native registration belongs to another execution')
            if item.get('attempt_id') is not None and item['attempt_id'] == attempt_id:
                raise OSError('native registration belongs to current attempt; ownership retained')
            home=self.safe(item['home'])
            self.domain(home)
            if item['pgid'] is not None: native_group_absent(item['pgid'])
            for scope in item.get('scopes',[str(home)]): self.settle(scope)
        # Observe descriptors, resources and all positive increments while every
        # predecessor row still governs coverage. A failed check cannot retire it.
        self.tick(force=True)
        for key,raw in expected:
            budget()
            pgid=json.loads(raw)['pgid']
            if pgid is not None: native_group_absent(pgid)
        unchanged()
        budget()
        policy_observation = None
        if final_check is not None:
            policy_observation = final_check(self.last)  # Parent accepts the still-covered epoch.
            budget()
        accepted = time.monotonic()
        record = None
        if guardian is not None:
            from .native_settlement import retirement_record, digest, canonical
            if final_check is None:
                raise OSError('durable guardian settlement requires final policy acceptance')
            record = retirement_record(self, takeover, guardian, settlement_context, self.last, accepted, policy_observation)
            lookup = canonical(dict(acquisition=takeover['acquisition'], record_sha256=digest(record))).decode('utf-8')
        budget()
        # sample()/tick() have already committed conservative highwaters. No
        # callback may run inside this unit: a resource callback can sample and
        # commit. Roll back a partial retirement before generic close() can save it.
        try:
            self.db.execute('BEGIN IMMEDIATE')
            unchanged()
            key = 'native-reconciled:'+takeover['acquisition']
            if record is not None:
                stable = 'native-settlement:'+guardian['settlement_id']
                if self.get(stable) is not None or self.get(key) is not None:
                    raise OSError('settlement ID/acquisition already committed; use acknowledgment recovery')
                self.put(key, record.decode('utf-8'))
                self.put(stable, lookup)
            elif expected:
                self.put(key,json.dumps({'execution':self.execution,'baseline':self.baseline,
                    'attempt_id':attempt_id,'registrations':expected,'observation':self.last}))
            for key,raw in expected:
                if self.db.execute('DELETE FROM state WHERE k=? AND v=?',(key,raw)).rowcount != 1:
                    raise OSError('native retirement exact registration deletion differs')
            self.put('native_attempt',attempt_id)
            if time.monotonic()-began >= self.freshness:
                raise SnapshotResourceRefusal('native retirement transaction stale')
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise
        if guardian is not None:
            self.lease._native_snapshot = None
        else:
            self.tick(force=True)
        return record


    @ledger_serialized
    def bind_native_guardian(self, authority):
        """Explicit import or launchd route, bound to its live capture owner.

        A persisted PID is never signal or takeover authority. A new importer
        must settle predecessor rows under fresh EX before binding its route.
        """
        if authority.get('contract_version') == 'LatticeLaunchdGuardian/1.0':
            from .launchd_backup import validate_guardian
            validate_guardian(authority, self)
        elif (authority.get('contract_version') != 'LatticeImportGuardian/1.0'
                or authority.get('execution') != self.execution
                or authority.get('baseline') != self.baseline
                or not authority.get('settlement_id')
                or authority.get('importer_pid') != os.getpid()
                or authority.get('pgid') != os.getpgrp()
                or authority['pgid'] != os.getppid() or authority['pgid'] <= 1
                or authority.get('parent_pid') in (None, os.getpid(), authority['pgid'])):
            raise OSError('native guardian route/live importer identity mismatch')
        if self.db.execute("SELECT 1 FROM state WHERE k>='native:' AND k<'native;' LIMIT 1").fetchone():
            raise OSError('interrupted native registrations require explicit takeover')
        self.native_guardian = dict(authority)
        self.put('native_attempt', authority['settlement_id'])
        self.db.commit()


    def _lineage(self, attempt):
        raw = self.get('command-lineage:'+attempt)
        return json.loads(raw) if raw is not None else dict(attempt=attempt, count=0, head=None)


    @ledger_serialized
    def native_intent(self, home, *, command, scopes=()):
        """Commit named coverage BEFORE dispatch; a PID is attached afterward.

        Interrupted intents and closed commands awaiting descendant quiescence
        remain in the same bounded active set, never an unbounded pending queue.
        """
        if self.native_guardian is None:
            raise OSError('active command intent requires explicit guardian route')
        self._finish_commands()
        guardian = self.native_guardian
        attempt = guardian['settlement_id']
        anchor_key = 'native:guardian:'+attempt
        # The first command admits two active rows. Reserve both before
        # creating the persistent observer or any command-scope coverage.
        required = 1 + (self.get(anchor_key) is None)
        active = self.db.execute("SELECT count(*) FROM (SELECT 1 FROM state WHERE k>='native:' AND k<'native;' LIMIT ?)",
                                 (self.max_sample_entries,)).fetchone()[0]
        if active + required > self.max_sample_entries:
            raise SnapshotResourceRefusal('native pending completion capacity exhausted')
        if self.get('phase') != 'sealed':
            raise OSError('native intent requires sealed baseline')
        home = self.safe(home)
        members = list(dict.fromkeys(map(str,(home,*map(self.safe,scopes)))))
        for name in members:
            self.domain(name)
        if guardian is not None:
            # Dedicated observer telemetry never retires with a command home.
            key = anchor_key
            if self.get(key) is None:
                telemetry = self.safe(Path(guardian['supervision']).parent/'native-observer')
                self.domain(telemetry)
                telemetry.mkdir(mode=0o700, exist_ok=True)
                anchor = dict(home=str(telemetry),pgid=guardian['pgid'],guardian=guardian,
                    execution=self.execution,baseline=self.baseline,attempt_id=attempt,
                    command_state='guardian',registration_id=attempt)
                self.put(key,json.dumps(anchor))
                self.put('native-census:'+attempt,json.dumps(dict(guardian=guardian,home=str(telemetry))))
                self.db.execute('INSERT OR IGNORE INTO state VALUES(?,?)',
                    ('watch:'+str(telemetry),json.dumps(dict(domain=self.domain(telemetry),tree=True))))
        token = uuid.uuid4().hex
        item = dict(home=str(home),scopes=members,command=command,command_state='intent',
                    execution=self.execution,baseline=self.baseline,attempt_id=attempt,
                    registration_id=token,guardian=guardian,pid=None,
                    pgid=guardian['pgid'] if guardian else None,active_history_version=1)
        self.db.commit()  # The persistent guardian anchor precedes dispatch.
        # No callback/tick can commit half an intent.
        try:
            self.db.execute('BEGIN IMMEDIATE')
            self.put('native:command:'+token,json.dumps(item))
            self.put('command-lineage:'+attempt,json.dumps(self._lineage(attempt)))
            for name in members:
                self.db.execute('INSERT OR IGNORE INTO state VALUES(?,?)',
                    ('watch:'+name,json.dumps(dict(domain=self.domain(name),tree=True))))
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise
        return token


    @ledger_serialized
    def native_completed(self, pid, home, *, intent, handles):
        """The runner calls this only after result publication and handle close."""
        key = 'native:command:'+intent
        raw = self.get(key)
        item = json.loads(raw) if raw is not None else {}
        if (item.get('pid') != pid or item.get('home') != str(home)
                or item.get('command_state') != 'reaped'
                or len(handles) != 2 or not all(handle.closed for handle in handles)):
            raise OSError('native scope completion requires exact reap and closed output handles')
        result = Path(home)/'result.json'
        from .native_settlement import bounded_read, digest
        result_raw = bounded_read(result)
        if json.loads(result_raw)['returncode'] != item['returncode']:
            raise OSError('native late result differs from reaped outcome')
        item.update(command_state='closed',result_sha256=digest(result_raw))
        self.put(key,json.dumps(item));self.db.commit()
        self._finish_commands()


    def _closed_measurement(self, paths):
        """Independent stat oracle, bounded across the ENTIRE completion delta."""
        began = _OBSERVATION.get()[1]
        stack = list(map(Path,paths));seen=set();chain=hashlib.sha256()
        while stack:
            self.check()
            if time.monotonic()-began >= self.freshness:
                raise SnapshotResourceRefusal('closed scope settlement stale')
            if len(seen)+len(stack)>self.max_sample_entries:
                raise SnapshotResourceRefusal('closed scope settlement work bound exceeded')
            path=stack.pop()
            if path in seen: continue
            seen.add(path)
            try: info=allocation_lstat(path)
            except FileNotFoundError: continue
            self._record(path,self.domain(path),info=info)
            chain.update(json.dumps([str(path),info.st_dev,info.st_ino,birth(info),allocation(info)],
                                    separators=(',',':')).encode()+b'\n')
            if stat.S_ISDIR(info.st_mode):
                with os.scandir(path) as entries:
                    for entry in entries:
                        if len(seen)+len(stack)>=self.max_sample_entries:
                            raise SnapshotResourceRefusal('closed scope settlement work bound exceeded')
                        stack.append(path/entry.name)
        self.db.commit()  # Positive increments survive any later refusal.
        return dict(members=len(seen),sha256=chain.hexdigest())


    def _retire_membership(self, paths):
        for path in map(str,paths):
            self.db.execute('UPDATE files SET mutable=0 WHERE path=? OR (path>=? AND path<?)',
                            (path,path+'/',path+'0'))
            self.db.execute('UPDATE dirs SET recurring=0,scanned=1 WHERE path=? OR (path>=? AND path<?)',
                            (path,path+'/',path+'0'))
            self.db.execute('DELETE FROM state WHERE k=? OR (k>=? AND k<?)',
                            ('watch:'+path,'watch:'+path+'/','watch:'+path+'0'))


    def _finish_commands(self):
        rows = self.db.execute("SELECT k,v FROM state WHERE k>='native:command:' AND k<'native:command;' ORDER BY k LIMIT ?",
                               (self.max_sample_entries+1,)).fetchall()
        if len(rows)>self.max_sample_entries:
            raise SnapshotResourceRefusal('native pending completion work bound exceeded')
        closed=[(key,raw,json.loads(raw)) for key,raw in rows if json.loads(raw)['command_state']=='closed']
        if not closed: return
        self.tick(force=True)
        # A shared group can outlive the direct child. Its independent census
        # must contain only the explicit guardian/importer before ANY scope retires.
        for key,raw,item in closed:
            guardian=item['guardian']
            if guardian is not None:
                evidence=[row for row in self.last['native_descriptors'] if row['pgid']==guardian['pgid']]
                if (len(evidence)!=1 or any(row[0] not in (guardian['pgid'],guardian['importer_pid'])
                                           for row in evidence[0]['processes'])):
                    continue
            else:
                native_group_absent(item['pgid'])
            measured=self._closed_measurement(item['scopes'])
            # A fresh full observation accepts the still-covered closed delta.
            self.tick(force=True)
            if guardian is not None:
                evidence=[row for row in self.last['native_descriptors'] if row['pgid']==guardian['pgid']]
                if (len(evidence)!=1 or any(row[0] not in (guardian['pgid'],guardian['importer_pid'])
                                           for row in evidence[0]['processes'])):
                    continue
            else:
                native_group_absent(item['pgid'])
            old=self._lineage(item['attempt_id'])
            record=dict(command=item,measurement=measured,previous=old,
                        observation_started_monotonic=self.last['started_monotonic'])
            encoded=json.dumps(record,sort_keys=True,separators=(',',':'))
            lineage=dict(attempt=item['attempt_id'],count=old['count']+1,
                         head=hashlib.sha256(encoded.encode()).hexdigest())
            try:
                self.db.execute('BEGIN IMMEDIATE')
                if self.get(key)!=raw: raise OSError('closed command membership changed')
                self.db.execute('INSERT INTO command_history VALUES(?,?,?)',
                                (item['registration_id'],item['attempt_id'],encoded))
                self.put('command-lineage:'+item['attempt_id'],json.dumps(lineage))
                self._retire_membership(item['scopes'])
                self.db.execute('DELETE FROM state WHERE k=? AND v=?',(key,raw))
                if time.monotonic()-_OBSERVATION.get()[1]>=self.freshness:
                    raise SnapshotResourceRefusal('closed scope retirement stale')
                self.db.commit()
            except BaseException:
                self.db.rollback();raise


    def _retain_native(self, batch, pgid):
        from .backup_observation import descriptor_measurements
        allocations = descriptor_measurements(batch, pgid)
        with self.serialized():
            self.db.execute('SAVEPOINT native_measurement')
            try:
                self._native_processes(batch,pgid)
                self._native_births(batch['files'])
                self._charge_anonymous(allocations, 'native-temporary')
            except BaseException:
                self.db.execute('ROLLBACK TO native_measurement')
                self.db.execute('RELEASE native_measurement')
                raise
            self.db.execute('RELEASE native_measurement')
            self.db.commit()  # No failed later coverage can erase this increment.


    def _native_processes(self, batch, pgid):
        # A sampled identity is a conflict fence, never process ownership.
        for process in batch['processes']:
            key = 'observed-process:'+str(process[0])
            prior = self.get(key)
            if prior is not None and json.loads(prior) != process:
                raise OSError('native process incarnation changed across measurements')
            registration = self.get('native:'+str(process[0]))
            if registration is not None:
                registered = json.loads(registration).get('identity')
                if registered is not None and registered != process:
                    raise OSError('native registered process incarnation changed')
        count = self.db.execute("SELECT count(*) FROM state WHERE k LIKE 'observed-process:%'").fetchone()[0]
        added = sum(self.get('observed-process:'+str(p[0])) is None for p in batch['processes'])
        if count+added > 8192:
            raise OSError('native retained process identity bound exceeded')
        for process in batch['processes']:
            self.put('observed-process:'+str(process[0]), json.dumps(process))


    def _native_births(self, rows):
        from .backup_observation import descriptor_birth
        for row in rows:
            key = 'native-birth:'+json.dumps([row['dev'],row['ino'],descriptor_birth(row)])
            exact = json.dumps([row['birthtime'],row['birthtimensec'],row['generation']])
            prior = self.db.execute('SELECT v FROM state WHERE k=?',(key,)).fetchone()
            if prior is not None and prior[0] != exact:
                raise OSError('ambiguous native birth across allocation observations')
            self.db.execute('INSERT OR IGNORE INTO state VALUES(?,?)',(key,exact))


def native_group_absent(pgid):
    if type(pgid) is not int or pgid <= 1:
        raise OSError('invalid native process group identity')
    try:
        os.killpg(pgid,0)
    except ProcessLookupError:
        return
    raise OSError('native process group still alive; ownership retained')


def native_takeover_snapshot(repository, control, lease, *, execution, attempt_id, ledger_home=None):
    """Freeze a bounded registration set before launch, under NEW repository EX.

    Only the worker launcher calls this, while holding newly acquired worker
    exclusion. An inherited lease cannot mint a snapshot. No baseline traversal.
    """
    lease.validate(repository)
    if not lease.takeover:
        raise OSError('native takeover requires a newly acquired operation description')
    path=(Path(ledger_home) if ledger_home is not None else Path(control)/('allocation-'+execution))/'ledger.sqlite3'
    rows=[]; baseline=None; snapshot_bytes=0; lineage=None
    if path.exists():
        AllocationLedger.safe(path)
        began=time.monotonic()
        with closing(sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=0.1)) as db:
            db.set_progress_handler(lambda: int(time.monotonic()-began >= 6.0),1000)
            config=db.execute("SELECT v FROM state WHERE k='config'").fetchone()
            if config is None or json.loads(config[0])['execution'] != execution:
                raise OSError('native takeover ledger execution mismatch')
            found=db.execute("SELECT v FROM state WHERE k='baseline'").fetchone()
            baseline=found[0] if found else None
            attempt=db.execute("SELECT v FROM state WHERE k='native_attempt'").fetchone()
            if attempt is not None:
                completed=db.execute('SELECT v FROM state WHERE k=?',('command-lineage:'+attempt[0],)).fetchone()
                if completed is not None: lineage=json.loads(completed[0])
            for key,raw,size in db.execute("SELECT k,substr(v,1,65537),length(v) FROM state WHERE k>='native:' AND k<'native;' ORDER BY k LIMIT 8193"):
                if size > 65536 or len(rows) >= 8192 or time.monotonic()-began >= 6.0:
                    raise SnapshotResourceRefusal('native takeover snapshot exceeds bounded scope')
                snapshot_bytes += len(json.dumps((key,raw)).encode('utf-8'))
                if snapshot_bytes > 1024**2:
                    raise SnapshotResourceRefusal('native takeover snapshot byte budget exceeded')
                rows.append((key,raw))
    value={'execution':execution,'attempt_id':attempt_id,'acquisition':lease.takeover,
        'repository_identity':list(lease.identity),'baseline':baseline,'registrations':rows}
    if lineage is not None:
        value['command_lineage'] = lineage
    if ledger_home is not None:
        value['ledger_home'] = str(Path(ledger_home))
    if len(json.dumps(value).encode('utf-8')) > 1024**2:
        raise SnapshotResourceRefusal('native takeover snapshot byte budget exceeded')
    lease.takeover = None  # One prewriter snapshot per newly acquired description.
    if ledger_home is not None:
        lease._native_snapshot = json.dumps(value, sort_keys=True)
    return value


def native_unlinked(pgid, home, *, observer=None, retain=None):
    """Measure numeric FDs and mapped backing vnodes with lsof coverage.

    Success history is observer-owned; the same two preadmitted telemetry
    slots contain raw diagnostics only, never shared identity authority. Their
    existing stdout inode is flocked across both censuses, including between
    attached processes. All waiting counts against the original two seconds.
    Fileports and unmatched mappings refuse. A timed-out flight remains poisoned.
    """
    from .backup_observation import (ObservationFlight, observe_group_descriptors,
                                     descriptor_allocations, descriptor_birth,
                                     unlinked_references, DescriptorTopologyInvalidation,
                                     _descriptor_key, descriptor_measurements)
    out, err = Path(home)/'allocation-lsof.out', Path(home)/'allocation-lsof.err'
    began = time.monotonic()
    observer = _descriptor_state if observer is None else observer
    if observer.pid != os.getpid():
        raise OSError('native descriptor observer belongs to another process')
    if not observer.gate.acquire(timeout=2.0):
        raise TimeoutError('native descriptor serialization unavailable')
    flight = None
    invalidations = []
    output = None
    locked = False
    scope = (os.path.abspath(home), pgid)
    measurements = []
    def measured(files, processes, mapping_measurements=()):
        batch = dict(state='observed-open-unlinked', pgid=pgid,
                     coverage='partial-measurement', files=files, processes=processes,
                     started_monotonic=began, finished_monotonic=time.monotonic())
        # A malformed later row must refuse, but cannot erase an unrelated
        # already validated allocation from this completed flight.
        descriptor_measurements(dict(batch,files=[]),pgid)
        validated = []
        invalid = None
        for row in files:
            try:
                descriptor_measurements(dict(batch,files=[row]),pgid)
            except OSError as error:
                invalid = error
            else:
                validated.append(row)
        batch['files'] = validated
        descriptor_measurements(batch, pgid)
        for process in processes:
            old = process_pins.get(process[0])
            if old is not None and old != process:
                raise OSError('native process incarnation changed during topology retry')
            if previous is not None and str(process[0]) in previous['seen_processes'] and previous['seen_processes'][str(process[0])] != process:
                raise OSError('native process PID reused across descriptor observations')
        for row in validated:
            old = observed.get(_descriptor_key(row))
            if old is not None and old['mode'] != row['mode']:
                raise OSError('native allocation mode changed during topology retry')
        # Persist independently validated maxima even if the next census fails.
        # This callback grants no coverage, freshness, retirement or ownership.
        if retain is not None:
            retain(batch)
        measurements.append(batch)
        for process in processes:
            process_pins[process[0]] = process
        if invalid is not None:
            raise invalid
        # Only attribution tied to this validated batch may discharge a past
        # mapping reference. An FD alias cannot manufacture this evidence.
        keys = {_descriptor_key(row) for row in validated}
        pins = {tuple(process) for process in processes}
        if not isinstance(mapping_measurements, (list, tuple)) or len(mapping_measurements) > 8192:
            raise OSError('native mapping attribution unavailable/bound exceeded')
        for item in mapping_measurements:
            if (not isinstance(item, dict) or set(item) != {'process', 'allocation'}
                    or not isinstance(item['process'], list) or not isinstance(item['allocation'], list)
                    or any(type(v) is not int for v in item['process'] + item['allocation'])
                    or tuple(item['process']) not in pins or tuple(item['allocation']) not in keys):
                raise OSError('native mapping attribution lacks validated identity')
            pin, key = item['process'], item['allocation']
            reference = (pin[0], key[0], key[1])
            exact = (tuple(pin), tuple(key))
            if reference in mapping_pins and mapping_pins[reference] != exact:
                raise OSError('native mapping attribution identity changed during retry')
            mapping_pins[reference] = exact
            measured_mapping_references.add(reference)
        if len(mapping_pins) > 8192:
            raise OSError('native mapping attribution bound exceeded')
        batch['mapping_measurements'] = list(mapping_measurements)
    def remaining():
        left = 2.0-(time.monotonic()-began)
        if left <= 0:
            raise TimeoutError('native descriptor measurement exceeded two seconds')
        return left
    def census():
        output.seek(0)
        output.truncate()
        with err.open('wb') as errors:
            result = subprocess.run(['/usr/sbin/lsof','-nP','-a','-g',str(pgid),
                                     '+L1','-F','pftDik'],stdout=output,stderr=errors,
                                    timeout=remaining(),check=False)
        output.flush()
        with out.open('rb') as stream:
            raw=stream.read(1024**2+1)
        if (len(raw)>1024**2 or err.stat().st_size or result.returncode not in (0,1)
                or (result.returncode == 1 and raw)):
            raise OSError('native reference census unavailable')
        return unlinked_references(raw),raw.decode('ascii')
    try:
        if pgid in observer.flights:
            raise OSError('native descriptor observation previously timed out')
        # Keep the inode stable: truncation happens only while this description
        # holds flock, never by replacing the path another observer has locked.
        output = out.open('a+b')
        while True:
            remaining()
            try:
                fcntl.flock(output, fcntl.LOCK_EX | fcntl.LOCK_NB)
                locked = True
                break
            except BlockingIOError:
                time.sleep(min(0.01, remaining()))
        previous = json.loads(observer.history[scope]) if scope in observer.history else None
        invalidations, observed, process_pins = [], {}, {}
        observed_references = set()
        observed_mapping_references = set()
        measured_mapping_references = set()
        mapping_pins = {}
        pending_members = set()
        # Eight completed rounds bound work/diagnostics even under a fast fake
        # or kernel clock. The original two-second deadline is always tighter
        # when calls consume time; no round renews it.
        for round_number in range(1, 9):
            remaining()
            first, second = set(), set()
            try:
                first,raw_first=census()
                flight=ObservationFlight(lambda: observe_group_descriptors(pgid, expected_pids=pending_members | {row[0] for row in first},
                    mapping_pids={row[0] for row in first if row[1] == 'mapping'}))
                observer.flights[pgid]=flight
                flight.start(time.monotonic())
                if not flight.pending['ready'].wait(remaining()):
                    flight.close()
                    raise TimeoutError('native descriptor observation unavailable after two seconds')
                _,value=flight.take()
                if 'topology_invalidation' in value:
                    raise value['topology_invalidation']
                if value.get('errors'):
                    partial = value.get('partial_measurement')
                    if partial is not None:
                        measured(partial['files'],partial['processes'],partial.get('mapping_measurements', ()))
                    diagnostic = value.get('observation_error')
                    failure = OSError(None if diagnostic is None else diagnostic['errno'],
                        'native descriptor observation failed: '+repr(value['errors']))
                    failure.observation_error = diagnostic
                    raise failure
                measured(value['files'], value['processes'], value.get('mapping_measurements', ()))
                second,raw_second=census()
                holders=value.get('holders')
                mapped_holders=value.get('mapped_holders')
                if not isinstance(mapped_holders, list):
                    raise OSError('native mapped reference holders unavailable')
                measured_mapping_references.update((row[0], row[2], row[3]) for row in mapped_holders)
                holders = [*holders, *mapped_holders] if isinstance(holders, list) else holders
                if not isinstance(holders,list):
                    raise OSError('native reference holders unavailable')
                if first != second or second != {tuple(row) for row in holders}:
                    raise DescriptorTopologyInvalidation('native reference coverage changed/unmeasured',
                        diagnostic=dict(before=sorted(first, key=repr), after=sorted(second, key=repr), holders=holders),
                        files=value['files'], processes=value['processes'])
                break
            except DescriptorTopologyInvalidation as error:
                # Numeric references without measurements are sampled unknowns.
                # Fresh complete current coverage is still required below.
                # Carry unresolved members even when the next lsof census is empty.
                # Group absence alone cannot establish exit after a raced read.
                pending_members.update(error.diagnostic.get('census_members', ()))
                pending_members.update(process[0] for process in error.processes)
                pending_members.update(row[0] for row in first | second)
                if len(pending_members) > 4096:
                    raise OSError('native pending census member bound exceeded')
                observed_references.update((row[2],row[3]) for row in first | second)
                observed_mapping_references.update((row[0],row[2],row[3]) for row in first | second if row[1] == 'mapping')
                invalidations.append(dict(round=round_number, elapsed_seconds=time.monotonic()-began,
                                          reason=str(error), topology=error.diagnostic,
                                          pending_members=sorted(pending_members)))
                # Partial validation and durable charging are separate from
                # accepting a round. No invalidation advances success history.
                measured(error.files, error.processes, error.mapping_measurements)
                for row in error.files:
                    key=_descriptor_key(row)
                    old=observed.get(key)
                    observed[key]=dict(row,
                        logical_bytes=max(row['logical_bytes'],0 if old is None else old['logical_bytes']),
                        allocated_bytes=max(row['allocated_bytes'],0 if old is None else old['allocated_bytes']))
                for process in error.processes:
                    key=process[0]
                    if key in process_pins and process_pins[key] != process:
                        raise OSError('native process incarnation changed during topology retry')
                    process_pins[key]=process
                if len(observed)>8192 or len(process_pins)>4096:
                    raise OSError('native invalidation retention bound exceeded')
                # Retain bounded invalidation diagnostics even if later censuses
                # overwrite their raw telemetry or the eventual reading refuses.
                with err.open('a') as stream:
                    stream.write('topology-invalidation: '+json.dumps(invalidations[-1],sort_keys=True)+'\n')
                if round_number == 8:
                    raise TimeoutError('native topology invalidation persisted for eight complete rounds') from error
                remaining()
        # Retained measurements stay outside files/holders: they are history,
        # never a claim that a departed allocation was measured again.
        value['measurements'] = measurements
        value['unmeasured_transients'] = [list(key) for key in sorted(
            observed_references - {(row['dev'],row['ino']) for batch in measurements for row in batch['files']})]
        if observed_mapping_references - measured_mapping_references:
            raise OSError('disappeared native mapping has no backing allocation measurement')
        for process in value['processes']:
            if process[0] in process_pins and process_pins[process[0]] != process:
                raise OSError('native process incarnation changed during topology retry')
        value['topology_invalidations']=invalidations
        value.update(coverage='complete',reference_coverage='lsof-unlinked-cross-check',
                     lsof_before=raw_first,lsof_after=raw_second,
                     started_monotonic=began,finished_monotonic=time.monotonic())
        descriptor_allocations(value,pgid)
        pins={} if previous is None else dict(previous['seen_processes'])
        births={} if previous is None else dict(previous['seen_births'])
        for process in [*process_pins.values(), *value['processes']]:
            key=str(process[0])
            if key in pins and pins[key] != process:
                raise OSError('native process PID reused across descriptor observations')
            pins[key]=process
        for row in [row for batch in measurements for row in batch['files']]:
            key=json.dumps([row['dev'],row['ino'],descriptor_birth(row)])
            exact=[row['birthtime'],row['birthtimensec'],row['generation']]
            if key in births and births[key] != exact:
                raise OSError('ambiguous native inode birth across observations')
            births[key]=exact
        if len(pins)>8192 or len(births)>8192:
            raise OSError('native descriptor retained identity bound exceeded')
        value.update(seen_processes=pins,seen_births=births)
        encoded=json.dumps(value,sort_keys=True)
        if len(encoded.encode())>1024**2:
            raise OSError('native descriptor evidence byte budget exceeded')
        # Bound all retained homes in this observer, not just the newest one.
        retained = sum(len(raw.encode()) for k,raw in observer.history.items() if k != scope)
        if retained + len(encoded.encode()) > 1024**2:
            raise OSError('native descriptor observer history byte budget exceeded')
        remaining()
        observer.history[scope] = encoded
        return value
    except BaseException as error:
        # A failed census cannot mutate any successful identity snapshot.
        # Carry bounded completed rounds to the caller's immutable failure
        # record: subsequent cleanup legitimately reuses raw telemetry slots.
        error.topology_invalidations = list(invalidations)
        # Write only while holding the diagnostic lock; contention must not
        # append errors into a different observer's active raw census.
        if locked:
            with err.open('a') as stream:
                stream.write(type(error).__name__+': '+str(error)+'\n')
                diagnostic = getattr(error, 'observation_error', None)
                if diagnostic is not None:
                    stream.write('observation-error: '+json.dumps(diagnostic,sort_keys=True)+'\n')
                if invalidations:
                    stream.write('completed-topology-invalidations: '+json.dumps(invalidations,sort_keys=True)+'\n')
        raise
    finally:
        if flight is not None:
            pending=flight.pending
            if pending is not None and not pending['ready'].is_set():
                flight.close()
            if not flight.closed:
                observer.flights.pop(pgid,None)
        if output is not None:
            output.close()  # Releases flock, including on cancellation/failure.
        observer.gate.release()



@contextmanager
def observed_operation(repository, control, lease, *, execution, resources,
                       outputs=(), min_free_bytes=0, growth_bytes=None, check=lambda: None,
                       native_takeover=None, attempt_id=None, native_guardian=None,
                       control_writers=(), baseline_progress=None, writer_coverage=False, recurring_setup=None, member_setup=None,
                       installed_setup=None, inventory_setup=None):
    """Fence the pre-write baseline and observe the entire ordinary operation.

    Only repository/control and declared operator outputs are owned. The source
    and recovery kit are read-only. No inventory page releases repository EX.
    Retries reuse a sealed baseline and its positive high-water increments.
    """
    repository, control = Path(repository), Path(control)
    lease.validate(repository)
    roots = {repository:'native-repository', control:'control'}
    for path in map(Path, outputs):
        if not any(path.is_relative_to(root) for root in roots):
            if any(root.is_relative_to(path) for root in roots):
                raise OSError('operator output overlaps repository/control')
            roots[path] = 'control'
    home = control/('allocation-'+execution)
    last_floor = [0.0]
    def bounded_check():
        check()
        resources.poll()
        now = time.monotonic()
        if now-last_floor[0] >= 0.5:
            last_floor[0] = now
            if shutil.disk_usage(control).free < min_free_bytes:
                raise SnapshotResourceRefusal('allocation baseline operating reserve breached')
    entry_stack = ExitStack()
    try:
        inventory_entry = entry_stack.enter_context(inventory_setup(repository, control, lease,
            execution, resources, outputs, bounded_check)) if inventory_setup is not None else None
        ledger = AllocationLedger(home, roots=roots, excluded=(home,), execution=execution,
            lease=lease, repository=repository, check=bounded_check, volatile_roots=outputs)
    except BaseException:
        entry_stack.close()
        raise
    installed = ExitStack()
    def publish_baseline(checkpoint):
        try:
            baseline_progress(checkpoint, ledger.note_startup_output)
        finally:
            ledger.charge_startup_outputs()
    try:
        ledger.bind_resources(resources)
        if inventory_entry is not None:
            inventory_entry.attach(ledger)
        with resources.activate():
            ledger.startup_check(growth_bytes)
            while not ledger.inventory_step(progress=publish_baseline if baseline_progress is not None else None):
                ledger.startup_check(growth_bytes)
                resources.poll(force=True)
            ledger.startup_check(growth_bytes)
            # Install the actual worker adapter before ANY post-seal sample,
            # including coverage-SQLite startup. Its context outlives yield and
            # final tick; the original fallback stays unchanged.
            if installed_setup is not None:
                installed.enter_context(installed_setup(ledger))
            if inventory_entry is not None:
                while not inventory_entry.promote_step():
                    ledger.startup_check(growth_bytes)
                    resources.poll(force=True)
                    if baseline_progress is not None:
                        with ledger.serialized():
                            checkpoint=ledger._baseline_checkpoint('inventory-promotion',
                                {'generation':inventory_entry.number,'path':ledger.get('inventory-export-cursor')})
                        publish_baseline(checkpoint)
            if recurring_setup is not None:
                # Installed adapter owns pre-open family accounting and route
                # qualification. No partial adoption may admit a sample.
                ledger.recurring_retirement = recurring_setup(ledger)
            if member_setup is not None:
                ledger.member_accounting = member_setup(ledger)
            ledger.native_observer = native_unlinked
            ledger.control_trees = tuple(map(Path, outputs))
            if native_takeover is not None:
                ledger.reconcile_native(native_takeover,attempt_id=attempt_id)
            if native_guardian is not None:
                ledger.bind_native_guardian(native_guardian)
            coverage = nullcontext()
            if writer_coverage:
                from .allocation_coverage import observed_writers
                coverage = observed_writers(repository, control, lease,
                    execution=execution, attempt_id=attempt_id, outputs=outputs,
                    resources=resources, observer=ledger, check=bounded_check)
            with coverage:
                if writer_coverage:
                    # Coverage startup allocates after baseline sealing. Charge
                    # it and enforce the original growth bound before payload.
                    ledger.tick(force=True)
                    ledger.startup_check(growth_bytes)
                ledger.put('writers_active','yes');ledger.db.commit()
                with ledger.activate():
                    # Operator logs/status may grow in place, without directory
                    # membership changing. Explicit output roots are small controls.
                    for path in map(Path, outputs):
                        ledger.watch(path, tree=True)
                    for path in map(Path, control_writers):
                        ledger.watch(path)
                    ledger.tick(force=True)
                    yield ledger
                    ledger.tick(force=True)
    finally:
        try:
            installed.close()
        finally:
            try:
                entry_stack.close()
            finally:
                ledger.close()
