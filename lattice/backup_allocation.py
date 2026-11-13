"""Ownership-bound allocation ledger; metadata only, never payload contents.

Inventory runs before writers under repository exclusion. Directory cursors
checkpoint each bounded page. Sampling visits directory signatures, changed
membership and explicit mutable writers; unchanged retained files are not walked.
The native backend is append-only Restic (no prune/unlock/repair). Existing
native objects are immutable; in-place application writers must register.
"""
from contextlib import closing, contextmanager
from contextvars import ContextVar
import hashlib
import json
import math
import os
from pathlib import Path
import sqlite3
import stat
import time
import subprocess
import uuid
import shutil
import fcntl
import threading
from functools import wraps

from .backup_attribution import CONTRACT, DOMAINS, owned_growth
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


def birth(info):
    return str(getattr(info, 'st_birthtime_ns', getattr(info, 'st_birthtime', 'unknown')))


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
                 max_sample_entries=8192):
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
        self.native_observer = None
        self.resources = None
        self.observation_path = self.home / "observation.json"
        self.last_tick = 0.0
        self.busy = False
        self.last = None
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
        with self.serialized():
            self._initialize(execution, excluded)

    def _initialize(self, execution, excluded):
        self.db = sqlite3.connect(self.home/'ledger.sqlite3')
        self._registered = None
        self._primary_resources = None
        self.db.executescript('''PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL;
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
                info = path.lstat()
            except FileNotFoundError:
                return
        if not (stat.S_ISREG(info.st_mode) or stat.S_ISDIR(info.st_mode)):
            raise OSError('special/redirected allocation member: '+str(path))
        if info.st_dev != Path(next(p for p in self.roots if path.is_relative_to(p))).stat().st_dev:
            raise OSError('allocation crossed volume')
        amount = allocation(info)
        if baseline and any(path.is_relative_to(p) for p in self.volatile_roots):
            baseline = False  # Live operator logs never become retained credit.
        row = self.db.execute('SELECT dev,ino,birth,base,mutable FROM files WHERE path=?', (str(path),)).fetchone()
        same = row is not None and tuple(row[:3]) == (info.st_dev, info.st_ino, birth(info))
        base = row[3] if same else amount if baseline else 0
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
            self.db.execute('INSERT OR IGNORE INTO dirs(path,domain,dev,ino,mtime,ctime) VALUES(?,?,?,?,?,?)',
                (str(path),domain,*signature(info)))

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
                    if not any(target.is_relative_to(p) for p in self.excluded):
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
        return growth

    @ledger_serialized
    def inventory_step(self, seconds=0.25):
        self.lease.validate(self.repository)
        if self.get('phase') == 'sealed':
            return True
        deadline = time.monotonic()+seconds
        while time.monotonic() < deadline:
            row = self.db.execute('SELECT path,domain,dev,ino,mtime,ctime,offset,skipped FROM dirs WHERE scanned=0 LIMIT 1').fetchone()
            if row is None:
                # Hash in independently checkpointed bounded pages. A parent
                # loss cannot force a complete million-row digest replay.
                cursor=self.get('hash_cursor') or ''
                chain=self.get('hash_chain') or hashlib.sha256(self.get('config').encode()).hexdigest()
                rows=self.db.execute('SELECT path,domain,dev,ino,birth,base FROM files WHERE path>? ORDER BY path LIMIT 256',(cursor,)).fetchall()
                for item in rows:
                    self.check()
                    chain=hashlib.sha256(bytes.fromhex(chain)+json.dumps(item,separators=(',',':')).encode()+b'\n').hexdigest()
                    cursor=item[0]
                self.put('hash_cursor',cursor);self.put('hash_chain',chain)
                self.db.commit()
                if rows:
                    continue
                # Recheck all enumerated directory fences before enabling any
                # writer. The operation lease is held across every page.
                for name,dev,ino,mtime,ctime in self.db.execute('SELECT path,dev,ino,mtime,ctime FROM dirs'):
                    self.check()
                    if any(Path(name).is_relative_to(p) for p in self.volatile_roots):
                        continue
                    if signature(self.safe(name).stat()) != (dev,ino,mtime,ctime):
                        raise OSError('pre-write baseline fence changed; preserve incomplete inventory')
                self.baseline=chain
                self.put('baseline',self.baseline);self.put('phase','sealed')
                self.db.commit()
                return True
            self._page(row,baseline=True,deadline=deadline)
            self.db.commit()
        return False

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
        info = path.lstat() if path.exists() else None
        self._queue(('watch', path, domain, info, tree))

    @ledger_serialized
    def settle(self, path):
        path = Path(path)
        domain = self.domain(path)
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
                info = member.lstat()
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
        for row in evidence['files']:
            key = 'native-birth:'+json.dumps([row['dev'],row['ino'],descriptor_birth(row)])
            exact = json.dumps([row['birthtime'],row['birthtimensec'],row['generation']])
            prior = self.db.execute('SELECT v FROM state WHERE k=?',(key,)).fetchone()
            if prior is not None and prior[0] != exact:
                raise OSError('ambiguous native birth across allocation observations')
            self.db.execute('INSERT OR IGNORE INTO state VALUES(?,?)',(key,exact))
        self._charge_anonymous(allocations, 'native-temporary')

    def _charge_anonymous(self, allocations, default_domain='metadata'):
        for identity, amount in allocations.items():
            dev, ino, born = identity
            old = self.db.execute('SELECT domain,amount FROM growth WHERE dev=? AND ino=? AND birth=?', identity).fetchone()
            named = self.db.execute('SELECT domain,base FROM files WHERE dev=? AND ino=? AND birth=? LIMIT 1', identity).fetchone()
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
            budget('pending-writers',len(self.pending)+len(self.pending_anonymous))
            self._flush()
            config=json.loads(self.get('config'))
            for root,anchor in config['anchors'].items():
                budget('roots')
                info=self.safe(root).stat()
                if [info.st_dev,info.st_ino] != anchor:
                    raise OSError('allocation ownership root replaced')
            # Indexed ranges avoid scanning unrelated durable state/history.
            registrations = [(key,json.loads(raw)) for key,raw in self.db.execute(
                "SELECT k,v FROM state WHERE k>='native:' AND k<'native;' ORDER BY k LIMIT ?",
                (self.max_sample_entries+1,))]
            budget('native-registrations',len(registrations))
            native_homes = {Path(item['home']) for key,item in registrations}
            for key,raw in self.db.execute(
                    "SELECT k,v FROM state WHERE k>='watch:' AND k<'watch;' ORDER BY k LIMIT ?",
                    (self.max_sample_entries+1,)).fetchall():
                budget('watches')
                path=Path(key[6:]); item=json.loads(raw)
                self._record(path,item['domain'],mutable=not item['tree'])
                if item['tree'] and path.exists():
                    self._tree_writers(path,lambda: budget('tree-members'))
            # A legacy unresolved registration remains authoritative even when
            # ordinary payload/resource settlement has removed its watch.
            for path in native_homes:
                budget('native-scopes')
                self._tree_writers(path,lambda: budget('native-scope-members'))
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
            for name,domain in self.db.execute('SELECT path,domain FROM files WHERE mutable=1 LIMIT ?',
                                              (self.max_sample_entries+1,)).fetchall():
                budget('mutable-writers')
                if not Path(name).exists():
                    self.db.execute('UPDATE files SET mutable=0 WHERE path=?',(name,))
                else:
                    self._record(Path(name),domain,mutable=True)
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
                budget('resource-paths',len(job.paths))
                job.sample()
                resource_start = getattr(job,'observed_start',resource_began)
                if (type(resource_start) not in (int,float) or not math.isfinite(resource_start)
                        or not 0 <= resource_start <= time.monotonic()):
                    raise OSError('registered resource observation start unavailable/stale')
                began = min(began,resource_began,resource_start)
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
            self.put(key, json.dumps({'started_monotonic':began,'sampled_monotonic':time.monotonic()}))
            peer_state = 'not-required'
            if self.required_peer is not None:
                pid, launched = self.required_peer
                raw = self.get('resources:'+str(pid))
                peer_state = 'initializing' if raw is None else 'observed'
                peer = None if raw is None else json.loads(raw)
                since = launched if peer is None else peer.get('started_monotonic')
                finished = since if peer is None else peer.get('sampled_monotonic')
                if (any(type(v) not in (int,float) or not math.isfinite(v) for v in (since,finished))
                        or not 0 <= since <= finished <= time.monotonic()
                        or time.monotonic()-since >= self.freshness):
                    raise OSError('capture child resource accounting stale/unavailable')
                began = min(began,since)
            # Registered writers may have updated the persisted high-water rows.
            for domain,base,growth in self.db.execute('SELECT domain,base,growth FROM totals'):
                domains[domain]['positive_growth_bytes'] = growth + (own if domain == 'control' else 0)
            native=[]
            # State is shared under ledger.lock. Parent queries actual native
            # groups independently, including while the child waits in Restic.
            for key,item in registrations:
                pid,home,pgid = int(key[7:]),Path(item['home']),item['pgid']
                if native_observer is None:
                    raise OSError('native open-unlinked observer unavailable')
                budget('native-censuses')
                evidence=native_observer(pgid,home)
                self._charge_native(evidence, pgid)
                began = min(began,evidence['started_monotonic'])
                native.append(evidence)
                # The descriptor observer writes diagnostics after named-tree
                # discovery. Charge those closed writes in this same sample.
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
                'native_descriptors':native,'sampling_work':work,'child_resource_observation':peer_state,'basis':'positive per-inode high water; directory membership and explicit writer boundaries; max(logical,reported blocks), not APFS exclusive'}
            return self.last
        except BaseException as error:
            work['error'] = {'type':type(error).__name__,'message':str(error)}
            pending = self.db.execute('SELECT path FROM dirs WHERE recurring=1 AND scanned=0 LIMIT 1').fetchone()
            work['pending_directory'] = pending[0] if pending else None
            self.last=None
            self.db.commit()  # Preserve observed increments, including interrupted samples.
            raise
        finally:
            self.busy=False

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
    def native_started(self, pid, home, *, pgid):
        key = 'native:'+str(pid)
        if self.get(key) is not None:
            raise OSError('native PID already registered; explicit takeover required')
        self.watch(home,tree=True)
        raw = json.dumps({'home':str(home),'pgid':pgid,
            'execution':self.execution,'baseline':self.baseline,
            'attempt_id':self.get('native_attempt'),'registration_id':uuid.uuid4().hex})
        self.native[pid]=raw
        self.put(key,raw)
        self.tick(force=True)

    @ledger_serialized
    def native_finished(self, pid, home):
        # Caller has reaped the exact owned process (including on refusal).
        key = 'native:'+str(pid)
        raw = self.get(key)
        if raw is None or raw != self.native.get(pid) or json.loads(raw)['home'] != str(home):
            raise OSError('native completion registration identity mismatch')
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
    def reconcile_native(self, takeover, *, attempt_id):
        """Settle only the exact predecessor snapshot from a fresh EX launcher.

        Fresh EX excludes inherited-descriptor owners even if a descendant has
        left its original group. Group absence and lsof are additional checks,
        neither independently supplies the takeover authority. No PID is killed.
        """
        self.lease.validate(self.repository)
        if (takeover['execution'] != self.execution or takeover['attempt_id'] != attempt_id
                or takeover['repository_identity'] != list(self.lease.identity)
                or not takeover['acquisition']
                or (takeover['registrations'] and takeover['baseline'] != self.baseline)):
            raise OSError('native takeover execution/baseline/attempt identity mismatch')
        expected = [tuple(row) for row in takeover['registrations']]
        def unchanged():
            actual = self.db.execute("SELECT k,v FROM state WHERE k LIKE 'native:%' ORDER BY k").fetchall()
            if actual != expected or self.native or self.required_peer is not None:
                raise OSError('native takeover registration scope changed')
        unchanged()
        began = time.monotonic()
        def budget():
            self.check()
            if time.monotonic()-began >= self.freshness:
                raise SnapshotResourceRefusal('native takeover settlement stale')
        for key,raw in expected:
            budget()
            item=json.loads(raw)
            if (item.get('execution',self.execution) != self.execution
                    or item.get('baseline',self.baseline) != self.baseline):
                raise OSError('native registration belongs to another execution')
            if item.get('attempt_id') is not None and item['attempt_id'] == attempt_id:
                raise OSError('native registration belongs to current attempt; ownership retained')
            home=self.safe(item['home'])
            self.domain(home)
            native_group_absent(item['pgid'])
            self.settle(home)
        # Observe descriptors, resources and all positive increments while every
        # predecessor row still governs coverage. A failed check cannot retire it.
        self.tick(force=True)
        for key,raw in expected:
            budget()
            native_group_absent(json.loads(raw)['pgid'])
        unchanged()
        budget()
        if expected:
            self.put('native-reconciled:'+takeover['acquisition'],json.dumps({
                'execution':self.execution,'baseline':self.baseline,'attempt_id':attempt_id,
                'registrations':expected,'observation':self.last}))
        for key,raw in expected:
            self.db.execute('DELETE FROM state WHERE k=? AND v=?',(key,raw))
        self.put('native_attempt',attempt_id)
        self.db.commit()
        self.tick(force=True)


def native_group_absent(pgid):
    if type(pgid) is not int or pgid <= 1:
        raise OSError('invalid native process group identity')
    try:
        os.killpg(pgid,0)
    except ProcessLookupError:
        return
    raise OSError('native process group still alive; ownership retained')


def native_takeover_snapshot(repository, control, lease, *, execution, attempt_id):
    """Freeze a bounded registration set before launch, under NEW repository EX.

    Only the worker launcher calls this, while holding newly acquired worker
    exclusion. An inherited lease cannot mint a snapshot. No baseline traversal.
    """
    lease.validate(repository)
    if not lease.takeover:
        raise OSError('native takeover requires a newly acquired operation description')
    path=Path(control)/('allocation-'+execution)/'ledger.sqlite3'
    rows=[]; baseline=None; snapshot_bytes=0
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
            for key,raw,size in db.execute("SELECT k,substr(v,1,65537),length(v) FROM state WHERE k LIKE 'native:%' ORDER BY k LIMIT 8193"):
                if size > 65536 or len(rows) >= 8192 or time.monotonic()-began >= 6.0:
                    raise SnapshotResourceRefusal('native takeover snapshot exceeds bounded scope')
                snapshot_bytes += len(json.dumps((key,raw)).encode('utf-8'))
                if snapshot_bytes > 1024**2:
                    raise SnapshotResourceRefusal('native takeover snapshot byte budget exceeded')
                rows.append((key,raw))
    value={'execution':execution,'attempt_id':attempt_id,'acquisition':lease.takeover,
        'repository_identity':list(lease.identity),'baseline':baseline,'registrations':rows}
    if len(json.dumps(value).encode('utf-8')) > 1024**2:
        raise SnapshotResourceRefusal('native takeover snapshot byte budget exceeded')
    lease.takeover = None  # One prewriter snapshot per newly acquired description.
    return value


def native_unlinked(pgid, home, *, observer=None):
    """Measure supported numeric FDs while retaining lsof's broader refusal.

    Success history is observer-owned; the same two preadmitted telemetry
    slots contain raw diagnostics only, never shared identity authority. Their
    existing stdout inode is flocked across both censuses, including between
    attached processes. All waiting counts against the original two seconds.
    Fileports/mappings still refuse. A timed-out flight remains poisoned.
    """
    from .backup_observation import (ObservationFlight, observe_group_descriptors,
                                     descriptor_allocations, descriptor_birth,
                                     unlinked_references)
    out, err = Path(home)/'allocation-lsof.out', Path(home)/'allocation-lsof.err'
    began = time.monotonic()
    observer = _descriptor_state if observer is None else observer
    if observer.pid != os.getpid():
        raise OSError('native descriptor observer belongs to another process')
    if not observer.gate.acquire(timeout=2.0):
        raise TimeoutError('native descriptor serialization unavailable')
    flight = None
    output = None
    locked = False
    scope = (os.path.abspath(home), pgid)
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
        first,raw_first=census()
        flight=ObservationFlight(lambda: observe_group_descriptors(pgid))
        observer.flights[pgid]=flight
        flight.start(time.monotonic())
        if not flight.pending['ready'].wait(remaining()):
            flight.close()
            raise TimeoutError('native descriptor observation unavailable after two seconds')
        _,value=flight.take()
        if value.get('errors'):
            raise OSError('native descriptor observation failed: '+repr(value['errors']))
        second,raw_second=census()
        holders=value.get('holders')
        if not isinstance(holders,list) or first != second or second != {tuple(row) for row in holders}:
            raise OSError('native reference coverage changed/unmeasured')
        value.update(coverage='complete',reference_coverage='lsof-unlinked-cross-check',
                     lsof_before=raw_first,lsof_after=raw_second,
                     started_monotonic=began,finished_monotonic=time.monotonic())
        descriptor_allocations(value,pgid)
        pins={} if previous is None else dict(previous['seen_processes'])
        births={} if previous is None else dict(previous['seen_births'])
        for process in value['processes']:
            key=str(process[0])
            if key in pins and pins[key] != process:
                raise OSError('native process PID reused across descriptor observations')
            pins[key]=process
        for row in value['files']:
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
        # Write only while holding the diagnostic lock; contention must not
        # append errors into a different observer's active raw census.
        if locked:
            with err.open('a') as stream:
                stream.write(type(error).__name__+': '+str(error)+'\n')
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
                       native_takeover=None, attempt_id=None):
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
    ledger = AllocationLedger(home, roots=roots, excluded=(home,), execution=execution,
        lease=lease, repository=repository, check=bounded_check, volatile_roots=outputs)
    try:
        ledger.bind_resources(resources)
        with resources.activate():
            ledger.startup_check(growth_bytes)
            while not ledger.inventory_step():
                ledger.startup_check(growth_bytes)
                resources.poll(force=True)
            ledger.startup_check(growth_bytes)
            ledger.native_observer = native_unlinked
            ledger.control_trees = tuple(map(Path, outputs))
            if native_takeover is not None:
                ledger.reconcile_native(native_takeover,attempt_id=attempt_id)
            ledger.put('writers_active','yes');ledger.db.commit()
            with ledger.activate():
                # Operator logs/status may grow in place, without directory
                # membership changing. Explicit output roots are small controls.
                for path in map(Path, outputs):
                    ledger.watch(path, tree=True)
                ledger.tick(force=True)
                yield ledger
                ledger.tick(force=True)
    finally:
        ledger.close()
