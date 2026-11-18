"""Private shared catalog adapter; stock population-dependent sampling is unused.

AllocationLedger supplies execution/root binding and bounded process serialization.
Its positive-growth ledger remains distinct from rehearsal total-owned accounting.
Only the admitting parent can promote filesystem-verified immutable deltas.
"""
from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import stat
import threading
import time

from .ledger23 import AllocationLedger
from .accounting22 import identity, charge, AllocationMonitor, FRESHNESS, MAX_ENTRIES
from .boundary20 import require, plain
from .group_observation17 import bsd_info, identity as process_identity


class WriterSnapshotChanged(RuntimeError):
    """A committed registration invalidated an optimistic measurement."""


class SharedCatalog(AllocationLedger):
    @contextmanager
    def serialized(self):
        began = time.monotonic()
        acquired = self._serial.acquire(timeout=FRESHNESS)
        require(acquired,'thread catalog serialization unavailable/stale')
        try:
            with super().serialized():
                self.status.update(lock_wait=time.monotonic()-began,lock_owner_thread=threading.get_ident())
                try:
                    yield
                except BaseException:
                    # A rejected multi-row delta cannot leak partial promotion
                    # into a later registration's commit on this thread.
                    db = getattr(self._connections,'db',None)
                    if self._depth == 1 and db is not None: db.rollback()
                    raise
        finally:
            self._serial.release()

    @property
    def db(self):
        db = getattr(self._connections, 'db', None)
        if db is None:
            db = sqlite3.connect(self.home/'ledger.sqlite3', timeout=1)
            db.execute('PRAGMA synchronous=FULL')
            db.execute('PRAGMA fullfsync=ON')
            self._connections.db = db
        return db

    @db.setter
    def db(self, value):
        self._connections.db = value

    def __init__(self, home, *, root, index, execution, lease, owner=None, baseline=None, binding=None, lock_roots=(), growth_budget=None):
        self._connections = threading.local()
        self.root, self.index = plain(root), plain(index)
        self.owner = os.getpid() if baseline is not None else owner
        self.status = dict(phase='attach', cursor=None, units=0, lock_wait=0)
        self.admitted = True
        self.reconciled_generation = None
        self.reconcile_hook = lambda: None
        self.lock_roots = tuple(map(plain, lock_roots))
        require(len(self.lock_roots) <= 1, 'one exact recovery lock root supported')
        for path in self.lock_roots:
            require(path.name == 'locks' and path.is_dir() and path.stat().st_dev == self.root.stat().st_dev,
                    'recovery lock root must exist on reservation volume')
        super().__init__(home, roots={self.root:'control', **{p:'native-repository' for p in self.lock_roots}}, execution=execution,
                         lease=lease, repository=self.root, excluded=(home,))
        with self.serialized():
            self.db.executescript('''
                CREATE TABLE IF NOT EXISTS sa_members(path TEXT PRIMARY KEY,token TEXT,amount INTEGER);
                CREATE TABLE IF NOT EXISTS sa_inodes(dev INTEGER,ino INTEGER,token TEXT,amount INTEGER,PRIMARY KEY(dev,ino));
                CREATE TABLE IF NOT EXISTS sa_writers(path TEXT PRIMARY KEY,phase TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS sa_deltas(offset INTEGER PRIMARY KEY,length INTEGER,sha TEXT,paths TEXT);
            ''')
            found = self.get('sa:binding')
            if found is None:
                require(baseline is not None and baseline.admitted, 'parent-admitted baseline required')
                require(baseline.root == self.root and baseline.index == self.index, 'baseline ownership differs')
                for path, row in baseline.members.items():
                    self.db.execute('INSERT INTO sa_members VALUES(?,?,?)',
                                    (str(path), json.dumps(row['token']), row['bytes']))
                    self.db.execute('INSERT OR IGNORE INTO sa_inodes VALUES(?,?,?,?)',
                                    (*row['token'][:2],json.dumps(row['token']),row['bytes']))
                for path in baseline.mutable:
                    self.db.execute('INSERT INTO sa_writers VALUES(?,?)', (str(path), 'active'))
                require(baseline.retained_inodes is not None, 'frozen inode baseline required')
                for key, amount in baseline.retained_inodes.items():
                    self.db.execute('INSERT OR IGNORE INTO inode_bases VALUES(?,?,?,?)', (*key, amount))
                self.put('sa:growth_budget', json.dumps(growth_budget))
                self.put('sa:total', str(baseline.immutable_bytes))
                self.put('sa:generation', '0')
                self.put('sa:owner', str(self.owner))
                self.put('sa:index', str(self.index))
                self.put('sa:binding', hashlib.sha256((self.get('config')+str(self.index)+str(self.owner)).encode()).hexdigest())
                self.put('phase', 'sealed')
            else:
                require(baseline is None and owner == int(self.get('sa:owner')), 'catalog owner differs')
                require(binding == found and self.get('sa:index') == str(self.index), 'catalog binding differs')
            require(json.loads(self.get('sa:growth_budget')) == growth_budget, 'catalog growth budget differs')
            self.growth_budget = growth_budget
            self.binding = self.get('sa:binding')
            self.db.commit()
        # Catalog allocations are control overhead, explicitly observed without
        # recursively registering the catalog's own SQLite transaction writes.
        self.controls = tuple(self.home/n for n in ('ledger.lock','ledger.sqlite3','ledger.sqlite3-journal',
                              'ledger.sqlite3-wal','ledger.sqlite3-shm','completion.lock'))
        self.anchors = json.loads(self.get('config'))['anchors']
        for path in self.lock_roots:self.watch(path,tree=True)

    def spec(self):
        return dict(home=str(self.home), root=str(self.root), index=str(self.index),
                    execution=self.execution, owner=self.owner, binding=self.binding,
                    **(dict(growth_budget=self.growth_budget) if self.growth_budget is not None else {}),
                    **(dict(lock_roots=list(map(str,self.lock_roots))) if self.lock_roots else {}))

    def _bump(self):
        self.db.execute("UPDATE state SET v=CAST(v AS INTEGER)+1 WHERE k='sa:generation'")

    @property
    def generation(self):
        with self.serialized():
            return int(self.get('sa:generation'))

    @property
    def immutable_bytes(self):
        with self.serialized():
            return int(self.get('sa:total'))

    def _writer_paths(self, paths, sqlite_paths=()):
        # Bound the input while consuming it; never materialize an unbounded
        # caller iterable before enforcing the existing completion batch limit.
        members = {}; consumed = 0
        for sqlite, values in ((False, paths), (True, sqlite_paths)):
            for value in values:
                consumed += 1
                require(consumed <= 1024, 'writer cohort input bound exceeded')
                path = plain(value)
                family = [path] + ([Path(str(path)+s) for s in ('-journal','-wal','-shm')] if sqlite else [])
                for member in family:
                    self.domain(member)
                    members[member] = None
                    require(len(members) <= 1024, 'writer cohort bound exceeded')
        require(members, 'empty writer cohort')
        return list(members)

    def admit_cohort(self, paths, *, sqlite_paths=()):
        """Commit exact bounded names once, before allocating any member.

        FULL/fullfsync durability is unchanged. A failed or interrupted cohort
        grants no admission; committed but unwritten names stay measurable.
        Audit hooks and JobResources only confirm these registrations later.
        """
        paths = self._writer_paths(paths, sqlite_paths)
        self.lease.validate(self.repository)
        self.status.update(phase='cohort-commit',started=time.monotonic(),cursor=str(paths[0]))
        with self.serialized():
            added = 0
            count = self.db.execute('SELECT count(*) FROM sa_writers').fetchone()[0]
            for member in paths:
                require(not self.db.execute('SELECT 1 FROM sa_members WHERE path=?',(str(member),)).fetchone(),
                        'write to verified immutable member')
                old = self.db.execute('SELECT phase FROM sa_writers WHERE path=?',(str(member),)).fetchone()
                require(old is None or old[0] == 'active', 'write after completion quiescence')
                if old is None:
                    require(count+added < MAX_ENTRIES, 'active registered writer bound exceeded')
                    self.db.execute('INSERT INTO sa_writers VALUES(?,?)',(str(member),'active'))
                    added += 1
            if added:
                self._bump()
                self.db.commit()
        self.status.update(phase='cohort-admitted',last_progress=time.monotonic())
        return paths

    def register(self, path, *, sqlite=False):
        """Read-only confirmation at audit/JobResources pre-write boundaries."""
        paths = [plain(path)]
        if sqlite:
            paths += [Path(str(paths[0])+s) for s in ('-journal','-wal','-shm')]
        self.lease.validate(self.repository)
        for member in paths:self.domain(member)
        with self.serialized():
            scopes = [Path(k[6:]) for (k,) in self.db.execute("SELECT k FROM state WHERE k LIKE 'watch:%'")]
            for member in paths:
                require(not self.db.execute('SELECT 1 FROM sa_members WHERE path=?',(str(member),)).fetchone(),
                        'write to verified immutable member')
                old = self.db.execute('SELECT phase FROM sa_writers WHERE path=?',(str(member),)).fetchone()
                require(old is None or old[0] == 'active', 'write after completion quiescence')
                require(old is not None or any(member.is_relative_to(scope) for scope in scopes),
                        'writer not in committed cohort or native scope: '+str(member))
        return paths

    def watch(self, path, *, tree=False):
        if not tree:
            return self.register(path)
        path = plain(path)
        domain = self.domain(path)
        with self.serialized():
            prefix = str(path)
            require(not self.db.execute('SELECT 1 FROM sa_members WHERE path=? OR (path>=? AND path<?) LIMIT 1',
                    (prefix,prefix+'/',prefix+'0')).fetchone(), 'native scope overlaps immutable population')
            require(not self.db.execute("SELECT 1 FROM sa_writers WHERE phase='quiescent' AND (path=? OR (path>=? AND path<?)) LIMIT 1",
                    (prefix,prefix+'/',prefix+'0')).fetchone(), 'native scope overlaps quiescent completion')
            count = self.db.execute("SELECT count(*) FROM state WHERE k LIKE 'watch:%'").fetchone()[0]
            require(count < MAX_ENTRIES, 'native scope bound exceeded')
            self.db.execute('INSERT OR REPLACE INTO state VALUES(?,?)',
                            ('watch:'+prefix,json.dumps(dict(tree=True,domain=domain))))
            self._bump(); self.db.commit()

    def native_started(self, pid, home, *, pgid):
        observed = process_identity(bsd_info(pid),pid,pgid)
        with self.serialized():
            require(self.get('watch:'+str(plain(home))) is not None, 'native scope not committed before launch')
            require(os.getpgid(pid) == pgid, 'native process group differs')
            self.db.execute('INSERT INTO state VALUES(?,?)', ('native:'+str(pid),json.dumps(dict(home=str(home),pgid=pgid,identity=observed))))
            self._bump(); self.db.commit()

    def native_finished(self, pid, home, *, process=None, observer=None):
        require(process is not None and process.pid == pid and process.poll() is not None,
                'exact native child must be reaped')
        # Descriptor evidence alone does not establish descendant settlement.
        require(observer is not None, 'post-reap descendant observer required')
        with self.serialized():
            raw = self.get('native:'+str(pid))
        require(raw is not None,'native process registration missing')
        registration = json.loads(raw)
        require(Path(registration['home']) == Path(home),'native home differs')
        evidence = observer(pid, registration['pgid'], Path(home))
        require(evidence.get('settled') is True, 'native descendants not settled')
        with self.serialized():
            self.db.execute('DELETE FROM state WHERE k=?',('native:'+str(pid),))
            self._bump(); self.db.commit()
        # Scope deliberately remains measured until final reconciliation.

    def settle(self, path):
        return  # No writer credit from a callback or direct-child exit.

    def replace(self, path):
        return self.register(path)

    def tick(self, *, force=False):
        return  # Never enter AllocationLedger.sample().

    def record_anonymous(self, allocations):
        return  # Actual descriptor observations remain in the process monitor.

    def complete(self, index, paths):
        require(plain(index) == self.index, 'completion index differs')
        paths = list(dict.fromkeys(map(plain, paths)))
        require(0 < len(paths) <= 1024, 'completion delta bound')
        self.register(index)
        with self.serialized():
            scopes = [Path(k[6:]) for (k,) in self.db.execute("SELECT k FROM state WHERE k LIKE 'watch:%'")]
            for path in paths:
                require(not any(path.is_relative_to(scope) for scope in scopes),
                        'immutable completion overlaps active native tree; split bounded writer scope')
                require(self.db.execute('SELECT phase FROM sa_writers WHERE path=?',(str(path),)).fetchone() == ('active',),
                        'completion requires registered quiescent writer')
                self.db.execute("UPDATE sa_writers SET phase='quiescent' WHERE path=?",(str(path),))
            self._bump(); self.db.commit()
        from lattice.durability import sync_checkpoint
        directories = {p.parent for p in paths}
        for p in tuple(directories):
            while p != self.root:
                p = p.parent; directories.add(p)
        sync_checkpoint(self.root, paths, directories)
        rows = []
        for path in paths:
            info = path.stat()
            require(stat.S_ISREG(info.st_mode), 'completion member not regular')
            rows.append(dict(path=str(path), token=identity(info), bytes=charge(info)))
        raw = b''.join((json.dumps(row,sort_keys=True)+'\n').encode() for row in rows)
        require(len(raw) <= 1024*1024, 'completion serialized delta bound')
        gate = os.open(self.home/'completion.lock',os.O_RDWR|os.O_CREAT|os.O_NOFOLLOW,0o600)
        try:
            began = time.monotonic()
            while True:
                try:
                    fcntl.flock(gate,fcntl.LOCK_EX|fcntl.LOCK_NB); break
                except BlockingIOError:
                    require(time.monotonic()-began < FRESHNESS,'completion append lock stale')
                    time.sleep(.01)
            self.status.update(phase='index-fsync',cursor=str(index))
            with self.index.open('ab') as stream:
                offset = stream.tell(); stream.write(raw); stream.flush(); os.fsync(stream.fileno())
            fd = os.open(self.index.parent,os.O_RDONLY|os.O_DIRECTORY)
            try: os.fsync(fd)
            finally: os.close(fd)
            with self.serialized():
                self.db.execute('INSERT INTO sa_deltas VALUES(?,?,?,?)',
                    (offset,len(raw),hashlib.sha256(raw).hexdigest(),json.dumps(list(map(str,paths)))))
                self._bump(); self.db.commit()
            self.status['phase'] = 'awaiting-parent-verification'
        finally:
            os.close(gate)

    def promote(self):
        require(os.getpid() == self.owner, 'only parent verifies completion')
        with self.serialized():
            delta = self.db.execute('SELECT offset,length,sha,paths FROM sa_deltas ORDER BY offset LIMIT 1').fetchone()
        if delta is None:
            return
        offset,length,sha,declared = delta
        with self.index.open('rb') as stream:
            stream.seek(offset); raw = stream.read(length)
        require(len(raw) == length and hashlib.sha256(raw).hexdigest() == sha, 'durable index delta differs')
        rows = [json.loads(line) for line in raw.splitlines()]
        require([r['path'] for r in rows] == json.loads(declared), 'completion membership differs')
        for row in rows:
            path = plain(row['path']); self.domain(path); info = path.stat()
            require(stat.S_ISREG(info.st_mode) and identity(info) == row['token'] and charge(info) == row['bytes'],
                    'parent completion filesystem verification failed')
        with self.serialized():
            require(self.db.execute('SELECT offset,length,sha,paths FROM sa_deltas WHERE offset=?',(offset,)).fetchone() == delta,
                    'completion changed during verification')
            total = int(self.get('sa:total'))
            for row in rows:
                require(not any(Path(row['path']).is_relative_to(Path(k[6:])) for (k,) in
                        self.db.execute("SELECT k FROM state WHERE k LIKE 'watch:%'")), 'immutable promotion overlaps native tree')
                require(self.db.execute('SELECT phase FROM sa_writers WHERE path=?',(row['path'],)).fetchone() == ('quiescent',),
                        'completion writer not quiescent')
                # Preserve increments even when promotion removes the writer slot.
                path = Path(row['path'])
                self._record(path, self.domain(path), info=path.stat())
                dev,ino = row['token'][:2]
                found = self.db.execute('SELECT token,amount FROM sa_inodes WHERE dev=? AND ino=?',(dev,ino)).fetchone()
                require(found is None or (json.loads(found[0]),found[1]) == (row['token'],row['bytes']), 'immutable inode drift')
                if found is None:
                    self.db.execute('INSERT INTO sa_inodes VALUES(?,?,?,?)',(dev,ino,json.dumps(row['token']),row['bytes']))
                    total += row['bytes']
                self.db.execute('INSERT INTO sa_members VALUES(?,?,?)',(row['path'],json.dumps(row['token']),row['bytes']))
                self.db.execute('DELETE FROM sa_writers WHERE path=?',(row['path'],))
            self.db.execute("UPDATE state SET v=? WHERE k='sa:total'",(str(total),))
            self.db.execute('DELETE FROM sa_deltas WHERE offset=?',(offset,))
            self._bump(); self.db.commit()

    def _measure_named(self):
        started = time.monotonic()
        self.lease.validate(self.repository)
        for path,anchor in self.anchors.items():
            info = plain(path).stat()
            require([info.st_dev,info.st_ino] == anchor,'allocation ownership root replaced')
        if os.getpid() == self.owner:
            self.promote()
        with self.serialized():
            generation = self.generation
            paths = [Path(row[0]) for row in self.db.execute('SELECT path FROM sa_writers')]
            scopes = [Path(key[6:]) for (key,) in self.db.execute("SELECT k FROM state WHERE k LIKE 'watch:%'")]
            natives = [(int(key[7:]),json.loads(raw)) for key,raw in self.db.execute("SELECT k,v FROM state WHERE k LIKE 'native:%'")]
        observations = {}
        pending = [(p,False) for p in (*paths,*self.controls)] + [(p,True) for p in scopes]
        visited = set()
        while pending:
            path,tree = pending.pop()
            if (path,tree) in visited: continue
            visited.add((path,tree))
            require(len(visited) <= MAX_ENTRIES and time.monotonic()-started < FRESHNESS, 'active measurement bound/stale')
            try: info = path.lstat()
            except FileNotFoundError: continue
            require(stat.S_ISREG(info.st_mode) or (tree and stat.S_ISDIR(info.st_mode)),
                    f'active writer redirected/special: path={path} mode={stat.filemode(info.st_mode)} tree={tree}')
            if stat.S_ISDIR(info.st_mode):
                with os.scandir(path) as entries:
                    for entry in entries:
                        require(len(pending)+len(visited) < MAX_ENTRIES,'native scope bound exceeded')
                        pending.append((Path(entry.path),True))
            else:
                observations[(info.st_dev,info.st_ino)] = (path,info)
        native_evidence = []
        for pid,item in natives:
            require(self.native_observer is not None, 'native descriptor observer unavailable')
            evidence = self.native_observer(item['pgid'],Path(item['home']))
            require(evidence.get('state') == 'observed-no-open-unlinked' and evidence.get('pgid') == item['pgid'],
                    'native descriptor observation incomplete')
            native_evidence.append(dict(pid=pid,**evidence))
        with self.serialized():
            if generation != self.generation:
                raise WriterSnapshotChanged('registered writer snapshot changed; retry measurement')
            total = int(self.get('sa:total'))
            for inode,(path,info) in observations.items():
                self._record(path, 'control' if path.is_relative_to(self.home) else self.domain(path), info=info)
                known = self.db.execute('SELECT token,amount FROM sa_inodes WHERE dev=? AND ino=?',inode).fetchone()
                if known is None: total += charge(info)
                else: require(json.loads(known[0]) == identity(info),'immutable alias changed')
            self.db.commit()
        require(time.monotonic()-started < FRESHNESS,'real safety measurement stale')
        self.last = dict(started_monotonic=started,finished_monotonic=time.monotonic(),
                         generation=generation,native_descriptors=native_evidence,
                         charge_basis='total owned immutable plus independently measured active inodes; not positive growth')
        return total, paths

    @property
    def positive_growth_bytes(self):
        with self.serialized():
            return sum(n for (n,) in self.db.execute('SELECT growth FROM totals')) + int(self.get('sa:anonymous_highwater') or 0)

    def enforce_growth(self, anonymous=0):
        with self.serialized():
            previous = int(self.get('sa:anonymous_highwater') or 0)
            # Polling unchanged evidence must not create a FULL/fullfsync write
            # convoy that prevents the next independently fresh observation.
            if anonymous > previous:
                self.put('sa:anonymous_highwater', str(anonymous))
                self.db.commit()
            value = self.positive_growth_bytes
        require(self.growth_budget is None or value <= self.growth_budget, 'owned_storage_budget')
        return value

    def fast_named(self):
        # A writer can commit while filesystem/descriptor I/O runs outside the
        # catalog gate. Discard that whole observation, never its new writers.
        # The original freshness budget bounds the complete operation, including
        # invalidations; no attempt count, stale fallback or timestamp refresh.
        started = time.monotonic()
        while True:
            try:
                result = self._measure_named()
            except WriterSnapshotChanged:
                require(time.monotonic()-started < FRESHNESS,
                        'registered writer measurement invalidated through freshness deadline')
                continue
            require(time.monotonic()-started < FRESHNESS, 'real safety measurement stale')
            self.last['started_monotonic'] = started
            return result

    def sample(self):
        return self.fast_named()

    def reconcile(self):
        require(os.getpid() == self.owner,'only parent reconciles complete ownership')
        self.reconciled_generation = None
        generation = self.generation; seen = 0; directories = []
        with self.serialized():
            mutable = {Path(p) for (p,) in self.db.execute("SELECT path FROM sa_writers WHERE phase='active'")}
        mutable.update(self.controls)
        mutable_parents = {p.parent for p in mutable}
        self.status.update(phase='reconcile',started=time.monotonic(),units=0)
        pending = [self.root, *self.lock_roots]
        while pending:
            directory = pending.pop(); before = identity(directory.stat())
            # Only exact mutable publication slots are masked. Even a mixed
            # immutable/control directory retains its other names and tokens.
            namespace = {} if directory in mutable_parents else None
            directories.append((directory,before,namespace))
            require(len(pending)+len(directories) <= MAX_ENTRIES,'reconciliation directory bound exceeded')
            self.status.update(phase='reconcile',cursor=str(directory))
            self.reconcile_hook()  # Test seam; never holds the catalog gate.
            with os.scandir(directory) as entries:
                for entry in entries:
                    path = Path(entry.path)
                    try: info = path.lstat()
                    except FileNotFoundError: continue
                    require(not stat.S_ISLNK(info.st_mode),'reconciliation redirected path')
                    if namespace is not None and path not in mutable:
                        namespace[path.name] = identity(info)[:2] if stat.S_ISDIR(info.st_mode) else identity(info)
                    if stat.S_ISDIR(info.st_mode): pending.append(path)
                    else:
                        require(stat.S_ISREG(info.st_mode),'reconciliation special path')
                        with self.serialized():
                            known = self.db.execute('SELECT token FROM sa_members WHERE path=?',(str(path),)).fetchone()
                            writer = self.db.execute('SELECT 1 FROM sa_writers WHERE path=?',(str(path),)).fetchone()
                            scope = any(path.is_relative_to(Path(k[6:])) for (k,) in self.db.execute("SELECT k FROM state WHERE k LIKE 'watch:%'"))
                        if known:
                            require(json.loads(known[0]) == identity(info),'immutable reconciliation drift'); seen += 1
                        else: require(writer or scope or path in self.controls,'unregistered allocation: '+str(path))
                    self.status.update(units=self.status['units']+1,last_progress=time.monotonic()); yield path
        stable = True
        for directory,token,namespace in directories:
            if namespace is None:
                stable &= identity(directory.stat()) == token
            else:
                # A short independent namespace pass tolerates replacements of
                # registered slots, never arbitrary neighbors. No catalog gate
                # spans this filesystem work. A racing pass is not complete.
                before = identity(directory.stat())
                current = {}
                with os.scandir(directory) as entries:
                    for entry in entries:
                        path = Path(entry.path)
                        try: info = path.lstat()
                        except FileNotFoundError:
                            require(path in mutable,'nonmutable namespace entry disappeared')
                            continue
                        require(stat.S_ISREG(info.st_mode) or stat.S_ISDIR(info.st_mode),
                                'reconciliation redirected/special namespace entry')
                        if path in mutable:
                            require(stat.S_ISREG(info.st_mode),'mutable control slot became directory')
                        else:
                            current[path.name] = identity(info)[:2] if stat.S_ISDIR(info.st_mode) else identity(info)
                stable &= before[:2] == token[:2] and current == namespace
                stable &= identity(directory.stat()) == before
            yield directory
        with self.serialized():
            count = self.db.execute('SELECT count(*) FROM sa_members').fetchone()[0]
            complete = stable and generation == self.generation and seen == count
            self.reconciled_generation = generation if complete else None
        self.status['phase'] = 'reconciled' if complete else 'reconcile-invalidated'


class SharedMonitor(AllocationMonitor):
    # Canonical callbacks share this catalog; never run its ancestor's
    # positive-growth sampler or grant retirement credit from local close.
    freshness = FRESHNESS

    @property
    def db(self):
        return self.inventory.db

    def observation(self, *, started=None):
        from lattice.backup_allocation import AllocationLedger as CanonicalLedger
        return CanonicalLedger.observation(self, started=started)

    def preopen_family(self, paths):
        self.check()
        require(self.inventory.get('phase') == 'sealed', 'SQLite writer requires sealed shared catalog')
        for path in paths:
            self.inventory.safe(path)
            self.inventory.register(path)
        # Route coverage committed registrations before this callback.
        # SharedCatalog.fast_named measures total owned inodes independently.

    def watch(self, path, *, tree=False):
        self.check(); return self.inventory.watch(path,tree=tree)

    def native_started(self, pid, home, *, pgid):
        return self.inventory.native_started(pid,home,pgid=pgid)

    def native_finished(self, pid, home):
        raise RuntimeError('exact reaped process and descendant observation required; use shared catalog adapter')

    @contextmanager
    def active(self):
        # Attaching children never repeat admission or confer final completeness.
        self.inventory.admit_cohort([self.path.with_name(self.path.name+suffix) for suffix in ('','.next','.stacks')])
        self.sample()
        original_poll = self.job.poll; self.job.poll = self.check
        from .writer22 import writers
        from .diagnostics22 import Diagnostics
        self.thread = threading.Thread(target=self.loop,daemon=True,name='actual-safety')
        diagnostics = Diagnostics(self.path.with_name(self.path.name+'.stacks'),
            lambda:dict(start=self.phase['start'],last_safety=self.started,safety=dict(self.phase),inventory=dict(self.inventory.status)),timeout=5)
        try:
            with diagnostics,writers(self):
                self.thread.start()
                yield self
                self.check()
        finally:
            self.stop.set(); self.thread.join(timeout=2); self.job.poll = original_poll
            require(not self.thread.is_alive(),'child safety thread blocked')
            if self.error is None: self.sample()
