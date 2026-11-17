"""Preclassified payload retirement; application records, never repository GC.

The repository operation lease fences registration, authorization and disposal.
Only fresh, explicitly owned payload roots participate. Failed/unqualified roots
and staging candidates remain diagnostic evidence. Control records survive.
"""
from contextlib import closing, contextmanager
import os
from pathlib import Path
import re
import sqlite3
import stat
import time

from .canonical import canonical_bytes, strict_json_loads
from .durability import sync_directory
from .snapshot_index import job_connect


SCHEMA = '''
CREATE TABLE IF NOT EXISTS scopes(id TEXT PRIMARY KEY,binding BLOB NOT NULL,authority BLOB);
CREATE TABLE IF NOT EXISTS failures(scope TEXT PRIMARY KEY,detail TEXT);
CREATE TABLE IF NOT EXISTS roots(scope TEXT,path TEXT,kind TEXT,dev INTEGER,ino INTEGER,ready INTEGER DEFAULT 0,planned INTEGER DEFAULT 0,PRIMARY KEY(scope,path),UNIQUE(path));
CREATE TABLE IF NOT EXISTS paths(scope TEXT,path TEXT,root TEXT,dev INTEGER,ino INTEGER,size INTEGER,mtime INTEGER,directory INTEGER,done INTEGER DEFAULT 0,PRIMARY KEY(scope,path));
CREATE TABLE IF NOT EXISTS scan(scope TEXT,path TEXT,root TEXT,expanded INTEGER DEFAULT 0,PRIMARY KEY(scope,path));
CREATE TABLE IF NOT EXISTS scan_cursor(scope TEXT,path TEXT,offset INTEGER NOT NULL,skipped INTEGER NOT NULL,dev INTEGER NOT NULL,ino INTEGER NOT NULL,mtime INTEGER NOT NULL,ctime INTEGER NOT NULL,PRIMARY KEY(scope,path));
CREATE INDEX IF NOT EXISTS pending_paths ON paths(scope,done);
CREATE INDEX IF NOT EXISTS pending_roots ON roots(scope,ready,planned);
CREATE INDEX IF NOT EXISTS pending_scan ON scan(scope,root,expanded);
'''


ACTIVE_ADMISSION = "SELECT id,binding FROM scopes WHERE settlement_active=1 AND id GLOB 'batch-*' ORDER BY id LIMIT 1"


def _settlement_column(db):
    # ADD COLUMN with a constant default does not rewrite retained rows.
    if 'settlement_active' not in {row[1] for row in db.execute('PRAGMA table_info(scopes)')}:
        db.execute('ALTER TABLE scopes ADD COLUMN settlement_active INTEGER NOT NULL DEFAULT 1')


def prepare_settlement_index(db, check=None):
    """Upgrade in place; old rows get one bounded reconciliation, never deletion.

    Index creation is a one-time SQLite operation. Its VM work cooperatively
    observes the caller's budget; interrupted index construction is retried.
    New scopes opt out until their producer is about to publish a receipt.
    """
    interrupted = []
    def progress():
        try:
            check()
        except Exception as error:
            interrupted.append(error)
            return 1
        return 0
    if check is not None:
        check()
        db.set_progress_handler(progress, 100)
    try:
        with db:
            _settlement_column(db)
            if check is not None:
                check()
            db.execute("CREATE INDEX IF NOT EXISTS active_admission_payloads ON scopes(id) WHERE settlement_active=1 AND id GLOB 'batch-*'")
    except sqlite3.OperationalError:
        if interrupted:
            raise interrupted[0] from None
        raise
    finally:
        if check is not None:
            db.set_progress_handler(None, 0)


class PayloadScratch:
    def __init__(self, repository, control, scope, binding, lease, *, retirement=None):
        lease.validate(repository)
        if not re.fullmatch(r'(backup|scrub|batch|import)-[a-zA-Z0-9]{1,64}', scope):
            raise ValueError('exact payload scope required')
        self.repository, self.control, self.scope, self.lease = Path(repository), Path(control).resolve(), scope, lease
        self.path = self.control / 'payload-scratch.sqlite3'
        if self.path.is_symlink():
            raise OSError('redirected payload catalog')
        self.retirement = retirement
        self.db = retirement.connect() if retirement is not None else job_connect(self.path, spool=True)
        if retirement is None:
            self.db.executescript('PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL; PRAGMA fullfsync=ON; PRAGMA temp_store=FILE; PRAGMA cache_size=-2048;'+SCHEMA)
            _settlement_column(self.db)
        raw = canonical_bytes(binding)
        found = self.db.execute('SELECT binding FROM scopes WHERE id=?',(scope,)).fetchone()
        if retirement is not None and found is None:
            self.db.close()
            raise OSError('retirement cannot create a missing payload scope')
        if found and found[0] != raw:
            self.db.close()
            raise OSError('payload scope binding differs')
        self.db.execute('INSERT OR IGNORE INTO scopes(id,binding,settlement_active) VALUES(?,?,0)',(scope,raw))
        self.db.commit()
        sync_directory(self.control)

    def close(self):
        from .backup_allocation import current
        observer = current()
        try:
            if observer is not None:
                for (name,) in self.db.execute('SELECT path FROM roots WHERE scope=?', (self.scope,)):
                    from .allocation_members import settle_capture
                    settle_capture(observer,self.control/name)
        finally:
            self.db.close()

    def relative(self, path):
        path = Path(path).absolute()
        relative = path.relative_to(self.control)
        if not relative.parts or any(p in ('', '.', '..') for p in relative.parts):
            raise OSError('payload outside exact control domain')
        # Open each parent without following links, including on restart.
        with self.parent(relative):
            pass
        return relative.as_posix()

    @contextmanager
    def parent(self, relative):
        parts = Path(relative).parts
        if not parts or Path(relative).is_absolute() or any(p in ('', '.', '..') for p in parts):
            raise OSError('invalid payload path')
        fd = os.open(self.control, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            for part in parts[:-1]:
                next_fd = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
                os.close(fd)
                fd = next_fd
            yield fd, parts[-1]
        finally:
            os.close(fd)

    def claim(self, path, kind):
        """Persist exact owned root BEFORE creation; existing bytes are legacy."""
        self.lease.validate(self.repository)
        from .backup_allocation import current
        observer = current()
        members = getattr(observer, 'member_accounting', None)
        incremental = members is not None and kind == 'capture'
        if observer is not None and not incremental:
            observer.watch(path, tree=True)
        if self.db.execute('SELECT authority FROM scopes WHERE id=?',(self.scope,)).fetchone()[0] is not None:
            raise OSError('successful payload scope is closed to new allocation')
        relative = self.relative(path)
        if self.scope.startswith('batch-'):
            binding = strict_json_loads(self.db.execute('SELECT binding FROM scopes WHERE id=?', (self.scope,)).fetchone()[0])
            allowed = {'stage': 'batch-'+binding['unit']+'/stage',
                       'node-source': 'batch-'+binding['unit']+'/node-sources'}
            if kind not in ('stage', 'readback', 'node-source') or (kind in allowed and relative != allowed[kind]):
                raise OSError('admission authority covers only its stage/readback or exact node sources')
            if kind == 'node-source':
                from .snapshot_repository import document, sha
                intent = document(self.control / ('batch-'+binding['unit']) / 'intent.json')
                if (sha(canonical_bytes(intent)) != binding['intent_sha256']
                        or not intent['files']
                        or any(name != 'n_'+item['sha256'] for name,item in intent['files'].items())):
                    raise OSError('node source authority requires exact canonical node intent')
        elif kind == 'node-source':
            raise OSError('node source requires batch admission authority')
        if self.scope.startswith('import-') and kind != 'dump':
            raise OSError('import owner covers only future metadata dumps')
        patterns = {'capture':r'online-[a-zA-Z0-9]+/\.lattice-online-[0-9a-f]{32}',
                    'stage':r'batch-[a-zA-Z0-9_-]{1,128}/stage',
                    'readback':r'readback-[0-9a-f]{32}',
                    'node-source':r'batch-[a-zA-Z0-9_-]{1,128}/node-sources',
                    'dump':r'native-[0-9a-f]{32}/stdout'}
        if kind not in patterns or not re.fullmatch(patterns[kind],relative):
            raise OSError('unsupported disposable payload path')
        row = self.db.execute('SELECT kind FROM roots WHERE scope=? AND path=?',(self.scope,relative)).fetchone()
        if row:
            if row[0] != kind:
                raise OSError('payload classification changed')
            return True
        if os.path.lexists(path):
            return False  # Never adopt pre-existing/unclassified bytes.
        if incremental:
            members.claim(path)
        self.db.execute('INSERT INTO roots(scope,path,kind) VALUES(?,?,?)',(self.scope,relative,kind))
        self.db.commit()
        return True

    def created(self, path):
        relative = self.relative(path)
        row = self.db.execute('SELECT dev,ino FROM roots WHERE scope=? AND path=?',(self.scope,relative)).fetchone()
        if row is None:
            return
        info = Path(path).lstat()
        if not (stat.S_ISREG(info.st_mode) or stat.S_ISDIR(info.st_mode)):
            raise OSError('payload root redirected or special')
        if row[0] is not None and row != (info.st_dev,info.st_ino):
            raise OSError('payload root identity changed')
        self.db.execute('UPDATE roots SET dev=?,ino=? WHERE scope=? AND path=?',(info.st_dev,info.st_ino,self.scope,relative))
        self.db.commit()

    def ready(self, path):
        from .backup_allocation import current
        observer = current()
        if observer is not None:
            from .allocation_members import settle_capture
            settle_capture(observer,path)
        relative = self.relative(path)
        self.db.execute('UPDATE roots SET ready=1 WHERE scope=? AND path=? AND dev IS NOT NULL',(self.scope,relative))
        self.db.commit()

    def authorize(self, authority):
        """Caller supplies its independently qualified, durable success binding."""
        if self.scope.startswith('batch-'):
            raise OSError('batch scope requires durable admission receipt')
        binding, previous = self.db.execute('SELECT binding,authority FROM scopes WHERE id=?',(self.scope,)).fetchone()
        binding = strict_json_loads(binding)
        if authority.get('binding') != binding or authority.get('outcome') != 'success':
            raise OSError('payload retirement requires exact successful owner receipt')
        for field in ('receipt_sha256', 'request_sha256', 'repository_id', 'snapshot', 'checkpoint_sha256'):
            if not re.fullmatch('[0-9a-f]{64}',str(authority.get(field,''))):
                raise OSError('incomplete payload retirement authority: '+field)
        raw = canonical_bytes(authority)
        if previous is not None and previous != raw:
            raise OSError('payload retirement authority changed')
        self.db.execute('UPDATE scopes SET authority=? WHERE id=?',(raw,self.scope))
        self.db.commit()

    def prepare_admission_receipt(self):
        """Arm reconciliation before receipt fsync, under owner exclusion.

        This is scheduling state, never disposal authority. An interrupted
        pre-receipt attempt may be skipped; its producer rearms on retry.
        """
        self.lease.validate(self.repository)
        if not self.scope.startswith('batch-'):
            raise OSError('admission settlement requires batch scope')
        self.db.execute('UPDATE scopes SET settlement_active=1 WHERE id=?', (self.scope,))
        self.db.commit()

    def authorize_admission(self):
        """Read exact durable admission controls; never infer success from ready.

        Native snapshots retain batch.json and payload independently of catalog
        import. The admission producer fsyncs its receipt only after readback.
        Existing unclassified roots and unsuccessful readbacks are not adopted.
        """
        from .snapshot_repository import document, exact_id, sha
        self.lease.validate(self.repository)
        binding, previous = self.db.execute('SELECT binding,authority FROM scopes WHERE id=?', (self.scope,)).fetchone()
        binding = strict_json_loads(binding)
        if (self.scope != 'batch-'+binding.get('intent_sha256', '')
                or not re.fullmatch(r'[A-Za-z0-9_-]{1,128}', binding.get('unit', ''))):
            raise OSError('admission scope identity differs')
        work = self.control / ('batch-'+binding['unit'])
        self.relative(work / 'receipt.json')
        for name in ('intent.json', 'receipt.json'):
            if (work/name).is_symlink():
                raise OSError('redirected admission authority')
        intent, receipt = document(work/'intent.json'), document(work/'receipt.json')
        if (intent.get('contract_version') != 'LatticeRepositoryBatch/1.0'
                or intent.get('unit') != binding['unit']
                or intent.get('repository_id') != binding['repository_id']
                or sha(canonical_bytes(intent)) != binding['intent_sha256']
                or receipt.get('contract_version') != 'LatticeRepositoryAdmission/1.0'
                or receipt.get('repository_id') != binding['repository_id']
                or receipt.get('intent_sha256') != binding['intent_sha256']
                or receipt.get('files') != intent.get('files')
                or receipt.get('basis') != 'independent logical admission readback; native dedup never waives readback'
                or type(receipt.get('verified_epoch')) not in (float, int)
                or not 0 < receipt['verified_epoch'] < float('inf')):
            raise OSError('durable admission receipt differs')
        exact_id(receipt['snapshot'])
        exact_id(binding['repository_id'])
        invalid = self.db.execute("SELECT 1 FROM roots WHERE scope=? AND (kind NOT IN ('stage','readback','node-source') OR (kind='stage' AND path!=?) OR (kind='node-source' AND path!=?))", (self.scope, 'batch-'+binding['unit']+'/stage', 'batch-'+binding['unit']+'/node-sources')).fetchone()
        if self.db.execute("SELECT 1 FROM roots WHERE scope=? AND kind='node-source'", (self.scope,)).fetchone():
            if not intent['files'] or any(name != 'n_'+item['sha256'] for name,item in intent['files'].items()):
                raise OSError('node source admission intent differs')
        if invalid:
            raise OSError('admission authority includes unrelated payload')
        authority = {'outcome':'success', 'binding':binding,
                     'receipt_sha256':sha(canonical_bytes(receipt)), 'snapshot':receipt['snapshot']}
        raw = canonical_bytes(authority)
        if previous is not None and previous != raw:
            raise OSError('admission retirement authority changed')
        self.db.execute('UPDATE roots SET ready=1 WHERE scope=? AND kind=\'stage\' AND dev IS NOT NULL', (self.scope,))
        self.db.execute('UPDATE scopes SET authority=? WHERE id=?', (raw,self.scope))
        self.db.commit()

    @contextmanager
    def _children(self, name, deadline):
        """Resume CPython scandir at a kernel block plus an in-block ordinal.

        scandir(fd) duplicates the descriptor, sharing its kernel offset. The
        offset advances when readdir fills its buffer, not for every entry.
        Save the block START and consumed count, never its unread buffer end.
        Only the bounded current buffer is replayed after reopening. Directory
        mutation invalidates this cursor; retirement starts after planning.
        """
        with self.parent(name) as (fd, leaf):
            directory_fd = os.open(leaf, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
        try:
            info = os.fstat(directory_fd)
            signature = (info.st_dev, info.st_ino, info.st_mtime_ns, info.st_ctime_ns)
            planned = self.db.execute('SELECT dev,ino FROM paths WHERE scope=? AND path=?', (self.scope,name)).fetchone()
            if signature[:2] != planned:
                raise OSError('planned directory identity differs')
            row = self.db.execute('SELECT offset,skipped,dev,ino,mtime,ctime FROM scan_cursor WHERE scope=? AND path=?', (self.scope,name)).fetchone()
            if row and tuple(row[2:]) != signature:
                raise OSError('payload directory changed during planning')
            offset, skipped = row[:2] if row else (0,0)
            os.lseek(directory_fd, offset, os.SEEK_SET)
            with os.scandir(directory_fd) as children:
                def entries():
                    block, end, used = offset, offset, 0
                    replay = skipped
                    for child in children:
                        observed = os.lseek(directory_fd, 0, os.SEEK_CUR)
                        if observed != end:
                            block, end, used = end, observed, 0
                        elif end == 0:
                            raise OSError('filesystem does not expose resumable directory offsets')
                        used += 1
                        if replay:
                            replay -= 1
                            if time.monotonic() >= deadline:
                                return
                            continue
                        if time.monotonic() >= deadline:
                            return
                        yield child.name, block, used, signature
                    if replay:
                        raise OSError('payload directory cursor exceeds retained block')
                yield entries()
            after = os.fstat(directory_fd)
            if (after.st_dev,after.st_ino,after.st_mtime_ns,after.st_ctime_ns) != signature:
                raise OSError('payload directory changed during planning')
        finally:
            os.close(directory_fd)

    def _plan(self, root, kind, dev, ino, deadline, budget):
        info = (self.control/root).lstat()
        if (info.st_dev,info.st_ino) != (dev,ino):
            raise OSError('classified payload root identity differs')
        def add(name):
            # Existing unit-10 partial plans remain usable without restatting
            # their committed entries. Disposal still checks every identity.
            if self.db.execute('SELECT 1 FROM paths WHERE scope=? AND path=?',(self.scope,name)).fetchone():
                return
            with self.parent(name) as (fd, leaf):
                info = os.stat(leaf,dir_fd=fd,follow_symlinks=False)
            directory = stat.S_ISDIR(info.st_mode)
            if not directory and not stat.S_ISREG(info.st_mode):
                raise OSError('payload contains redirected or special entry')
            self.db.execute('INSERT INTO paths(scope,path,root,dev,ino,size,mtime,directory) VALUES(?,?,?,?,?,?,?,?)',
                (self.scope,name,root,info.st_dev,info.st_ino,info.st_size,info.st_mtime_ns,int(directory)))
            if directory:
                self.db.execute('INSERT OR IGNORE INTO scan(scope,path,root) VALUES(?,?,?)',(self.scope,name,root))
        add(root)
        pending = 0
        while row := self.db.execute('SELECT path FROM scan WHERE scope=? AND root=? AND expanded=0 LIMIT 1',(self.scope,root)).fetchone():
            name = row[0]
            if time.monotonic() >= deadline or budget[0] <= 0:
                self.db.commit()
                return False
            with self._children(name, deadline) as children:
                for child,offset,skipped,signature in children:
                    excluded = child == '.staging-candidates' or (kind == 'capture' and name == root and child in ('snapshot.json','inventory.jsonl'))
                    if not excluded:
                        add(name+'/'+child)
                    self.db.execute('INSERT OR REPLACE INTO scan_cursor VALUES(?,?,?,?,?,?,?,?)',
                        (self.scope,name,offset,skipped,*signature))
                    budget[0] -= 1
                    # Cursor and identities form one atomic batch. Match the
                    # existing 256-entry checkpoint cadence; do not fsync each
                    # file. Interruption can lose only the active batch.
                    pending += 1
                    if pending % 256 == 0 or budget[0] <= 0:
                        self.db.commit()
                    if budget[0] <= 0:
                        return False
            if time.monotonic() >= deadline:
                self.db.commit()
                return False
            self.db.execute('UPDATE scan SET expanded=1 WHERE scope=? AND path=?',(self.scope,name))
            self.db.commit()
        self.db.execute('UPDATE roots SET planned=1 WHERE scope=? AND path=?',(self.scope,root))
        self.db.commit()
        return True

    def retire(self, *, max_paths=1000000, max_seconds=10, max_plan_entries=4096, dispose=None):
        """Restartable bounded exact-path disposal; injected backend is test-only.

        Missing planned entries reconcile unlink-before-checkpoint loss. Existing
        replacements refuse. No recursive delete and no symlink traversal occur.
        """
        self.lease.validate(self.repository)
        if self.retirement is not None:
            self.retirement.check()
        authority = self.db.execute('SELECT authority FROM scopes WHERE id=?',(self.scope,)).fetchone()[0]
        if authority is None:
            raise OSError('payload has no durable successful owner receipt')
        if strict_json_loads(authority).get('managed_finalization') and self.retirement is None:
            raise OSError('managed payload requires its accounted retirement owner')
        if self.scope.startswith('batch-'):
            self.authorize_admission()  # Revalidate durable authority on every restart.
        started, consumed = time.monotonic(), 0
        deadline = started + max_seconds
        budget = [max_plan_entries]
        for root,kind,dev,ino in self.db.execute('SELECT path,kind,dev,ino FROM roots WHERE scope=? AND ready=1 AND planned=0',(self.scope,)).fetchall():
            if time.monotonic() >= deadline or not self._plan(root,kind,dev,ino,deadline,budget):
                break
        sql = 'SELECT path,dev,ino,size,mtime,directory FROM paths WHERE scope=? AND done=0 AND root IN (SELECT path FROM roots WHERE scope=? AND planned=1) ORDER BY directory,length(path) DESC,path'
        if self.retirement is not None:
            sql += ' LIMIT '+str(max_paths)
        rows = self.db.execute(sql,(self.scope,self.scope))
        dirty = set()
        checkpointed = 0
        def checkpoint():
            nonlocal checkpointed
            for parent in dirty:
                candidate = self.control / parent
                while not candidate.exists():
                    candidate = candidate.parent
                sync_directory(candidate)
            dirty.clear()
            self.db.commit()
            if self.retirement is not None:
                self.retirement.after_checkpoint(consumed-checkpointed)
            checkpointed = consumed
        for name,dev,ino,size,mtime,directory in rows:
            if consumed >= max_paths or time.monotonic()-started >= max_seconds:
                break
            if self.retirement is not None:
                self.retirement.before_effect(name)
            located = False
            try:
                with self.parent(name) as (fd,leaf):
                    info = os.stat(leaf,dir_fd=fd,follow_symlinks=False)
                    located = True
                    if (info.st_dev,info.st_ino) != (dev,ino) or (stat.S_ISDIR(info.st_mode) if directory else stat.S_ISREG(info.st_mode)) is not True:
                        raise OSError('planned payload replaced or redirected')
                    if not directory and (info.st_size,info.st_mtime_ns) != (size,mtime):
                        raise OSError('planned payload changed')
                    if self.retirement is not None:
                        self.retirement.check()
                    if directory and any((self.control/name).iterdir()):
                        # Metadata and failure evidence keep their containing dirs.
                        pass
                    elif dispose is not None:
                        if self.retirement is not None:
                            self.retirement.effect_ready()
                        dispose(self.control/name, bool(directory))
                    else:
                        if self.retirement is not None:
                            self.retirement.effect_ready()
                        if directory:
                            os.rmdir(leaf,dir_fd=fd)
                        else:
                            os.unlink(leaf,dir_fd=fd)
                        dirty.add(str(Path(name).parent))
            except FileNotFoundError:
                if located:
                    raise  # Missing authority/effect inputs are not a missing payload.
                # A prior owner may have unlinked before its catalog commit.
                # Flush that namespace (or its surviving ancestor) before the
                # recovered done row can become durable in checkpoint().
                dirty.add(str(Path(name).parent))
            self.db.execute('UPDATE paths SET done=1 WHERE scope=? AND path=?',(self.scope,name))
            consumed += 1
            if consumed % 256 == 0:
                checkpoint()
        checkpoint()
        return self.status()

    def status(self):
        total,done = self.db.execute('SELECT count(*),coalesce(sum(done),0) FROM paths WHERE scope=?',(self.scope,)).fetchone()
        unplanned = self.db.execute('SELECT count(*) FROM roots WHERE scope=? AND ready=1 AND planned=0',(self.scope,)).fetchone()[0]
        retained = self.db.execute('SELECT count(*) FROM roots WHERE scope=? AND ready=0',(self.scope,)).fetchone()[0]
        authorized = self.db.execute('SELECT authority IS NOT NULL FROM scopes WHERE id=?',(self.scope,)).fetchone()[0]
        error = self.db.execute('SELECT detail FROM failures WHERE scope=?',(self.scope,)).fetchone()
        return {'error':error[0] if error else None, 'state':'retired' if authorized and total == done and not unplanned else 'pending' if authorized else 'awaiting-success',
                'planned_paths':total,'settled_paths':done,'unplanned_roots':unplanned,'retained_unqualified_roots':retained,
                'regeneration':('Read the exact admission snapshot and batch manifest; verify every member against its retained identity.' if self.scope.startswith('batch-') else 'Use the bound native root/checkpoint and ordinary verified restore; never replay the retired local capture.')}


def drain(repository, control, lease, *, max_seconds=10):
    """Resume authorized disposal independently of capture/source availability."""
    path = Path(control)/'payload-scratch.sqlite3'
    if path.is_symlink():
        raise OSError('redirected payload catalog')
    if not path.exists():
        return []
    lease.validate(repository)
    started, results = time.monotonic(), []
    with closing(job_connect(path, spool=True)) as db:
        scopes = db.execute('''SELECT id,binding,authority FROM scopes WHERE authority IS NOT NULL AND
            (EXISTS(SELECT 1 FROM roots WHERE scope=id AND ready=1 AND planned=0) OR
             EXISTS(SELECT 1 FROM paths WHERE scope=id AND done=0)) ORDER BY rowid''').fetchall()
    for scope, binding, authority in scopes:
        if strict_json_loads(authority).get('managed_finalization'):
            results.append(dict(scope=scope,state='deferred',reason='accounted-managed-owner-required'))
            continue
        remaining = max_seconds-(time.monotonic()-started)
        if remaining <= 0:
            break
        with closing(PayloadScratch(repository,control,scope,strict_json_loads(binding),lease)) as scratch:
            try:
                result = scratch.retire(max_seconds=remaining)
                scratch.db.execute('UPDATE failures SET detail=NULL WHERE scope=?',(scope,))
            except Exception as error:
                scratch.db.execute('INSERT OR REPLACE INTO failures VALUES(?,?)',(scope, type(error).__name__+': '+str(error)))
                result = scratch.status()
            scratch.db.commit()
            results.append({'scope':scope,**result})
    return results
