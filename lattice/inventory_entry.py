"""Bounded shared-inventory entry adapter for ordinary managed workers.

An existing job keeps its original pin, files and highwaters. New execution
ledgers enumerate independently closed dirty scopes and changed native fences;
historical closed controls remain in the shared generation. Shared SQLite is a
finite mutable family, observed independently of its own SQL transactions.
"""
from contextlib import contextmanager, nullcontext
import json
from pathlib import Path
import stat
import time
from types import SimpleNamespace

from .allocation_coverage import CoverageChanged, Registration, WriterCoverage, family
from .allocation_inventory import Inventory, PAGE, digest, encoded
from .file_birth import lstat as allocation_lstat


def _snapshot(paths):
    rows=[]
    for path in paths:
        try:
            info=allocation_lstat(path)
        except FileNotFoundError:
            continue
        if not (stat.S_ISREG(info.st_mode) or stat.S_ISDIR(info.st_mode)):
            raise CoverageChanged('special shared inventory family member')
        rows.append((path,info))
    return rows


class Entry:
    def __init__(self, repository, control, lease, execution, resources, outputs,
                 check, request, attempt, worker_fd, role):
        from .installed_accounting import InstalledQualifier
        self.repository,self.control,self.lease=Path(repository),Path(control),lease
        self.home=self.control/('allocation-'+execution)
        self.execution,self.resources,self.check=execution,resources,check
        self.ledger=None
        self.enabled=False
        self.number=None
        self.closed=set()
        self.before=_snapshot((self.control,*family(self.control/'allocation-inventory')))
        self.outputs=tuple(map(Path,outputs))
        self.current_scopes=(self.home,self.control/('online-'+request['job_id']),
                             self.control/('checkpoint-'+request['job_id']))
        # Qualification reads independent retained lifecycle/source bindings;
        # it neither claims baseline completion nor opens the shared database.
        stub=SimpleNamespace(repository=self.repository,lease=lease,execution=execution,baseline=None,check=check)
        self.qualifier=InstalledQualifier(stub,request,attempt,worker_fd,role=role)
        self.coverage=WriterCoverage(repository,control,lease,
            outputs=(self.qualifier.home.parent,),resources=resources,check=check)
        from .allocation_retirement import RecurringRetirement
        coverage=self.coverage
        self.qualifier.retirement=SimpleNamespace(
            _barriers=lambda scope: RecurringRetirement._barriers(SimpleNamespace(coverage=coverage),scope))
        try:
            # This intent precedes AllocationLedger's mkdir/open. It remains
            # dirty through supervisor/finalizer tails and future retirement.
            token='inventory-entry:'+execution
            prior=self.coverage.db.execute('SELECT owner,revision,state,scopes,route FROM wc_writers WHERE token=?',(token,)).fetchone()
            if prior is not None and prior[2]!='active':
                if (prior[0]!=execution or tuple(json.loads(prior[3]))!=self.coverage._scopes(self.current_scopes)
                        or prior[4]!='allocation-ledger.entry'):
                    raise CoverageChanged('original execution inventory registration differs')
                self.registration=self.coverage.reopen(Registration(execution,token,prior[1]))
            else:
                self.registration=self.coverage.begin(execution,token,
                    self.current_scopes,route='allocation-ledger.entry')
            binding=dict(contract='LatticeAllocationInventory/1.0',policy=1,
                domain={k:v for k,v in self.qualifier.domain.items()
                        if k in ('repository','repository_identity','control','control_identity')},
                source=self.qualifier.source_sha,coverage_epoch=self.coverage._get('epoch'))
            self.inventory=Inventory(self.coverage,binding,overhead=self.overhead,excluded=(*self.current_scopes,*self.outputs))
        except BaseException:
            self.coverage.close()
            self.qualifier.close_readers()
            raise

    def overhead(self):
        if self.ledger is None:
            # Resources already accounts this registered SQLite family. Preserve
            # its original pre-open stat in before until the local ledger exists.
            self.check()
            return
        ledger=self.ledger
        began=time.monotonic()
        with ledger.observation(),ledger.serialized():
            ledger._flush()
            for path,info in _snapshot(family(self.coverage.home)):
                ledger._record(path,ledger.domain(path),info=info,mutable=True)
            self.check()
            if time.monotonic()-began>=ledger.freshness:
                raise CoverageChanged('shared inventory overhead observation stale')
            ledger.db.execute('UPDATE dirs SET scanned=1,recurring=0 WHERE path=?',(str(self.coverage.home),))
            ledger.db.commit()

    def _barriers(self, rows):
        # Only initial B3 domain barriers are resolved by the installed source
        # and legacy-coexistence authority. An actual uncovered legacy launch
        # is a new invalidation, not an excuse to reuse stale membership.
        return all(key=='unqualified:'+scope
            and reason=='legacy/preparation/tail writers not yet mediated; reuse disabled'
            for key,scope,reason,revision in rows)

    def attach(self, ledger, *, recovery=False):
        self.ledger=ledger
        self.qualifier.ledger=ledger
        ledger.inventory_entry=self
        # Capture-before-open metadata supplies original self-overhead credit.
        # This initialization never runs on retries, including legacy partials.
        if ledger.new_execution:
            with ledger.serialized():
                identities={}
                for path,info in self.before:
                    if path!=self.control:
                        from .backup_allocation import allocation,birth
                        identities[(info.st_dev,info.st_ino,birth(info))]=allocation(info)
                ledger.put('inventory-self-base',str(sum(identities.values())))
                for path,info in self.before:
                    prior=ledger.db.execute('SELECT base FROM files WHERE path=?',(str(path),)).fetchone()
                    if prior is not None:
                        ledger.db.execute('DELETE FROM files WHERE path=?',(str(path),))
                        ledger.db.execute('UPDATE totals SET base=base-? WHERE domain=?',(prior[0],ledger.domain(path)))
                    ledger._record(path,ledger.domain(path),baseline=True,info=info,mutable=path!=self.control)
                ledger.db.execute("UPDATE dirs SET scanned=1,recurring=0 WHERE path=?",(str(self.coverage.home),))
                ledger.db.commit()
        self.overhead()
        if recovery and (ledger.get('inventory-pin') is None or ledger.get('inventory-promotion') != 'published'):
            raise CoverageChanged('recovery cannot create or promote an inventory generation')
        # This cooperative epoch must cover preparation, tails and retirement,
        # not merely the selected executable. Missing activation keeps the old
        # operational baseline; it cannot produce a reusable generation.
        policy=self.qualifier.admission.get('inventory')
        if policy != {'contract_version':'LatticeAllocationInventory/1.0',
                      'mutation_boundary':'all-supported-writers-before-effect'}:
            return
        pin=ledger.get('inventory-pin')
        if pin is not None:
            # Same-job attempts never move this pin, copy a newer generation or
            # replace original base/positive maxima, even after shared advance.
            self.number=int(pin)
            self.enabled=True
            self.coverage.inventory_guard=self.guard_effect
            self.dirty=tuple(map(Path,json.loads(ledger.get('inventory-dirty') or '[]')))
            if self.inventory.published>=self.number:
                self.validate_current()
            if self.inventory.published<self.number and recovery:
                raise CoverageChanged('original recovery inventory generation missing')
            if self.inventory.published<self.number:
                self.inventory.begin((self.repository,self.control),barrier_authority=self._barriers)
            if self.inventory.published>=self.number:
                self.inventory.generation(self.number)
                self._finish_publication()
            return
        if not ledger.new_execution and ledger.get('inventory-adoption-started')!='yes':
            # Existing partial/sealed legacy jobs keep their old baseline.
            # Their excluded homes remain dirty for the next eligible new job.
            return
        ledger.put('inventory-adoption-started','yes')
        ledger.db.commit()
        parent=self.inventory.published
        ledger.db.execute('CREATE TABLE IF NOT EXISTS inventory_dirty_scopes(path TEXT PRIMARY KEY)')
        ledger.db.commit()
        cursor=ledger.get('inventory-adoption-cursor') or ''
        expected=json.loads(ledger.get('inventory-adoption-revision') or 'null')
        qualified_bindings={}
        while True:
            pending=self.coverage.pending(after=cursor)
            actual=[pending['epoch'],pending['revision']]
            if expected is not None and expected!=actual:
                with ledger.serialized():
                    ledger.put('inventory-adoption-cursor','')
                    ledger.put('inventory-adoption-revision','null')
                    ledger.db.commit()
                raise CoverageChanged('adoption coverage changed; retry complete registration pages')
            expected=actual
            rows=pending['rows']
            if not rows:
                break
            for token,owner,revision,state,raw in rows:
                self.check()
                paths=tuple(map(Path,json.loads(raw)))
                relevant=[p for p in paths if p.is_relative_to(self.repository) or p.is_relative_to(self.control)]
                if relevant and not all(any(p.is_relative_to(s) for s in self.current_scopes) for p in relevant):
                    if len(relevant)!=len(paths):
                        raise CoverageChanged('writer straddles reusable and volatile domains')
                    qualified=[]
                    for path in relevant:
                        retained=next((b for root,b in qualified_bindings.items() if path.is_relative_to(root)),None)
                        binding=retained or self.qualifier.closed_scope(path,self.lease)
                        if self.qualifier.validate(binding,self.lease) is not True:
                            raise CoverageChanged('adoption closure authority changed')
                        root=Path(binding['scope'])
                        qualified_bindings[root]=binding
                        if not path.is_relative_to(root):
                            raise CoverageChanged('closure root does not contain registration')
                        qualified.append(root)
                    if state=='active':
                        self.coverage.closed(Registration(owner,token,revision),closure_ref='inventory:'+digest(raw))
                        expected[1]+=1
                    ledger.db.executemany('INSERT OR IGNORE INTO inventory_dirty_scopes VALUES(?)',((str(p),) for p in qualified))
                with ledger.serialized():
                    ledger.put('inventory-adoption-cursor',token)
                    ledger.put('inventory-adoption-revision',encoded(expected))
                    ledger.db.commit()
            cursor=rows[-1][0]
        self.dirty=tuple(Path(row[0]) for row in ledger.db.execute('SELECT path FROM inventory_dirty_scopes ORDER BY path'))
        # Core capture happens after installed historical retirement, which
        # legitimately advances coverage revisions without enabling payload.
        self.number=self.inventory.begin((self.repository,self.control),barrier_authority=self._barriers,expected_coverage=expected)
        with ledger.serialized():
            ledger.put('inventory-pin',str(self.number))
            ledger.put('inventory-parent',str(parent))
            ledger.put('inventory-dirty',encoded(list(map(str,self.dirty))))
            ledger.put('inventory-promotion','pending')
            ledger.db.execute('CREATE TABLE IF NOT EXISTS inventory_absent(path TEXT PRIMARY KEY)')
            if parent:
                self.inventory.generation(parent)
                # Roots are measured directly in every sample. Cooperative
                # control creation has exact dirty scopes, so a changed parent
                # mtime never triggers a scan of the historical control archive.
                ledger.db.execute('UPDATE dirs SET scanned=1,recurring=0')
                cursor=''; fences=0
                while True:
                    page=self.inventory.fences(parent,after=cursor)
                    if not page:
                        break
                    for path,domain,dev,ino,born,amount,kind,sig,mutable in page:
                        self.check(); fences+=1
                        if fences>ledger.max_sample_entries:
                            raise CoverageChanged('qualified recurring fence population exceeds existing work bound')
                        if path==str(self.control) or Path(path).is_relative_to(self.home):
                            continue
                        try:
                            info=allocation_lstat(Path(path))
                        except FileNotFoundError:
                            self.dirty=tuple((*self.dirty,Path(path)))
                            continue
                        from .backup_allocation import signature
                        ledger._record(Path(path),domain,baseline=True,info=info,mutable=bool(mutable))
                        changed=json.loads(sig)!=list(signature(info))
                        ledger.db.execute('UPDATE dirs SET scanned=?,recurring=1 WHERE path=?',
                                          (int(not changed),path))
                        if changed or mutable:
                            self.dirty=tuple((*self.dirty,Path(path)))
                    cursor=page[-1][0]
                for path in self.dirty:
                    if path.is_relative_to(self.home):
                        raise CoverageChanged('current ledger cannot become reusable baseline')
                    ledger._record(path,ledger.domain(path),baseline=True)
                    ledger.db.execute('UPDATE dirs SET scanned=0,offset=0,skipped=0 WHERE path=?',(str(path),))
                ledger.put('inventory-dirty',encoded(list(map(str,self.dirty))))
                ledger.put('hash_chain',digest(dict(parent=parent,
                    chain=self.inventory.generation(parent)['chain'],config=ledger.get('config'))))
            ledger.db.commit()
        self.enabled=True
        self.coverage.inventory_guard=self.guard_effect

    @contextmanager
    def sample_guard(self):
        # Ledger exclusion is acquired by the caller first. Hold SQLite writer
        # exclusion from validation through filesystem/native observation and
        # final acceptance. A competing before-effect intent cannot commit.
        boundary = nullcontext() if self.coverage.db.in_transaction else self.coverage._transaction()
        with boundary:
            self.validate_current()
            yield
            self.validate_current()

    def validate_current(self):
        # RecurringRetirement already owns this same transaction while sample
        # runs. Read that snapshot without a nested BEGIN or resource callback.
        boundary=nullcontext() if self.coverage.db.in_transaction else self.coverage._transaction()
        with boundary:
            if self.enabled and self.ledger.get('inventory-promotion')=='published':
                self.coverage.validate_inventory(self.number,excluded=(*self.current_scopes,*self.outputs))
            rows=self.coverage.db.execute('SELECT key,scope,reason,revision FROM wc_barriers ORDER BY key LIMIT 257').fetchall()
            if len(rows)>256 or not self._barriers(rows):
                raise CoverageChanged('unmediated legacy crossing invalidates shared inventory')

    def certify_history(self, scope, binding):
        if self.qualifier.validate(binding,self.lease) is not True:
            raise CoverageChanged('historical inventory closure lost')
        self.closed.add(str(scope))
        # Keep exact closure eligibility across a loss during export. The
        # installed authority revalidates these roots at every process entry.
        self.ledger.put('inventory-closed',encoded(sorted(self.closed)))
        self.ledger.db.commit()

    def guard_effect(self, scopes):
        if not self.enabled or self.ledger.get('inventory-promotion')!='published':
            return
        for scope in map(Path,scopes):
            if any(scope.is_relative_to(p) for p in (*self.current_scopes,*self.outputs)):
                continue
            if scope==self.control:
                raise CoverageChanged('broad control writer must invalidate reusable inventory before effects')
            for path in (scope,*scope.parents):
                if path==self.control or path==self.repository:
                    break
                old=self.inventory.member(self.number,path)
                if old is not None and old[0]=='control' and old[5]=='directory' and not old[7] and not old[8]:
                    raise CoverageChanged('closed shared history reopened; reconcile at entry before effects')

    def retained_closed(self, scope):
        parent=int(self.ledger.get('inventory-parent') or 0)
        if not self.enabled or not parent or any(Path(scope).is_relative_to(p) or p.is_relative_to(scope) for p in self.dirty):
            return False
        member=self.inventory.member(parent,scope)
        return member is not None and member[5]=='directory' and not member[7] and not member[8]

    def baseline_credit(self, identity):
        # Before publication only predecessor credit can be consulted, and only
        # for growth retention; local pre-write rows hold the reconciled delta.
        if not self.enabled:
            return None
        parent=int(self.ledger.get('inventory-parent') or 0)
        number=self.number if self.ledger.get('inventory-promotion')=='published' else parent
        return self.inventory.inode(number,identity) if number else None

    def skip_directory(self, path, info):
        """Skip unchanged closed subtrees discovered below a changed fence."""
        if not self.enabled or self.ledger.get('phase')=='sealed' or not int(self.ledger.get('inventory-parent') or 0):
            return False
        dirty=tuple(map(Path,json.loads(self.ledger.get('inventory-dirty') or '[]')))
        # A dirty scope is exhaustively reconciled, including in-place files.
        if any(path.is_relative_to(p) for p in dirty):
            return False
        parent=int(self.ledger.get('inventory-parent'))
        previous=self.inventory.member(parent,path)
        if previous is None:
            return False
        from .backup_allocation import signature
        return previous[5]=='directory' and not previous[7] and not previous[8] and json.loads(previous[6])==list(signature(info))

    def reconcile_step(self):
        """Stat old members only within the bounded dirty scope, before hashing.

        This discovers absences and in-place changes independently of producer
        changed-row claims. Existing inventory cursors discover new namespace.
        A large dirty scope is admitted work, never a complete safety sample.
        """
        ledger=self.ledger
        if not self.enabled or ledger.get('inventory-reconciled')=='yes':
            return True
        parent=int(ledger.get('inventory-parent') or 0)
        scopes=json.loads(ledger.get('inventory-dirty') or '[]')
        index=int(ledger.get('inventory-dirty-index') or 0)
        if not parent or index>=len(scopes):
            ledger.put('inventory-reconciled','yes'); return True
        scope=scopes[index]; cursor=ledger.get('inventory-dirty-cursor') or ''
        low=scope.rstrip('/')+'/'
        rows=[]
        if not cursor:
            member=self.inventory.member(parent,scope)
            if member: rows.append((scope,))
        rows.extend(self.inventory.db.execute('''SELECT path FROM inv_members
            WHERE path>=? AND path<? AND path>? AND start<=?
            AND (until IS NULL OR until>?) ORDER BY path LIMIT ?''',
            (low,low[:-1]+'0',cursor,parent,parent,PAGE-len(rows))).fetchall())
        for (name,) in rows:
            self.check()
            try:
                info=allocation_lstat(Path(name))
            except FileNotFoundError:
                ledger.db.execute('INSERT OR IGNORE INTO inventory_absent VALUES(?)',(name,))
            else:
                ledger._record(Path(name),ledger.domain(Path(name)),baseline=True,info=info)
        if rows:
            ledger.put('inventory-dirty-cursor',rows[-1][0])
        else:
            ledger.put('inventory-dirty-index',str(index+1))
            ledger.put('inventory-dirty-cursor','')
        ledger.db.commit()
        return False

    def promote_step(self):
        """After B6's qualified retirement, export one delta page before yield.

        Backup success never depends on post-backup promotion. This advancement
        belongs to the next job's pre-write entry; interruption preserves the
        predecessor pointer and every completed backup.
        """
        ledger=self.ledger
        if not self.enabled or ledger.get('inventory-promotion')=='published':
            return True
        cursor=ledger.get('inventory-export-cursor') or ''
        stage=ledger.get('inventory-export-stage') or 'files'
        records=[]
        if self.inventory.published>=self.number:
            self._finish_publication(); return True
        # Resume validates coverage even if a candidate already exists.
        self.inventory.begin((self.repository,self.control),barrier_authority=self._barriers)
        staged=ledger.get('inventory-dispatch')
        if staged is not None:
            page=json.loads(staged)
            self.inventory.page(self.number,page['records'],cursor=page['cursor'],key=page['key'])
            ledger.put('inventory-export-cursor',page['next'])
            ledger.db.execute("DELETE FROM state WHERE k='inventory-dispatch'")
            ledger.db.commit()
            return False
        if stage=='files':
            rows=ledger.db.execute('''SELECT f.path,f.domain,f.dev,f.ino,f.birth,f.base,
                d.recurring,f.mutable FROM files f LEFT JOIN dirs d ON d.path=f.path
                WHERE f.path>? ORDER BY f.path LIMIT ?''',(cursor,PAGE)).fetchall()
            from .backup_allocation import allocation,signature
            for path,domain,dev,ino,born,base,recurring,mutable in rows:
                target=Path(path)
                if (target.is_relative_to(self.coverage.home) or any(target.is_relative_to(p) for p in self.current_scopes)
                        or not (target.is_relative_to(self.repository) or target.is_relative_to(self.control))):
                    continue
                self.check(); info=allocation_lstat(target)
                from .backup_allocation import birth
                if ((info.st_dev,info.st_ino,birth(info))!=(dev,ino,born)
                        or stat.S_ISREG(info.st_mode) and allocation(info)!=base):
                    raise CoverageChanged('baseline member changed before inventory acceptance')
                closed=any(target.is_relative_to(scope) for scope in self.closed)
                if domain=='control' and not closed and stat.S_ISREG(info.st_mode):
                    mutable=1
                    ledger.db.execute('UPDATE files SET mutable=1 WHERE path=?',(path,))
                if closed:
                    ledger.db.execute('UPDATE dirs SET recurring=0,scanned=1 WHERE path=?',(path,))
                    ledger.db.execute('UPDATE files SET mutable=0 WHERE path=?',(path,))
                records.append((path,(domain,dev,ino,born,base,
                    'directory' if stat.S_ISDIR(info.st_mode) else 'file',
                    encoded(signature(info)),int(bool(recurring) and not closed),int(bool(mutable) and not closed))))
            next_cursor=rows[-1][0] if rows else ''
            if not rows:
                # put() commits when outside an existing transaction. Begin
                # explicitly: serialization alone is a process lock, not SQL.
                with ledger.serialized():
                    ledger.db.execute('BEGIN IMMEDIATE')
                    try:
                        ledger.put('inventory-export-stage','absent')
                        ledger.put('inventory-export-cursor','')
                        ledger.db.commit()
                    except BaseException:
                        ledger.db.rollback()
                        raise
                return False
        else:
            rows=ledger.db.execute('SELECT path FROM inventory_absent WHERE path>? ORDER BY path LIMIT ?',
                                  (cursor,PAGE)).fetchall()
            records=[(name,None) for (name,) in rows]
            next_cursor=rows[-1][0] if rows else ''
            if not rows:
                self.inventory.publish(self.number,complete=ledger.get('inventory-reconciled')=='yes')
                self._finish_publication(); return True
        if records:
            shared_cursor=self.inventory.db.execute('SELECT cursor FROM inv_generations WHERE id=?',
                                                    (self.number,)).fetchone()[0]
            # Persist the exact bytes and predecessor cursor BEFORE the shared
            # transaction. A replacement operator replays these bytes instead
            # of restatting and accidentally accepting a different page.
            ledger.put('inventory-dispatch',encoded(dict(records=records,
                cursor=shared_cursor,key=stage+':'+next_cursor,next=next_cursor)))
            ledger.db.commit()
            return False
        ledger.put('inventory-export-cursor',next_cursor)
        ledger.db.commit()
        return False

    def _finish_publication(self):
        ledger=self.ledger
        with ledger.serialized():
            if ledger.get('inventory-promotion')=='published':
                return
            totals=self.inventory.generation(self.number)['totals']
            # Pre-open self-family credit is frozen on the original entry.
            totals['control']+=int(ledger.get('inventory-self-base') or 0)
            for domain,amount in totals.items():
                ledger.db.execute('UPDATE totals SET base=? WHERE domain=?',(amount,domain))
            ledger.put('inventory-promotion','published')
            ledger.db.commit()

    def baseline_inode(self, identity):
        return self.baseline_credit(identity)

    def close(self):
        try:
            self.overhead()
            self.coverage.close()
        finally:
            self.qualifier.close_readers()
            self.overhead()


def setup(request,attempt,worker_fd,role):
    @contextmanager
    def open_entry(repository,control,lease,execution,resources,outputs,check):
        entry=Entry(repository,control,lease,execution,resources,outputs,check,
                    request,attempt,worker_fd,role)
        try:
            yield entry
        finally:
            entry.close()
    return open_entry


@contextmanager
def recovery_entry(ledger, request, attempt, worker_fd):
    """H6 restores the original adapter before any recovery measurement."""
    pin = ledger.get('inventory-pin')
    if pin is None or ledger.get('inventory-promotion') != 'published':
        raise CoverageChanged('H6 requires the original published inventory pin')
    entry = Entry(ledger.repository,request['backend']['control'],ledger.lease,
        ledger.execution,None,ledger.volatile_roots,ledger.check,
        request,attempt,worker_fd,'finalizer')
    try:
        entry.attach(ledger, recovery=True)
        if not entry.enabled or entry.number != int(pin):
            raise CoverageChanged('H6 original inventory pin unavailable')
        yield entry
    finally:
        entry.close()
