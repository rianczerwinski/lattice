"""Reuse verified immutable inodes; inventory only changed directories/new files.

The append-only index is populated only after exact closure copies/links succeed.
Native SQL-derived closure remains the membership oracle. This is accounting,
not permission to substitute a caller-provided closure or skip startup validation.
"""
from contextlib import contextmanager
import json
import os
import shutil
from pathlib import Path
import stat
import threading
import time
from .boundary20 import require, plain, digest
from .accounting26 import AllocationMonitor as NativeMonitor, FRESHNESS, MAX_ENTRIES, valid_sample


def identity(info):
    # Hardlink creation changes ctime/nlink legitimately between arms.
    return [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_blocks]


def charge(info):
    return max(info.st_size, info.st_blocks*512)


def record(index, paths):
    rows=[]
    for path in paths:
        path=plain(path);info=path.stat()
        require(stat.S_ISREG(info.st_mode), 'immutable member not regular')
        rows.append(dict(path=str(path),token=identity(info),bytes=charge(info)))
    with Path(index).open('a') as stream:
        for row in rows:stream.write(json.dumps(row,sort_keys=True)+'\n')
        stream.flush();os.fsync(stream.fileno())


class Inventory:
    """Verified immutable sum plus a bounded set of potential mutable writers.

    Only completion publication changes the immutable total during execution.
    Slow reconciliation never owns the snapshot lock across filesystem I/O.
    """
    def __init__(self, root, index=None, *, checkpoint=None, progress=lambda stage, units=1: None):
        self.root=plain(root);self.index=plain(index) if index else None
        self.offset=0;self.members={};self.inodes={};self.by_directory={};self.cache={}
        self.lock=threading.RLock();self.append_lock=threading.Lock()
        self.index_identity=None;self.verified_prefix=checkpoint['offset'] if checkpoint else 0
        self.progress=progress;self.immutable_bytes=0;self.mutable={};self.mutable_parents={};self.generation=0
        self.admitted=False;self.reconciled_generation=None;self.writer_generation=0
        self.retained_inodes=None
        self.status=dict(phase='new',cursor=None,units=0,started=None,last_progress=None,lock_wait=0)

    def checkpoint(self):
        # Cache is deliberately empty: the child performs its one bootstrap scan.
        return dict(offset=self.offset,cache={})

    def _apply(self, rows):
        # Caller holds the short state lock; no I/O and no population iteration.
        for row in rows:
            path=Path(row['path']);previous=self.members.get(path)
            require(previous in (None,row),'immutable index conflicting member')
            inode=tuple(row['token'][:2]);old=self.inodes.get(inode)
            require(old in (None,row['bytes']),'immutable inode charge drift')
            if old is None:self.immutable_bytes+=row['bytes']
            self.inodes[inode]=row['bytes'];self.members[path]=row
            self.by_directory.setdefault(path.parent,set()).add(path.name)
            if path in self.mutable:
                del self.mutable[path]
                self.mutable_parents[path.parent]-=1
        self.generation+=1

    def refresh(self):
        """Admission/bootstrap only: finite pages, with progress between pages."""
        require(not self.admitted,'ordinary index refresh forbidden; use durable completion deltas')
        if self.index is None or not self.index.exists():
            require(self.offset==0,'immutable accounting index disappeared');return
        info=self.index.stat();key=(info.st_dev,info.st_ino)
        require(self.index_identity in (None,key) and info.st_size>=self.offset,'immutable accounting index replaced or truncated')
        self.index_identity=key
        with self.index.open('rb') as stream:
            stream.seek(self.offset)
            while True:
                rows=[]
                for _ in range(256):
                    raw=stream.readline()
                    if not raw:break
                    require(raw.endswith(b'\n'),'incomplete immutable index tail; explicit reconciliation required')
                    row=json.loads(raw);path=Path(row['path']) if stream.tell()<=self.verified_prefix else plain(row['path'])
                    require(self.root in path.parents,'immutable index outside owned home')
                    require(type(row['bytes']) is int and len(row['token'])==5 and row['bytes']==max(row['token'][2],row['token'][4]*512),'invalid immutable row')
                    if stream.tell()>self.verified_prefix:
                        require(identity(path.stat())==row['token'],'immutable reuse drift: '+str(path))
                    rows.append(row)
                if not rows:break
                with self.lock:self._apply(rows);self.offset=stream.tell()
                self.progress('index-rows',len(rows))

    def register(self,path,*,sqlite=False):
        path=plain(path)
        require(self.root in path.parents,'allocating path outside owned home: '+str(path))
        paths=[path]+([Path(str(path)+s) for s in ('-journal','-wal','-shm')] if sqlite else [])
        with self.lock:
            for member in paths:
                require(member not in self.members,'write to verified immutable member: '+str(member))
                if member not in self.mutable:
                    require(len(self.mutable)<MAX_ENTRIES,'active registered writer bound exceeded')
                    self.mutable[member]=None;self.mutable_parents[member.parent]=self.mutable_parents.get(member.parent,0)+1
                    self.generation+=1;self.writer_generation+=1
        return paths

    def complete(self,index,paths):
        # Serialize appenders, not samplers. The barrier before this method is
        # CompletionBatch's native sync_checkpoint; the index fsync follows it.
        require(plain(index)==self.index,'completion index differs')
        paths=list(dict.fromkeys(map(Path,paths)))
        require(len(paths)<=1024,'completion delta exceeds bounded batch')
        with self.append_lock:
            self.status.update(phase='completion-stat',started=time.monotonic())
            rows=[]
            for path in paths:
                path=plain(path);info=path.stat()
                require(self.root in path.parents and stat.S_ISREG(info.st_mode),'invalid completion path')
                row=dict(path=str(path),token=identity(info),bytes=charge(info))
                with self.lock:previous=self.members.get(path)
                require(previous in (None,row),'immutable reuse drift: '+str(path))
                if previous is None:rows.append(row)
            if not rows:return
            self.register(index)
            self.status.update(phase='completion-index-fsync',cursor=str(index))
            with Path(index).open('a') as stream:
                for row in rows:stream.write(json.dumps(row,sort_keys=True)+'\n')
                stream.flush();os.fsync(stream.fileno());offset=stream.tell()
            self.status.update(phase='completion-publish',cursor=str(index))
            with self.lock:
                self._apply(rows);self.offset=offset
            self.status.update(phase='completion-published',last_progress=time.monotonic())

    def reconcile(self,*,initial=False):
        """Yield per entry; caller budgets each chunk independently of safety.

        Final authority requires a whole pass with no concurrent registration or
        immutable publication. Ordinary passes detect unknown allocation, but
        never acquire completion authority from a partial cursor.
        """
        with self.lock:generation=self.generation
        self.status.update(phase='reconcile',started=time.monotonic(),cursor=str(self.root),units=0)
        pending=[self.root];seen_members=0;directories=[];directory_count=0
        while pending:
            directory=pending.pop();before=directory.stat();directory_count+=1
            require(directory_count<=MAX_ENTRIES,'reconciliation directory bound exceeded')
            require(stat.S_ISDIR(before.st_mode),'reconciliation root not directory')
            directories.append((directory,identity(before)))
            with os.scandir(directory) as entries:
                for entry in entries:
                    path=Path(entry.path)
                    try:info=path.lstat()
                    except FileNotFoundError:continue
                    require(not stat.S_ISLNK(info.st_mode),'owned storage symlink: '+str(path))
                    if stat.S_ISDIR(info.st_mode):
                        require(len(pending)+directory_count<MAX_ENTRIES,'reconciliation directory bound exceeded')
                        pending.append(path)
                    else:
                        require(stat.S_ISREG(info.st_mode),'unsupported owned storage member')
                        with self.lock:known=self.members.get(path);registered=path in self.mutable
                        if known is not None:
                            require(identity(info)==known['token'],'immutable reuse drift: '+str(path));seen_members+=1
                        elif initial:self.register(path)
                        else:require(registered,'unregistered allocating path: '+str(path))
                    self.status.update(cursor=str(path),units=self.status['units']+1,last_progress=time.monotonic())
                    self.progress('reconcile-entries');yield path
        # Directory fence verification is itself chunked. A changed namespace
        # invalidates completion; it cannot be silently called complete.
        stable=True
        for directory,token in directories:
            observed=identity(directory.stat())
            with self.lock:controlled=self.mutable_parents.get(directory,0)>0
            # Registered controls replace their bounded publication slots while
            # safety is observed. Their namespace is covered by the write gate;
            # immutable-only directories must retain their exact fence.
            stable &= observed==token or (controlled and observed[:2]==token[:2])
            yield directory
        with self.lock:
            if stable and generation==self.generation:
                require(seen_members==len(self.members),'immutable member disappeared')
            complete=stable and generation==self.generation and seen_members==len(self.members)
            # Initial registration changes the generation; no writer is enabled.
            if initial:complete=stable and seen_members==len(self.members)
            self.reconciled_generation=self.generation if complete else None
        self.status.update(phase='reconciled' if complete else 'reconcile-invalidated',last_progress=time.monotonic())

    def sample(self):
        # The one admission census; never called by an ordinary safety sample.
        if not self.admitted:
            self.refresh()
            for _ in self.reconcile(initial=True):pass
            require(self.reconciled_generation==self.generation,'admission reconciliation incomplete')
            self.admitted=True
        return self.fast_named()

    def fast_named(self):
        with self.lock:paths=tuple(self.mutable);generation=self.generation
        observations=[]
        for path in paths:
            try:info=path.lstat()
            except FileNotFoundError:continue
            require(stat.S_ISREG(info.st_mode),'active writer redirected/special: '+str(path))
            observations.append((path,info))
        began=time.monotonic()
        with self.lock:
            self.status['lock_wait']=time.monotonic()-began
            require(generation==self.generation,'registered writer snapshot changed; retry measurement')
            total=self.immutable_bytes;seen=set()
            if self.retained_inodes is None:
                from .ledger23 import birth
                self.retained_inodes={(info.st_dev,info.st_ino,birth(info)):charge(info) for _,info in observations}
                for path in self.members:
                    info=path.stat()
                    require(identity(info)==self.members[path]['token'],'immutable reuse drift at growth admission')
                    self.retained_inodes[(info.st_dev,info.st_ino,birth(info))]=charge(info)
            for path,info in observations:
                inode=(info.st_dev,info.st_ino)
                if inode in self.inodes:
                    # Hardlinked aliases must match their verified immutable inode.
                    require(charge(info)==self.inodes[inode],'immutable inode charge drift')
                elif inode not in seen:seen.add(inode);total+=charge(info)
        return total,list(paths)


class AllocationMonitor(NativeMonitor):
    def __init__(self, job, roots, path, identity, save, *, inventory=None, trial=None, bootstrap=None):
        super().__init__(job,roots,path,identity,save)
        require(len(roots)==1,'one exact owned root required')
        self.inventory=inventory or Inventory(roots[0]);self.trial=trial;self.bootstrap=bootstrap
        # A separate installed sampler observes descriptors, with no shared
        # mutable JobResources registry or payload walk. Named charge is ours.
        self.probe=type(job)(directory=job.directory,max_spool_bytes=job.max_spool_bytes,deadline=job.deadline,cancel=job.cancel)
        self.phase=dict(phase='new',start=None,progress=None,publication='none')
        self.reconcile_stop=threading.Event();self.reconcile_error=None;self.final_complete=False
        self.home=self.inventory.root;self.busy=False;self.resources=job

    def sample(self):
        started=time.monotonic();self.phase.update(phase='safety-start',start=started)
        try:
            volume=check_trial_pressure(self.trial,shutil.disk_usage(self.roots[0]).free) if self.trial is not None else None
            self.phase['phase']='registered-writers'
            for attempt in range(3):
                try:
                    named,paths=self.inventory.fast_named();break
                except RuntimeError as error:
                    if 'snapshot changed' not in str(error) or attempt==2:raise
            self.phase.update(phase='anonymous-descriptors',progress=time.monotonic())
            self.probe.sample()
            require(self.probe.anonymous_error is None,'anonymous allocation unavailable')
            anonymous=max(self.probe.anonymous_bytes,self.probe.anonymous_allocated_bytes)
            value=named+anonymous
            if hasattr(self.inventory,'enforce_growth'):self.inventory.enforce_growth(anonymous)
            require(value<=self.job.max_spool_bytes,'owned_storage_budget')
            require(time.monotonic()-started<=FRESHNESS,'real safety measurement stale before publication')
            self.charge=value;self.job.retained_work_bytes=self.inventory.immutable_bytes
            self.phase.update(phase='publication',publication='started')
            self.save(self.path,dict(identity=self.identity,pid=os.getpid(),sample_started_monotonic=started,
                charged_bytes=value,anonymous_charged_bytes=anonymous,metrics=self.probe.metrics(),
                registered_writers=len(paths),immutable_bytes=self.inventory.immutable_bytes,
                reconciliation=dict(self.inventory.status),final_reconciliation=self.final_complete,
                trial_volume=volume,accounting_state='ready',error=None))
            # Publication cost is never erased by resetting the measurement time.
            require(time.monotonic()-started<=FRESHNESS,'real safety measurement stale after publication')
            self.phase.update(phase='published',publication='complete',progress=time.monotonic())
            if self.bootstrap is not None:self.bootstrap.finished=True
            self.started=started
        except Exception as error:
            self.error=error
            self.save(self.path,dict(identity=self.identity,pid=os.getpid(),sample_started_monotonic=started,
                charged_bytes=self.charge,error=dict(type=type(error).__name__,message=str(error))))
            raise

    def check(self,*,force=False):
        if self.reconcile_error is not None:raise self.reconcile_error
        super().check(force=force)

    def watch(self,path,*,tree=False):
        require(not tree,'unbounded native writer tree requires explicit coverage before launch')
        self.check();self.inventory.register(path)

    def settle(self,path):
        # Keep registered paths until immutable completion; an unlinked active
        # writer remains covered by descriptor observation. No tree settlement.
        return

    def replace(self,path):self.watch(path)
    def tick(self,*,force=False):return
    def record_anonymous(self,allocations):return

    def reconciliation_loop(self):
        try:
            while not self.reconcile_stop.is_set():
                iterator=self.inventory.reconcile()
                while not self.reconcile_stop.is_set():
                    began=time.monotonic();done=False
                    for _ in range(128):
                        try:next(iterator)
                        except StopIteration:done=True;break
                        if time.monotonic()-began>=0.02:break
                    if done:break
                    self.reconcile_stop.wait(0.01)
                iterator.close()
                self.reconcile_stop.wait(1)
        except Exception as error:self.reconcile_error=error

    @contextmanager
    def active(self):
        # Existing known files are registered once under bootstrap, not per tick.
        if not self.inventory.admitted:self.inventory.sample()
        self.inventory.register(self.path);self.inventory.register(self.path.with_name(self.path.name+'.next'))
        self.inventory.register(self.path.with_name(self.path.name+'.stacks'))
        self.sample()
        original_poll=self.job.poll;self.job.poll=self.check
        from .writer22 import writers
        from .diagnostics22 import Diagnostics
        self.thread=threading.Thread(target=self.loop,daemon=True,name='actual-safety')
        reconciler=threading.Thread(target=self.reconciliation_loop,daemon=True,name='completeness')
        diagnostics=Diagnostics(self.path.with_name(self.path.name+'.stacks'),
            lambda:dict(start=self.phase['start'],last_safety=self.started,safety=dict(self.phase),inventory=dict(self.inventory.status)),timeout=5)
        failure=None
        with diagnostics,writers(self):
            self.thread.start();reconciler.start()
            try:
                yield self
                self.check()
                self.reconcile_stop.set();reconciler.join(timeout=2)
                require(not reconciler.is_alive(),'completeness reconciliation blocked')
                # Writers are quiescent here; the safety thread keeps measuring.
                for _ in self.inventory.reconcile():self.check()
                require(self.inventory.reconciled_generation==self.inventory.generation,'final complete reconciliation required')
                self.final_complete=True
            except BaseException as error:
                failure=error;self.error=error
                raise
            finally:
                self.reconcile_stop.set();self.stop.set()
                reconciler.join(timeout=2);self.thread.join(timeout=2)
                self.job.poll=original_poll
                if self.thread.is_alive() or reconciler.is_alive():
                    if failure is None:raise RuntimeError('accounting worker did not finish')
                    failure.add_note('accounting worker did not finish before bounded join')
                if self.error is None:self.sample()
                elif failure is not None:
                    self.save(self.path,dict(identity=self.identity,pid=os.getpid(),sample_started_monotonic=self.started,
                        charged_bytes=self.charge,error=dict(type=type(failure).__name__,message=str(failure))))


def check_trial_pressure(trial, free):
    # This is shared-volume pressure, never job-exclusive allocation. Other
    # allocations can stop a trial; concurrent frees can conceal COW growth.
    require(free >= trial['floor_bytes'], 'free_floor')
    require(trial['admission_free_bytes']-free <= trial['planned_bytes'],
            'shared_volume_trial_pressure')
    return dict(free_bytes=free, net_pressure_bytes=trial['admission_free_bytes']-free,
                incremental_physical_bytes=None, basis='shared volume; not exclusive attribution')


def supervisor_policy(inventory, trial=None):
    readiness=AccountingReadiness()
    def policy(args,state,*,growth,volumes,first,final):
        threshold=max(args.free_floor,args.admit_free) if first else args.free_floor
        require(all(v['free_bytes']>=threshold for v in volumes), 'admission_free_floor' if first else 'free_floor')
        if trial is not None:
            require(bool(volumes), 'trial volume observation missing')
            for volume in volumes:check_trial_pressure(trial,volume['free_bytes'])
        named,_=inventory.sample();owned=named
        if 'launched_at' in state and (args.accounting.exists() or final or time.monotonic()-state['launched_at']>FRESHNESS):
            item=readiness.read(args,final=final and not hasattr(inventory,'binding'))
            if hasattr(inventory,'binding'):
                owned=named+item['anonymous_charged_bytes']
            else:
                owned=max(named+item['anonymous_charged_bytes'],item['charged_bytes'])
        if hasattr(inventory,'enforce_growth'):inventory.enforce_growth(owned-named)
        require(owned<=args.bytes, 'owned_storage_budget')
        if final and hasattr(inventory,'binding'):
            require(inventory.reconciled_generation==inventory.generation,'final complete reconciliation required')
        return owned
    def enforce_fresh(args,state):
        readiness.enforce_fresh(args,state)
        if hasattr(inventory,'binding') and 'launched_at' in state:
            sample=inventory.last
            require(sample is not None and 0<=time.monotonic()-sample['started_monotonic']<=FRESHNESS,
                    'independent parent safety observation stale or missing')
    policy.enforce_fresh=enforce_fresh
    return policy


class AccountingReadiness:
    """One reader shared by both supervisor threads; bootstrap cannot finish a unit."""
    def __init__(self):
        self.lock=threading.Lock()
        self.ready=False
        self.units=None
        self.at=None

    def read(self,args,*,final=False):
        with self.lock:
            item=valid_sample(args.accounting,args.accounting_identity,time.monotonic())
            phase=item.get('accounting_state')
            require(phase in ('bootstrap','ready'), 'owned accounting readiness missing or invalid')
            if phase=='bootstrap':
                require(not self.ready and not final, 'owned accounting bootstrap is not ready')
                require(item.get('named_charge_basis')=='supervisor live inventory', 'bootstrap named accounting unavailable')
                units=item.get('progress_units');at=item['sample_started_monotonic']
                require(type(units) is int and units>=0 and bool(item.get('progress_stage')), 'bootstrap progress invalid')
                if self.units is not None:
                    require(units>=self.units and (units!=self.units or at==self.at), 'bootstrap accounting refreshed without progress')
                self.units,self.at=units,at
            else:
                self.ready=True
                if final:require(item.get('final_reconciliation') is True,'final complete reconciliation required')
            require(item['charged_bytes']<=args.bytes, 'owned_storage_budget')
            return item

    def enforce_fresh(self,args,state):
        if 'launched_at' not in state:return
        if not args.accounting.exists() and time.monotonic()-state['launched_at']<=FRESHNESS:return
        self.read(args)


class BootstrapAccounting:
    """Actual progress and anonymous sampling while the parent owns named accounting.

    No heartbeat thread: a blocked read or reconstruction stops publication and
    expires under the unchanged supervisor freshness limit. Work dispatch waits
    for AllocationMonitor's complete first inventory/sample and ready record.
    """
    def __init__(self,job,root,path,identity,save,*,trial=None):
        self.job,self.root,self.path,self.identity,self.save=job,root,path,identity,save
        self.trial=trial;self.units=0;self.last=None;self.finished=False;self.stage='new';self.began=time.monotonic()

    def advance(self,stage,units=1):
        if self.finished:return
        self.stage=stage;self.units+=units
        now=time.monotonic()
        require(self.job.deadline is None or now<self.job.deadline, 'online capture deadline exceeded')
        if self.job.cancel is not None and self.job.cancel():raise InterruptedError('online capture cancelled')
        if self.last is not None and now-self.last<1:return
        volume=check_trial_pressure(self.trial,shutil.disk_usage(self.root).free) if self.trial is not None else None
        charge=self.job.sample()
        require(self.job.anonymous_error is None, 'anonymous allocation unavailable')
        require(charge<=self.job.max_spool_bytes, 'owned_storage_budget')
        self.save(self.path,dict(identity=self.identity,pid=os.getpid(),sample_started_monotonic=now,
            accounting_state='bootstrap',named_charge_basis='supervisor live inventory',
            progress_stage=stage,progress_units=self.units,charged_bytes=charge,
            anonymous_charged_bytes=max(self.job.anonymous_bytes,self.job.anonymous_allocated_bytes),
            metrics=self.job.metrics(),trial_volume=volume,error=None))
        self.last=now

    def verify_files(self,files):
        for path,expected in files.items():
            require(digest(path,lambda:self.advance('bound-input-blocks'))==expected, 'bound input drift: '+path)
            self.advance('bound-input-files')

    def verify_index(self,index,expected):
        require((digest(index,lambda:self.advance('index-hash-blocks')) if index.exists() else None)==expected,
                'immutable index admission drift')

    @contextmanager
    def active(self):
        self.advance('starting',0)
        try:
            yield self
            require(self.finished, 'owned accounting bootstrap is not ready')
        except BaseException as error:
            if not self.finished:
                try:
                    self.save(self.path,dict(identity=self.identity,pid=os.getpid(),accounting_state='bootstrap',
                        sample_started_monotonic=time.monotonic(),error=dict(type=type(error).__name__,message=str(error))))
                except Exception as publication:
                    error.add_note('bootstrap failure publication unavailable: '+repr(publication))
            raise
