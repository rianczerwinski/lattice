"""Exact successful-backup disposal under a separately prepaid control arena.

No capture, native command, ledger rewrite, cross-scope drain or deletion credit.
SQLite PERSIST retains journal maxima; memory temporary tables avoid unnamed
disk spills. Intent precedes effects; catalog checkpoints reconcile lost owners.
"""
from contextlib import closing
import copy
import json
import os
from pathlib import Path
import resource
import sqlite3
import stat
import sys
import time

from .finalization_tail import Tail, read, completed, SLOT
from .backup_allocation import allocation, birth
from .file_birth import lstat as allocation_lstat, fstat as allocation_fstat
from .durability import sync_file
from .native_settlement import source, bounded_read, digest
from .snapshot_index import SnapshotCancelled, SnapshotResourceRefusal

CONTRACT = 'LatticePayloadRetirement/1.0'
MAX_SECONDS = 10
MAX_PLAN = 4096
MAX_EFFECTS = 256
# Match the finalizer's original observation interval; a unit's ten-second
# deadline does not make an older resource sample usable for a new effect.
OBSERVATION_SECONDS = 6


def arena_ref(path):
    return dict(ref=str(path),sha256=digest(bounded_read(path,limit=2*SLOT)))


def status(home, attempt_id):
    home = Path(home)
    launch = source(home/'attempts'/attempt_id/'launch.json')[1]
    if launch.get('lifetime_route') != 'launchd-foreground-v1':
        from .backup_worker import _read
        old = home/'payload-retirement.json'
        return _read(old) if old.exists() else dict(state='pending')
    path = Path(home)/'attempts'/attempt_id/'payload-retirement.bin'
    if not path.exists():
        return dict(state='pending', phase='not-started', continuation='resume')
    record = read(path)
    body = record['body']
    if (body['request'] != source(Path(home)/'request.json')[0]
            or body['attempt_id'] != attempt_id or body.get('contract_version') != CONTRACT):
        raise OSError('payload retirement status binding differs')
    return dict(body.get('result') or {}, phase=body['phase'],
        state='retired' if body['phase']=='complete' else 'pending',
        failure=body.get('failure'), sequence=record['sequence'],
        resources=body.get('resources'), continuation='complete' if body['phase']=='complete' else 'resume',
        consumed=body.get('consumed',0), effect_intent=body.get('effect_intent'),
        elapsed_seconds=body.get('elapsed_seconds',0),failure_history=body.get('failure_history',[]),
        accounting='retained inode maxima; no deletion credit')


def cancellation_flag(home,attempt_id,body,*,write=None):
    path=Path(home)/'attempts'/attempt_id/'payload-retirement-cancel.bin'
    expected=body['cancel_identity']
    fd=os.open(path,(os.O_RDWR if write is not None else os.O_RDONLY)|os.O_NOFOLLOW)
    try:
        info=allocation_fstat(fd)
        if ([info.st_dev,info.st_ino,birth(info)]!=expected['identity']
                or not stat.S_ISREG(info.st_mode) or info.st_size!=4096
                or allocation(info)>expected['charge']):
            raise OSError('payload retirement cancellation allocation/identity differs')
        value=os.pread(fd,1,0)
        if value not in (b'0',b'1'):
            raise OSError('payload retirement cancellation flag invalid')
        if write is not None:
            if os.pwrite(fd,write,0)!=1:
                raise OSError('short payload retirement cancellation write')
            sync_file(fd)
            if allocation(os.fstat(fd))>expected['charge']:
                raise OSError('payload retirement cancellation exceeded prepaid allocation')
        return value==b'1'
    finally:
        os.close(fd)


def cancel(home,attempt_id):
    path=Path(home)/'attempts'/attempt_id/'payload-retirement.bin'
    body=read(path)['body']
    if body['request']!=source(Path(home)/'request.json')[0] or body['attempt_id']!=attempt_id:
        raise OSError('payload retirement cancellation binding differs')
    if body['phase']=='complete' or 'cancel_identity' not in body:
        return 'retirement complete or not yet admitted'
    cancellation_flag(home,attempt_id,body,write=b'1')
    return 'payload retirement cancellation requested; backup success retained'


class Arena(Tail):
    def __init__(self, home, attempt_id, predecessor):
        super().__init__(home, attempt_id, name='payload-retirement.bin')
        try:
            self.seed(predecessor)
        except BaseException:
            self.close()
            raise

    def seed(self, predecessor):
        if not self.body.get('retirement_seed'):
            # No effects are admitted before this import is synchronized. Loss
            # during initialization reuses the arena and imports the same seed.
            self.body.update(contract_version=CONTRACT, phase='intent',
                members=copy.deepcopy(predecessor['members']),
                historical_extra=max(0,predecessor['result']['resources']['growth_bytes']-
                    predecessor['arena_charge']-sum(max(0,r['amount']-r['base']) for r in predecessor['members'].values())),
                retirement_seed=arena_ref(self.attempt/'finalizer-tail.bin'),
                consumed=0, effect_intent=None, elapsed_seconds=0)
            self.measure([self.attempt/'finalizer-tail.bin'])
        elif self.body['retirement_seed'] != arena_ref(self.attempt/'finalizer-tail.bin'):
            raise OSError('closed finalizer changed during payload retirement')

    def total(self):
        return super().total()+self.body.get('historical_extra',0)


class CatalogConnection(sqlite3.Connection):
    """Retain the journal before commit/close can zero its recovery header.

    PERSIST plus journal_size_limit=-1 forbids journal unlink/truncation in the
    connected phase. Measure before opening too: hot recovery can discard the
    preceding owner's journal. No other connection writes under exclusion.
    """
    def commit(self):
        self.owner.observe()
        super().commit()
        self.owner.observe()

    def close(self):
        try:
            self.owner.observe()
        finally:
            try:
                super().close()
            finally:
                self.owner.observe()


class Retirement:
    def __init__(self, request, home, lease, worker_fd, *, resume=False):
        from .backup_repository import successful_receipt
        self.request, self.home, self.lease, self.worker_fd = request, Path(home), lease, worker_fd
        found = successful_receipt(request,self.home)
        if found is None:
            raise OSError('payload retirement requires committed successful receipt')
        self.success, self.receipt = found
        self.attempt_id = self.success['attempt_id']
        self.attempt = self.home/'attempts'/self.attempt_id
        predecessor = completed(self.home,self.attempt_id)
        if predecessor is None or not predecessor['result'].get('success_published'):
            raise OSError('payload retirement requires independently closed finalizer')
        self.started = time.monotonic()
        self.deadline = self.started+min(MAX_SECONDS,request['limits']['wall_seconds'])
        self.catalog = Path(request['backend']['control'])/'payload-scratch.sqlite3'
        self.arena = None
        self.validate()
        self.arena = Arena(self.home,self.attempt_id,predecessor)
        authority = dict(success=source(self.home/'native-success.json')[0],
            receipt=source(self.attempt/'result.json')[0], request=source(self.home/'request.json')[0],
            scope='backup-'+request['job_id'])
        old = self.arena.body.get('authority')
        if old is not None and old != authority:
            raise OSError('payload retirement immutable authority changed')
        if old is None:
            self.arena.body['authority'] = authority
            self.arena.save()
        if self.arena.body['phase']!='complete':
            if 'cancel_identity' not in self.arena.body:
                flag=self.attempt/'payload-retirement-cancel.bin'
                if not flag.exists():
                    self.arena.atomic(flag,b'0'*4096,immutable=True)
                info=allocation_lstat(flag)
                self.arena.body['cancel_identity']=dict(identity=[info.st_dev,info.st_ino,birth(info)],charge=allocation(info))
                self.arena.save()
            if resume and cancellation_flag(self.home,self.attempt_id,self.arena.body):
                self.arena.body['phase']='resume-intent'
                self.arena.body['resume_count']=self.arena.body.get('resume_count',0)+1
                self.arena.save()
                cancellation_flag(self.home,self.attempt_id,self.arena.body,write=b'0')

    def validate(self):
        import fcntl
        from .backup_repository import successful_receipt
        self.lease.validate(self.request['backend']['repository'])
        opened = os.fstat(self.worker_fd)
        named = (self.home.parent/'worker.lock').stat()
        if not stat.S_ISREG(opened.st_mode) or (opened.st_dev,opened.st_ino)!=(named.st_dev,named.st_ino):
            raise OSError('payload retirement worker exclusion changed')
        fcntl.flock(self.worker_fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
        if successful_receipt(self.request,self.home) != (self.success,self.receipt):
            raise OSError('payload retirement current successful receipt changed')
        if (self.attempt/'cancel.json').exists():
            raise SnapshotCancelled('payload retirement cancelled; backup success retained')
        if self.arena is not None and 'cancel_identity' in self.arena.body and cancellation_flag(self.home,self.attempt_id,self.arena.body):
            raise SnapshotCancelled('payload retirement cancelled; explicit resume continues cleanup')
        from .backup_worker import _check_runtime_binding
        _check_runtime_binding(self.request)
        # Receipt verification is independent of source availability. Retirement
        # never reopens or modifies the source store or revalidates capture.

    def observe(self):
        arena = self.arena
        if arena is None:
            return
        observed_at = time.monotonic()
        # Only these mutable controls participate. Useful payload/history bytes
        # remain governed by the frozen predecessor; no recursive history walk.
        arena.measure([self.catalog,Path(str(self.catalog)+'-journal'),Path(str(self.catalog)+'-wal'),Path(str(self.catalog)+'-shm')])
        for path in (self.home,self.attempt,Path(self.request['backend']['control'])):
            info = allocation_lstat(path)
            if not stat.S_ISDIR(info.st_mode) or path.resolve()!=path:
                raise OSError('payload retirement control directory redirected')
            key = json.dumps([info.st_dev,info.st_ino,birth(info)],separators=(',',':'))
            row = arena.body['members'].setdefault(key,dict(amount=0,base=0,domain='control'))
            row['amount'] = max(row['amount'],allocation(info))
        rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        arena.body['rss_highwater'] = max(arena.body.get('rss_highwater',0),int(rss if sys.platform=='darwin' else rss*1024))
        arena.body['resources'] = dict(growth_bytes=arena.total(),rss_highwater=arena.body['rss_highwater'])
        arena.save()
        self.observation_started = observed_at

    def effect_ready(self):
        """Consume the original observation after all pre-effect persistence.

        Authority checks can themselves block on durable receipt adoption. The
        clock is checked after those reads, without a new observation or write.
        """
        self.validate()
        now = time.monotonic()
        if now-self.observation_started >= OBSERVATION_SECONDS:
            raise SnapshotResourceRefusal('payload retirement original observation stale before effect')
        if now >= self.deadline:
            raise SnapshotResourceRefusal('payload retirement unit time budget exhausted; resume')

    def check(self):
        self.validate()
        self.observe()
        self.arena.check_policy()
        if time.monotonic()>=self.deadline:
            raise SnapshotResourceRefusal('payload retirement unit time budget exhausted; resume')
        maximum = self.request['limits'].get('max_rss_bytes')
        if maximum is not None and self.arena.body['rss_highwater']>maximum:
            raise SnapshotResourceRefusal('payload retirement RSS budget exceeded')

    def connect(self):
        self.check()  # Capture an interrupted journal before SQLite recovery.
        if self.catalog.is_symlink() or not self.catalog.is_file():
            raise OSError('retirement requires existing exact payload catalog')
        db = sqlite3.connect(self.catalog,timeout=0.1,factory=CatalogConnection)
        db.owner = self
        try:
            mode = db.execute('PRAGMA journal_mode=PERSIST').fetchone()[0]
            if mode.lower() != 'persist':
                raise OSError('payload retirement requires retained SQLite journal')
            db.executescript('PRAGMA synchronous=FULL; PRAGMA fullfsync=ON; PRAGMA journal_size_limit=-1; PRAGMA temp_store=MEMORY; PRAGMA cache_size=-2048;')
            page = db.execute('PRAGMA page_size').fetchone()[0]
            cap = self.request['capture_limits'].get('max_spool_bytes',64*1024**2)
            db.execute('PRAGMA max_page_count='+str(max(1,cap//page)))
            self.sql_error = None
            def progress():
                try:
                    if time.monotonic()>=self.deadline:
                        raise SnapshotResourceRefusal('payload retirement SQL budget exhausted; resume')
                    maximum=self.request['limits'].get('max_rss_bytes')
                    rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
                    if maximum is not None and (rss if sys.platform=='darwin' else rss*1024)>maximum:
                        raise SnapshotResourceRefusal('payload retirement SQL RSS budget exceeded')
                    return 0
                except Exception as error:
                    self.sql_error=error
                    return 1
            db.set_progress_handler(progress,100)
            self.observe()
            return db
        except BaseException:
            db.close()
            raise

    def before_effect(self, name):
        self.check()
        self.arena.body.update(phase='disposing',effect_intent=name)
        self.arena.save()  # Intent is durable before unlink or rmdir.

    def after_checkpoint(self, count):
        self.observe()
        self.arena.body['consumed'] += count
        self.arena.body['effect_intent'] = None
        self.arena.save()

    def run(self):
        from .payload_scratch import PayloadScratch
        from .backup_repository import payload_binding
        arena=self.arena
        if arena.body['phase']=='complete':
            return arena.body['result']
        self.check()
        try:
            with closing(PayloadScratch(self.request['backend']['repository'],self.request['backend']['control'],
                    'backup-'+self.request['job_id'],payload_binding(self.request),self.lease,retirement=self)) as scratch:
                scratch.authorize(self.success)
                result=scratch.retire(max_paths=MAX_EFFECTS,max_seconds=max(0,self.deadline-time.monotonic()),max_plan_entries=MAX_PLAN)
        except sqlite3.Error as error:
            if getattr(self,'sql_error',None) is not None:
                raise self.sql_error from error
            raise
        self.check()  # Catalog and journal are closed before final acceptance.
        arena.body.update(result=result,failure=None,phase='complete' if result['state']=='retired' else 'pending')
        arena.body['elapsed_seconds'] += time.monotonic()-self.started
        arena.save()  # Prepaid overwrite, no observer after the last writer.
        return result


def _retire_owned(request,home,lease,*,worker_fd,resume=False):
    """One bounded synchronous owner unit; explicit resume continues its intent."""
    session=Retirement.__new__(Retirement)
    session.arena=None
    try:
        Retirement.__init__(session,request,home,lease,worker_fd,resume=resume)
        return session.run()
    except Exception as error:
        if session.arena is None:
            raise  # No arena admitted; status remains pending, cause to caller.
        if session.arena.body['phase']!='complete':
            session.observe()
            failure=dict(type=type(error).__name__,message=str(error)[:8192])
            history=session.arena.body.setdefault('failure_history',[])
            if not history or history[-1]!=failure:
                history.append(failure)
            session.arena.body.update(phase='pending',failure=failure)
            session.arena.save()
        # Cleanup cannot revoke an independently committed backup success.
        return dict(state='pending',error=dict(type=type(error).__name__,message=str(error)),continuation='resume')
    finally:
        if session.arena is not None:
            session.arena.close()


def child(home, worker_fd, repository_fd, *, resume=False):
    """Dedicated allocator scope. Inherited live descriptions remain exclusion.

    Parent death can lose this active unit, never a preceding catalog commit.
    No descendant/native command is dispatched from this owner.
    """
    from .backup_worker import _sqlite_heap_budget, WorkerLimits, _check_runtime_binding
    from .repository_operation import OperationLease
    request=source(Path(home)/'request.json')[1]
    _check_runtime_binding(request)
    _sqlite_heap_budget(WorkerLimits(**request['limits']))
    lease=OperationLease.inherited(request['backend']['repository'],repository_fd)
    return _retire_owned(request,Path(home),lease,worker_fd=worker_fd,resume=resume)


def retire(request,home,lease,*,worker_fd,resume=False):
    """Wait for one bounded dedicated owner; never alter a shared SQLite heap.

    No launcher publications or temporary files. Child diagnostics/checkpoints
    live in its prepaid arena; small stdout reports pre-admission refusals.
    Loss of the caller leaves exclusion held by the child until it exits.
    """
    from . import backup_worker as worker
    from .backup_repository import successful_receipt
    found=successful_receipt(request,Path(home))
    if found is None:
        raise OSError('payload retirement lacks successful receipt')
    lease.validate(request['backend']['repository'])
    result=worker.subprocess.run([sys.executable,'-B','-m','lattice.payload_retirement',
        str(home),str(worker_fd),str(lease.fd),'resume' if resume else 'continue'],stdin=worker.subprocess.DEVNULL,
        stdout=worker.subprocess.PIPE,stderr=worker.subprocess.DEVNULL,
        pass_fds=(worker_fd,lease.fd),close_fds=True,env=request['environment'],
        timeout=MAX_SECONDS+30,check=False)
    raw=result.stdout
    if len(raw)>16384:
        raise OSError('payload retirement child result exceeds control bound')
    value=json.loads(raw)
    if not isinstance(value,dict) or value.get('state') not in {'retired','pending'}:
        raise OSError('payload retirement child result differs')
    retained=status(home,found[0]['attempt_id'])
    if value['state']=='retired' and retained['state']!='retired':
        raise OSError('payload retirement child claimed uncommitted completion')
    if result.returncode!=0:
        return dict(state='pending',error=value.get('error') or dict(type='ChildExit',message=str(result.returncode)),continuation='resume')
    return value


import asyncio
import logging
from pathlib import Path
import sqlite3
import sys
import time

from . import backup_worker as worker
from .canonical import strict_json_loads
from .payload_scratch import PayloadScratch
from .repository_operation import operation


log = logging.getLogger(__name__)
# Shorter than the existing ten-second foreground opportunity. Entry/path caps
# also bound fast filesystems; time remains cooperative, not a syscall timeout.
UNIT_SECONDS = 1
UNIT_ENTRIES = 4096
YIELD_SECONDS = 1
IDLE_SECONDS = 30
ERROR_SECONDS = 60


def installed_configuration(data_root, configuration=None):
    if configuration is not None:
        from .backup_operator import configuration as load
        _, operator = load(configuration)
        if Path(operator['source']).resolve() != Path(data_root).resolve():
            raise ValueError('retirement configuration source differs from service root')
        return operator
    from .scheduled_settings import resolve
    runtime = Path(sys.prefix).parent
    if not (runtime / 'scheduled-backup.json').exists() and not (runtime / 'runtime.json').exists():
        return None  # Ordinary development/unconfigured service.
    return resolve(data_root=data_root).operator


def _continuation_state(progress):
    if progress.get('error'):
        return 'failed'
    if progress['state'] == 'awaiting-success':
        return 'awaiting-success'
    return 'pending'


def _advance_catalog(config, after=''):
    """One fair scope visit, under the same native operation lease as owners."""
    backend = config.get('backend', {})
    if backend.get('kind') != 'restic-online-v1':
        return {'state': 'disabled'}
    repository, control = Path(backend['repository']), Path(backend['control'])
    catalog = control / 'payload-scratch.sqlite3'
    try:
        with operation(repository) as lease:
            if catalog.is_symlink():
                raise OSError('redirected payload catalog')
            if not catalog.exists():
                return {'state': 'idle'}
            with closing(sqlite3.connect(catalog.as_uri() + '?mode=ro', uri=True)) as db:
                # Round robin includes acknowledgment-loss backup scopes. Failed
                # or awaiting-success scopes cannot starve another scope.
                row = db.execute('''SELECT id,binding FROM scopes WHERE
                    (authority IS NOT NULL OR id LIKE 'backup-%' OR id LIKE 'batch-%') AND
                    (EXISTS(SELECT 1 FROM roots WHERE scope=id AND ready=1 AND planned=0) OR
                     EXISTS(SELECT 1 FROM paths WHERE scope=id AND done=0))
                    ORDER BY CASE WHEN id>? THEN 0 ELSE 1 END,id LIMIT 1''', (after,)).fetchone()
            if row is None:
                result = {'state': 'idle', 'observed_epoch': time.time()}
                worker._atomic(control / 'scheduled-retirement.json', result)
                return result
            scope, raw = row
            binding = strict_json_loads(raw)
            if scope.startswith('backup-') and binding.get('contract_version') != 'LatticeVerifierWorkspace/1.0':
                from .backup_repository import payload_binding, retire_success, successful_receipt
                home = worker.BackupWorker(Path(config['control_root'])).home(scope[7:])
                request = worker._read(home/'request.json')
                if (Path(request['backend']['repository']).resolve() != repository.resolve()
                        or Path(request['backend']['control']).resolve() != control.resolve()
                        or payload_binding(request) != binding):
                    raise OSError('retirement worker/catalog binding differs')
                attempt_id = worker._read(home/'status.json').get('attempt_id')
                launch = worker._read(home/'attempts'/attempt_id/'launch.json') if attempt_id else {}
                if launch.get('lifetime_route') == 'launchd-foreground-v1':
                    return dict(state='managed-ready',scope=scope,home=str(home),
                        request=source(home/'request.json')[0],binding=binding)
            home = None
            with closing(PayloadScratch(repository, control, scope, strict_json_loads(raw), lease)) as scratch:
                try:
                    verifier = strict_json_loads(raw).get('contract_version') == 'LatticeVerifierWorkspace/1.0'
                    if scope.startswith('backup-') and not verifier:
                        from .backup_repository import successful_receipt, payload_binding
                        home = worker.BackupWorker(Path(config['control_root'])).home(scope[7:])
                        request = worker._read(home / 'request.json')
                        if (Path(request['backend']['repository']).resolve() != repository.resolve()
                                or Path(request['backend']['control']).resolve() != control.resolve()
                                or payload_binding(request) != strict_json_loads(raw)):
                            raise OSError('retirement worker/catalog binding differs')
                        found = successful_receipt(request, home)
                        if found is not None:
                            scratch.authorize(found[0])
                        elif scratch.status()['state'] != 'awaiting-success':
                            raise OSError('authorized payload lost its durable worker receipt')
                    elif scope.startswith('batch-'):
                        from .backup_repository import bind
                        binding = strict_json_loads(raw)
                        # Operator settings omit derived identity. Resolve it under
                        # this lease without native probes or baseline selection.
                        configured = bind(backend, Path(config['source']),
                            operation_lease=lease, select_baseline=False)
                        if binding['repository_id'] != configured['repository_id']:
                            raise OSError('retirement admission repository differs')
                        receipt = control / ('batch-'+binding['unit']) / 'receipt.json'
                        if receipt.exists() or scratch.status()['state'] != 'awaiting-success':
                            scratch.authorize_admission()
                    progress = scratch.status()
                    if progress['state'] != 'awaiting-success':
                        progress = scratch.retire(max_seconds=UNIT_SECONDS,
                            max_plan_entries=UNIT_ENTRIES, max_paths=UNIT_ENTRIES)
                        scratch.db.execute('UPDATE failures SET detail=NULL WHERE scope=?', (scope,))
                        scratch.db.commit()
                        progress = scratch.status()
                except Exception as error:
                    scratch.db.execute('INSERT OR REPLACE INTO failures VALUES(?,?)',
                        (scope, type(error).__name__ + ': ' + str(error)))
                    scratch.db.commit()
                    progress = scratch.status()
                if home is not None:
                    worker._atomic(home / 'payload-retirement.json', progress)
            result = {'state': _continuation_state(progress),
                      'scope': scope, 'progress': progress, 'observed_epoch': time.time(),
                      'unit_seconds': UNIT_SECONDS, 'unit_entries': UNIT_ENTRIES}
            worker._atomic(control / 'scheduled-retirement.json', result)
            return result
    except BlockingIOError:
        return {'state': 'contended', 'observed_epoch': time.time()}


def advance(config, after=''):
    """Release selection exclusion, then acquire worker -> repository order."""
    selected = _advance_catalog(config, after)
    if selected['state'] != 'managed-ready':
        return selected
    from .recovered_quiescence import worker_ownership
    from .backup_repository import successful_receipt, retire_success, payload_binding
    home = Path(selected['home'])
    backend = config['backend']
    try:
        with worker_ownership(Path(config['control_root'])/'worker.lock') as owner, operation(backend['repository']) as lease:
            actual, request = source(home/'request.json')
            if actual != selected['request'] or payload_binding(request) != selected['binding']:
                raise OSError('managed retirement selection changed before ownership')
            found = successful_receipt(request,home)
            progress = (dict(state='awaiting-success') if found is None else
                retire_success(request,home,lease,worker_fd=owner.fd))
            # The arena owns all managed telemetry; no post-owner file writes.
            return dict(state=_continuation_state(progress),
                scope=selected['scope'],progress=progress,observed_epoch=time.time())
    except BlockingIOError:
        return dict(state='contended',scope=selected['scope'],observed_epoch=time.time())


class RetirementLoop:
    """Service lifecycle adapter; publication owners track actual thread exit."""
    def __init__(self, data_root, owners, *, held=None, configuration=None):
        self.data_root, self.owners = data_root, owners
        self.configuration = configuration
        self.held = held
        self.status = {'state': 'starting'}
        self.task = None

    def start(self):
        self.task = asyncio.create_task(self.run())

    def _advance(self, config, after):
        # Register actual ownership before checking the service maintenance gate.
        # No service writer is held while the payload unit runs.
        if self.held is not None and self.held():
            return {'state': 'held'}
        return advance(config, after)

    async def stop(self):
        # Cancellation stops scheduling. Shielding leaves the current bounded
        # unit registered until it really settles; never release a live lease.
        if self.task is not None:
            self.task.cancel()
            try:
                await self.task
            except asyncio.CancelledError:
                pass

    async def run(self):
        config, after = None, ''
        while True:
            try:
                if config is None:
                    config = await asyncio.to_thread(installed_configuration, self.data_root, self.configuration)
                if config is None:
                    self.status = {'state': 'disabled'}
                else:
                    loop = asyncio.get_running_loop()
                    work = self.owners.start('payload-retirement',
                        lambda: loop.run_in_executor(None, self._advance, config, after))
                    # Observe a late failure even if shutdown cancels our waiter.
                    def settled(done):
                        if not done.cancelled() and done.exception() is not None:
                            log.error('payload retirement unit failed: %s', done.exception())
                    work.add_done_callback(settled)
                    self.status = await asyncio.shield(work)
                    after = self.status.get('scope', after)
            except Exception as error:
                self.status = {'state': 'failed', 'error': type(error).__name__ + ': ' + str(error)}
                log.warning('payload retirement continuation: %s', self.status['error'])
            state = self.status['state']
            delay = ERROR_SECONDS if state == 'failed' else YIELD_SECONDS if state == 'pending' else IDLE_SECONDS
            self.status = {**self.status, 'next_opportunity_seconds': delay}
            await asyncio.sleep(delay)


if __name__=='__main__':
    try:
        if sys.argv[4] not in {'resume','continue'}:
            raise ValueError('explicit retirement mode required')
        result=child(Path(sys.argv[1]),int(sys.argv[2]),int(sys.argv[3]),resume=sys.argv[4]=='resume')
        code=0
    except Exception as error:
        result=dict(state='pending',error=dict(type=type(error).__name__,message=str(error)[:8192]),continuation='resume')
        code=75
    print(json.dumps(result,separators=(',',':')))
    raise SystemExit(code)
