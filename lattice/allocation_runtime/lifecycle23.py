"""Lifecycle seams over the existing catalog, group observer and guardian.

A prelaunch group snapshot permits only independently pinned existing members
at completion. It does not confer ownership or allow descendants to detach.
"""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from .boundary20 import require, plain
from .group_observation17 import observe_group, FRESHNESS
from .ledger23 import native_unlinked, native_observation_window
from .writer22 import atomic_json


def group_snapshot(pgid):
    value = observe_group(pgid)
    require(not value['errors'], 'native group observation unavailable: '+repr(value))
    return {row['pid']: row['identity'] for row in value['processes']}


class Completion:
    def __init__(self, catalog, home, pgid, *, snapshot=group_snapshot, descriptors=native_unlinked):
        self.catalog, self.home, self.pgid = catalog, Path(home), pgid
        self.snapshot, self.descriptors = snapshot, descriptors
        with native_observation_window(FRESHNESS):
            self.allowed = snapshot(pgid)
        require(pgid in self.allowed and os.getpid() in self.allowed, 'owning guardian/worker absent')
        catalog.admit_cohort([self.home/name for name in ('allocation-lsof.out','allocation-lsof.err','settlement.json','settlement.json.next')])
        self.finished = False

    def observe(self, pid, pgid, home):
        require(pgid == self.pgid and Path(home) == self.home, 'completion registration differs')
        with native_observation_window(FRESHNESS) as remaining:
            observed = self.snapshot(pgid)
            context = repr(dict(pid=pid,pgid=pgid,allowed=self.allowed,observed=observed))
            require(pid not in observed, 'reaped child still present in owned group; '+context)
            require(all(self.allowed.get(p) == identity for p,identity in observed.items()),
                    'native descendants not settled or group identity changed; '+context)
            evidence = self.descriptors(pgid,home)
            require(evidence['state'] == 'observed-no-open-unlinked', 'native descriptor settlement unavailable')
            # Retain the independently observed membership and descriptor evidence.
            value = dict(settled=True,pid=pid,pgid=pgid,allowed=self.allowed,observed=observed,
                         descriptors=evidence,observed_monotonic=time.monotonic())
            remaining()
            atomic_json(self.home/'settlement.json',value)
            return value

    def launch(self, command, **kwargs):
        """Keep the exact exec PID alive until its registration is committed.

        Popen's exec-error pipe cannot stop a fast target from exiting before
        registration. This same-group trampoline waits for one release byte;
        owner loss/failed registration closes the pipe and cannot run the target.
        execve preserves PID/start identity, group and inherited ownership FDs.
        """
        require(not hasattr(self, 'process'), 'native launch already used')
        read_fd, write_fd = os.pipe()
        gate = """import os,signal,sys
fd = int(sys.argv[1])
token = os.read(fd, 1)
os.close(fd)
if token != b'1': os._exit(125)
# Match Popen restore_signals after Python has installed its own ignores.
if sys.argv[2] == '1':
    for name in ('SIGPIPE', 'SIGXFZ', 'SIGXFSZ'):
        if hasattr(signal, name): signal.signal(getattr(signal, name), signal.SIG_DFL)
os.execve(sys.argv[3], sys.argv[3:], os.environ)
"""
        options = dict(kwargs)
        options['pass_fds'] = (*options.get('pass_fds', ()), read_fd)
        try:
            process = subprocess.Popen([sys.executable, '-I', '-B', '-c', gate, str(read_fd), str(int(options.get('restore_signals', True))), *command], **options)
        except BaseException:
            os.close(write_fd)
            raise
        finally:
            os.close(read_fd)
        self.process, self.release_fd = process, write_fd
        return process

    def close_gate(self):
        fd = getattr(self, 'release_fd', None)
        if fd is not None:
            self.release_fd = None
            os.close(fd)

    def started(self, process):
        try:
            if hasattr(self, 'process'):
                require(process is self.process, 'native gated process differs')
            require(os.getpgid(process.pid) == self.pgid, 'native process detached from owning guardian')
            self.catalog.native_started(process.pid,self.home,pgid=self.pgid)
            if getattr(self, 'release_fd', None) is not None:
                require(os.write(self.release_fd, b'1') == 1, 'native gate release failed')
        finally:
            self.close_gate()

    def finish(self, process):
        if hasattr(self, 'process'):
            require(process is self.process, 'native gated completion process differs')
        self.close_gate()
        if self.finished:return
        self.catalog.native_finished(process.pid,self.home,process=process,observer=self.observe)
        self.finished = True


class OwnershipDescriptors:
    """Borrow the enclosing reservation and private-ownership descriptions.

    Their owners validate/acquire them before wiring and keep them open. Pin
    filesystem identities so a closed/reused descriptor refuses before exec.
    """
    def __init__(self, descriptors):
        self.descriptors = tuple(dict.fromkeys(descriptors))
        require(len(self.descriptors) >= 2, 'reservation and private ownership descriptors required')
        self.identities = tuple(self.identity(fd) for fd in self.descriptors)

    @staticmethod
    def identity(fd):
        require(type(fd) is int and fd >= 0, 'invalid ownership descriptor')
        item = os.fstat(fd)
        return item.st_dev, item.st_ino, item.st_mode

    def pass_fds(self):
        require(tuple(self.identity(fd) for fd in self.descriptors) == self.identities,
                'enclosing ownership descriptor identity changed')
        return self.descriptors


def completing(finish):
    """Retain both operation and settlement exceptions without granting credit."""
    from contextlib import contextmanager
    @contextmanager
    def active():
        primary = None
        try:
            yield
        except BaseException as error:
            primary = error
        try:
            finish()
        except BaseException as settlement:
            if primary is not None:
                raise BaseExceptionGroup('command and settlement failed', [primary, settlement]) from None
            raise
        if primary is not None:
            raise primary
    return active()


def admit_fixed(catalog, paths=(), *, sqlite_paths=()):
    paths, sqlite_paths = list(paths),list(sqlite_paths)
    if paths or sqlite_paths:catalog.admit_cohort(paths,sqlite_paths=sqlite_paths)


def database_writers(catalog, data):
    data = Path(data)
    # These exact slots may be opened by Store/startup and maintenance control;
    # CAS/raw membership remains independently immutable and is never a scope.
    admit_fixed(catalog,[data/name for name in ('operator-token','maintenance-writer.lock','maintenance.lock','snapshot-maintenance.lock')],
                sqlite_paths=[data/'lattice.sqlite3'])


def repository_launch(catalog, repository, control, home, arguments, *, ownership, readbacks):
    repository,control,home = map(plain,(repository,control,home))
    ownership.pass_fds()
    require(home.parent == control and home.name.startswith('native-'), 'native control scope differs')
    require(arguments, 'native repository operation missing')
    if arguments[0] == 'restore':
        require(len(arguments) == 6 and arguments[2] == '--target' and arguments[4:] == ['--verify','--quiet'],
                'native restore outside exact admission readback route')
        target = plain(arguments[3])
        key = (repository,control,target)
        require(readbacks.get(key) == arguments[1], 'native readback destination not preadmitted')
        require(target.is_dir(), 'native readback destination missing')
        del readbacks[key]  # One launch; failed attempts retain their destination.
    else:
        require(arguments[0] in ('init','backup','snapshots','dump','cat','ls','check','version','key'),
                'native repository operation outside retained append-only route')
    catalog.watch(home,tree=True)
    # Restic's mutable lock directory is separate from retained object dirs.
    # Other write domains must be admitted by the operation before dispatch.
    catalog.watch(repository/'locks',tree=True)
    if arguments[0] in ('init','backup'):
        for name in ('data','index','snapshots','keys'):catalog.watch(repository/name,tree=True)
    if arguments[0] == 'init':admit_fixed(catalog,[repository/'config'])
    completion = Completion(catalog,home,os.getpgrp())
    completion.pass_fds = ownership.pass_fds
    return completion


def wire_monitor(monitor, catalog, *, inherited_fds):
    # The installed Repository successor opts into this exact bridge. Legacy
    # callbacks still refuse; stock monitors retain their existing protocol.
    ownership = OwnershipDescriptors(inherited_fds)
    monitor.ownership_fds = ownership.pass_fds()
    readbacks = {}
    def prepare_readback(repository, control, target, snapshot):
        repository,control,target = map(plain,(repository,control,target))
        ownership.pass_fds()
        require(re.fullmatch(r'[0-9a-f]{64}',snapshot) is not None, 'exact readback snapshot required')
        require(target.parent == control and re.fullmatch(r'readback-[0-9a-f]{32}',target.name) is not None,
                'readback destination outside exact fresh control child')
        require(not target.exists(), 'fresh readback destination required')
        key = (repository,control,target)
        require(key not in readbacks, 'readback destination already admitted')
        catalog.watch(target,tree=True)  # Commits before mkdir; overlap still refuses.
        readbacks[key] = snapshot
    monitor.prepare_readback = prepare_readback
    monitor.prepare_native = lambda repository,control,home,arguments: repository_launch(
        catalog,repository,control,home,arguments,ownership=ownership,readbacks=readbacks)
    return monitor


def installer_boundaries(installer, children):
    """Wrap concrete installer entry functions, never infer scope from argv.

    Read-only probes allocate only the child's owned TMPDIR. Migration obtains
    exact SQLite names, while native writer leases/permits remain unchanged.
    Bare Popen completion is attached to its actual wait/communicate consumer.
    """
    from contextlib import contextmanager
    @contextmanager
    def active():
        wrappers=[]
        original_atomic=installer.write_atomic
        def bound_atomic(path,content,*,mode):
            import uuid
            path=Path(path)
            temporary=path.with_name('.'+path.name+'.'+uuid.uuid4().hex+'.pending')
            admit_fixed(children.catalog,[path,temporary])
            path.parent.mkdir(parents=True,exist_ok=True)
            fd=os.open(temporary,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,mode)
            try:
                os.fchmod(fd,mode)
                view=memoryview(content)
                while view:
                    written=os.write(fd,view)
                    require(written>0,'installer control write made no progress')
                    view=view[written:]
                installer.sync_file(fd)
            finally:os.close(fd)
            os.replace(temporary,path)
            installer.sync_directory(path.parent)
        installer.write_atomic=bound_atomic
        for name in ('verify_candidate_backup','verify_candidate_workflow_packs',
                     'candidate_provider_profile_catalog','probe_runtime',
                     'preflight_candidate_imports','installed_runtime_version','migrate_database_for_publication'):
            if not hasattr(installer,name):continue
            original=getattr(installer,name)
            def wrapped(*args,_fn=original,_name=name,**kwargs):
                if _name == 'migrate_database_for_publication':
                    database_writers(children.catalog,installer.DEFAULT_DATA_ROOT)
                with children.launch_scope((),label=_name):
                    return _fn(*args,**kwargs)
            setattr(installer,name,wrapped);wrappers.append((name,original))
        try:yield
        finally:
            installer.write_atomic=original_atomic
            for name,original in reversed(wrappers):setattr(installer,name,original)
    return active()
