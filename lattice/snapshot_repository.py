"""Local native Restic admission, with exact acknowledgment-loss reconciliation.

This is a repository backend, not a Backup/5 verifier or a protection receipt.
No forget/prune/unlock operation is exposed. Native snapshots are retention roots.
The recovery kit is separate from both the repository and the rebuildable catalog.
"""

from __future__ import annotations

from .allocation_retirement import before_effect, write_route

from contextlib import closing, contextmanager
from dataclasses import asdict, dataclass
import fcntl
import hashlib
import os
from pathlib import Path
import re
import secrets
import selectors
import shutil
import signal
import stat
import subprocess
import time
import uuid

from .backup_allocation import current as allocation_observer
from .backup_allocation import native_group_absent
from .repository_operation import operation
from .canonical import canonical_bytes, strict_json_loads
from .durability import sync_checkpoint, sync_directory, sync_file
from .snapshot_index import SnapshotCancelled, SnapshotResourceRefusal


SHA = re.compile(r'[0-9a-f]{64}\Z')


class RepositoryIntegrityError(OSError):
    """Read bytes or native authentication demonstrate an integrity violation."""


class NativeCommandFailure(OSError):
    """A failed native operation is unavailable until integrity is demonstrated."""
    def __init__(self, operation, returncode, home):
        self.operation, self.returncode, self.home = operation, returncode, home
        super().__init__(f'native restic {operation} exited {returncode}; logs: {home}')


def native_error_record(error):
    if error is None:
        return None
    value = {'type': type(error).__name__, 'message': str(error)}
    # The observer bounds these completed rounds. Cleanup may legitimately
    # reuse raw telemetry slots, so retain their context in the failure record.
    if hasattr(error, 'topology_invalidations'):
        value['topology_invalidations'] = error.topology_invalidations
    if isinstance(error, BaseExceptionGroup):
        value['errors'] = [native_error_record(item) for item in error.exceptions]
    return value


class StagingBatch:
    """Bounded caller-owned staging group; sync before admitting its receipt.

    Uses ADR004's waited volume barrier or grouped hardware-flush fallback.
    A partially written group is unacknowledged; retry rehashes every member,
    including existing names, and synchronizes the complete group again.
    """
    def __init__(self, root):
        self.root = root
        self.files = []
        self.directories = {root, root.parent}

    def stage(self, path, expected, write, *, check):
        stage_verified(path, expected, write, check=check, checkpoint=self)

    def stage_file(self, path, expected, source, *, check):
        stage_verified(path, expected, None, check=check, checkpoint=self, source=source)

    def sync(self):
        sync_checkpoint(self.root, self.files, self.directories)


@dataclass(frozen=True)
class BatchManifest:
    """One exact native fetch carried to readback and catalog consumption.

    Immutable bytes and the full snapshot identity travel together. This is
    a call-local value, not a cache or a substitute for independent readback.
    """
    snapshot: str
    raw: bytes

    def for_snapshot(self, snapshot):
        if exact_id(snapshot) != self.snapshot:
            raise OSError('batch manifest snapshot differs')
        value = strict_json_loads(self.raw)
        if canonical_bytes(value) != self.raw:
            raise OSError('noncanonical repository control')
        return value


def admission_file_list(work, intent, staging, check):
    """Bind bounded native transport to the existing immutable batch intent.

    Restic --files-from-raw is literal and NUL-delimited (including the final
    NUL). Admission names are restricted to flat ASCII before reaching here.
    Controls stay outside stage, so neither they nor abandoned staging files
    enter the snapshot. Existing named controls must match; never repair drift.
    The caller synchronizes this group before any native backup dispatch.
    """
    raw = b''.join(name.encode('ascii') + b'\0'
                   for name in [*sorted(intent['files']), 'batch.json'])
    path = work / 'files.raw'
    binding = canonical_bytes({
        'contract_version': 'LatticeAdmissionFileList/1.0',
        'intent_sha256': sha(canonical_bytes(intent)),
        'transport': '--files-from-raw', 'path': path.name,
        'sha256': sha(raw), 'byte_count': len(raw),
        'member_count': len(intent['files']) + 1,
    })
    record = work / 'file-list.json'
    if record.exists() and not path.exists():
        raise OSError('admission file list missing; retained binding forbids regeneration')
    for target, content in ((path, raw), (record, binding)):
        expected = (sha(content), len(content))
        check()
        if target.exists() or target.is_symlink():
            descriptor = os.open(target, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            with os.fdopen(descriptor, 'rb') as incoming:
                if (not stat.S_ISREG(os.fstat(incoming.fileno()).st_mode)
                        or incoming.read(len(content) + 1) != content):
                    raise OSError('admission file list differs; no automatic retry')
            staging.files.append(target)
            staging.directories.add(target.parent)
        else:
            staging.stage(target, expected, lambda out, content=content: out.write(content),
                          check=check)
    return path


def stage_verified(path, expected, write, *, check, checkpoint=None, source=None):
    """Only complete, verified bytes reach a reusable member name.

    Default callers synchronize immediately. Bounded StagingBatch callers
    defer durability until their explicit group barrier, before native upload.

    Candidates are outside the explicit native member list. Interruption leaves
    them intact; retry reconstructs only the active member. Predecessor partial
    final members are retained under the same diagnostic directory.
    """
    observer = allocation_observer()
    if observer is not None:
        observer.watch(path.parent, tree=True)
    candidates = path.parent / '.staging-candidates'
    if path.exists():
        if identity(path, check) == expected:
            if checkpoint is not None:
                checkpoint.files.append(path)
                checkpoint.directories.add(path.parent)
            return
        candidates.mkdir(mode=0o700, exist_ok=True)
        os.rename(path, candidates / (path.name + '.' + uuid.uuid4().hex + '.incomplete'))
        if checkpoint is None:
            sync_directory(candidates)
            sync_directory(path.parent)
    candidates.mkdir(mode=0o700, exist_ok=True)
    candidate = candidates / (path.name + '.' + uuid.uuid4().hex + '.tmp')
    if observer is not None:
        observer.watch(candidate)
    try:
        if source is None:
            with candidate.open('xb') as outgoing:
                os.chmod(candidate, 0o600)
                write(outgoing)
                outgoing.flush()
                if checkpoint is None:
                    sync_file(outgoing.fileno())
            observed = identity(candidate, check)
        else:
            from .snapshot_capture import copy_extent, _identity
            planned = _identity(os.stat(source, follow_symlinks=False))
            if int(planned[2]) != expected[1]:
                raise OSError('logical admission source differs in size')
            # The transport hashes its independent clone (or bounded fallback).
            # Reuse that result; native readback remains a separate oracle.
            observed = copy_extent(source, candidate, planned, check,
                                   durable=checkpoint is None, exact_object=True)
    except BaseException as error:
        if observer is not None:
            try:
                observer.settle(candidate)
            except BaseException as accounting:
                raise BaseExceptionGroup('staging write and closed allocation measurement failed',
                    [error, accounting]) from None
        raise
    if observed != expected:
        raise OSError('logical admission source differs')
    if observer is not None:
        observer.replace(path)
    os.replace(candidate, path)
    if observer is not None:
        observer.settle(candidate)
        observer.settle(path)
    if checkpoint is None:
        sync_directory(path.parent)
    else:
        checkpoint.files.append(path)
        checkpoint.directories.update((path.parent, candidates))


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def identity(path, check=None):
    h, size = hashlib.sha256(), 0
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, 'rb') as source:
        before = os.fstat(source.fileno())
        if not stat.S_ISREG(before.st_mode):
            raise OSError('repository input is not regular')
        while raw := source.read(1024 * 1024):
            if check is not None:
                check()
            h.update(raw)
            size += len(raw)
        after = os.fstat(source.fileno())
        if (before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns) != (after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns):
            raise OSError('repository input changed during observation')
    return h.hexdigest(), size


@write_route(lambda path, value: (Path(path),), 'repository.atomic')
def atomic(path, value):
    """Preserve interrupted temporaries for diagnosis; publish only synced bytes."""
    path = Path(path)
    temporary = path.with_name(path.name + '.' + uuid.uuid4().hex + '.tmp')
    before_effect((temporary,), 'repository.atomic-temporary')
    from .allocation_members import member_effect
    with member_effect(path, temporary):
        observer = allocation_observer()
        if observer is not None:
            observer.watch(path)
        if observer is not None:
            observer.watch(temporary)
        with temporary.open('xb') as target:
            os.chmod(temporary, 0o600)
            target.write(canonical_bytes(value))
            target.flush()
            sync_file(target.fileno())
        if observer is not None:
            observer.replace(path)
        os.replace(temporary, path)
        sync_directory(path.parent)
        if observer is not None:
            observer.settle(path)
            observer.settle(temporary)


def document(path):
    raw = Path(path).read_bytes()
    value = strict_json_loads(raw)
    if canonical_bytes(value) != raw:
        raise OSError('noncanonical repository control')
    return value


def exact_id(value):
    if not isinstance(value, str) or not SHA.fullmatch(value):
        raise OSError('exact full repository identity required')
    return value


@dataclass(frozen=True)
class RepositoryLimits:
    batch_bytes: int = 64 * 1024 * 1024
    large_file_bytes: int = 16 * 1024 * 1024 * 1024
    # Shared by publication, kit recovery and scrub. The persisted file-list
    # transport bounds argv independently of this count; 8,192 amortizes native
    # overhead in the qualified small-file workload. Keep explicit frozen caps.
    batch_files: int = 8192
    command_seconds: float = 120.0
    command_output_bytes: int = 8 * 1024 * 1024
    min_free_bytes: int = 64 * 1024 * 1024
    # SQLite disk ceiling, not allocation or an in-memory cache budget.
    catalog_bytes: int = 1024 * 1024 * 1024

    def __post_init__(self):
        for name, value in asdict(self).items():
            if isinstance(value, bool) or not isinstance(value, (int, float)) or value <= 0 or not value < float('inf'):
                raise ValueError('positive finite repository limit required: ' + name)
        if any(type(getattr(self, key)) is not int for key in ('batch_bytes', 'large_file_bytes', 'batch_files', 'command_output_bytes', 'min_free_bytes', 'catalog_bytes')):
            raise ValueError('repository byte/count limits must be integers')
        # SQLite's maximum page count is 2**32 - 2; catalogs use 4096-byte pages.
        if not 4096 <= self.catalog_bytes <= (2**32 - 2) * 4096:
            raise ValueError('repository catalog exceeds supported SQLite byte bounds')


class Repository:
    def __init__(self, repository, kit, control, *, limits=RepositoryLimits(), cancel=None, fault=None, inherited_fds=(), native_route_required=False):
        # Borrow live open descriptions from the enclosing owner. The owner
        # keeps them open for this instance's lifetime; children retain their
        # copies even when capture or supervisor exits abruptly.
        self.native_route_required = native_route_required
        self.inherited_fds = tuple(dict.fromkeys(inherited_fds))
        from .restore_custody import inherited as restore_custody
        custody = restore_custody() if os.environ.get("LATTICE_RESTORE_FOREGROUND") == "1" else None
        self.restore_foreground = custody is not None
        if custody is not None and custody["fd"] not in self.inherited_fds:
            raise OSError("restore reservation missing at Repository construction")
        for fd in self.inherited_fds:
            os.fstat(fd)
        self.path, self.kit, self.control = (Path(p).absolute() for p in (repository, kit, control))
        if any(p.is_symlink() for p in (self.path, self.kit, self.control)):
            raise OSError('redirected repository/control/kit')
        from .allocation_retirement import _ACTIVE
        from .production_writer_boundary import before_effect as supported_effect
        supported_effect((self.path, self.kit, self.control), 'repository.entry', _ACTIVE.get())
        self.limits, self.cancel, self.fault = limits, cancel, fault
        # Existing control roots are anchors, not a writer over every retained
        # descendant. Actual files/native homes are registered before effects.
        if not self.control.is_dir():
            before_effect((self.control,), 'repository.constructor-unclassified')
            self.control.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.settings = document(self.kit / 'recovery.json')
        self.binary = self.kit / 'restic'
        if identity(self.binary)[0] != self.settings['binary_sha256']:
            raise OSError('recovery binary differs')
        self.repository_id = exact_id(self.settings['repository_id'])
        self.commands = 0
        self.command_seconds = 0.0
        self.metrics = {'admitted_files': 0, 'admitted_bytes': 0, 'readback_bytes': 0, 'inherited_payload_reads': 0}
        self._lock = None
        self._operation = None
        if strict_json_loads(self.run(['cat', 'config']).read_bytes())['id'] != self.repository_id:
            raise OSError('wrong native repository')

    @classmethod
    def initialize(cls, repository, kit, control, *, binary, limits=RepositoryLimits(), inherited_fds=()):
        """One-time local setup; kit copies recover without the source installation.

        This creates new fixture/deployment material only. Existing credentials,
        kits and repositories are never overwritten or edited.
        """
        inherited_fds = tuple(dict.fromkeys(inherited_fds))
        for fd in inherited_fds:
            os.fstat(fd)
        repository, kit, control = (Path(p).absolute() for p in (repository, kit, control))
        for a, b in ((repository, kit), (repository, control), (kit, control)):
            if a == b or a.is_relative_to(b) or b.is_relative_to(a):
                raise ValueError('repository, recovery kit and control must be separate')
        if repository.exists() or kit.exists() or control.exists():
            raise FileExistsError('initialization requires three fresh paths')
        kit.mkdir(parents=True, mode=0o700)
        control.mkdir(parents=True, mode=0o700)
        shutil.copyfile(binary, kit / 'restic')
        os.chmod(kit / 'restic', 0o700)
        with (kit / 'password').open('x') as stream:
            os.chmod(kit / 'password', 0o600)
            stream.write(secrets.token_hex(32) + '\n')
            stream.flush()
            sync_file(stream.fileno())
        with (kit / 'restic').open('rb') as stream:
            sync_file(stream.fileno())
        # Run through the same bounded route before repository identity exists.
        item = object.__new__(cls)
        item.path, item.kit, item.control = repository, kit, control
        item.binary, item.limits = kit / 'restic', limits
        item.cancel, item.commands = None, 0
        item.inherited_fds = inherited_fds
        item.native_route_required = False
        item.run(['init', '--repository-version', '2'])
        config = strict_json_loads(item.run(['cat', 'config']).read_bytes())
        atomic(kit / 'recovery.json', {'contract_version': 'LatticeRepositoryRecovery/1.0',
               'repository_id': config['id'], 'binary_sha256': identity(item.binary)[0],
               'native_version': item.run(['version']).read_text().strip(),
               'retention': 'all native snapshots; no pruning', 'key_file': 'password'})
        return cls(repository, kit, control, limits=limits, inherited_fds=inherited_fds)

    @contextmanager
    def operation(self, lease=None):
        previous = self._operation
        if previous is not None and lease is not previous:
            raise RuntimeError('nested repository operation requires explicit borrowing')
        if previous is None and self._lock is not None:
            raise RuntimeError('repository operation must precede catalog lock')
        with operation(self.path, borrow=lease) as owned:
            self._operation = owned
            try:
                yield owned
            finally:
                self._operation = previous

    @contextmanager
    def locked(self):
        if self._lock is not None:
            raise RuntimeError('repository operations may not recursively lock')
        fd = os.open(self.control / 'repository.lock', os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self._lock = fd
            yield
        finally:
            self._lock = None
            os.close(fd)

    def run(self, arguments, *, cwd=None, output_limit=None):
        """Finite native command, persistent logs, cooperative cancellation.

        Output caps are enforced before appending bytes. Other disk effects
        and free space are sampled once per second by the enclosing worker.
        """
        from .allocation_retirement import _ACTIVE
        from .protected_recovery import RecoveryCoverage
        recovery = _ACTIVE.get()
        from .protected_integrity import IntegrityCoverage
        if isinstance(recovery, IntegrityCoverage):
            recovery.native_command(self, arguments, cwd=cwd)
        elif isinstance(recovery, RecoveryCoverage):
            recovery.native_command(self, arguments)
        self.commands += 1
        token = uuid.uuid4().hex
        home = self.control / ('native-' + token)
        before_effect((home,), 'repository.native-command')
        observer = allocation_observer()
        native = observer.prepare_native(self.path,self.control,home,arguments) if observer is not None and hasattr(observer,'prepare_native') else None
        if self.native_route_required and native is None:
            raise OSError('managed native route missing concrete lifecycle bridge; dispatch refused')
        if observer is not None and native is None:
            observer.watch(home, tree=True)
        home.mkdir(mode=0o700)
        stdout, stderr = home / 'stdout', home / 'stderr'
        payload = getattr(self, 'payload_scratch', None) if arguments[0] == 'dump' else None
        if payload is not None:
            payload.claim(stdout, 'dump')
        limit = output_limit or self.limits.command_output_bytes
        command = [str(self.binary), '--repo', str(self.path), '--password-file', str(self.kit / 'password'), '--no-cache', *arguments]
        atomic(home / 'command.json', {'argv': command, 'cwd': str(cwd) if cwd else None, 'started_epoch': time.time(), 'output_limit': limit})
        started = time.monotonic()
        # Deliberately do not inherit RESTIC_*, cloud credentials or PYTHONPATH.
        env = {'PATH': '/usr/bin:/bin', 'HOME': str(self.control), 'TMPDIR': str(home), 'LANG': 'en_US.UTF-8', 'GOMAXPROCS': '2'}
        active_operation = getattr(self, '_operation', None)
        operation_fds = (active_operation.validate(self.path),) if active_operation is not None else ()
        # The concrete bridge owns validation; an arbitrary monitor attribute
        # cannot substitute for the enclosing reservation/private descriptions.
        bridge_fds = native.pass_fds() if native is not None else ()
        descriptors = tuple(dict.fromkeys((*self.inherited_fds, *bridge_fds, *operation_fds,
            *((self._lock,) if getattr(self, '_lock', None) is not None else ()))))
        for fd in descriptors:
            os.fstat(fd)
        out = err = None
        execution_error = None
        owns_process_group = native is None and not getattr(self, 'restore_foreground', False)
        try:
            with stdout.open('xb', buffering=0) as out, stderr.open('xb', buffering=0) as err:
                if payload is not None:
                    payload.created(stdout)
                launch = native.launch if native is not None and hasattr(native, 'launch') else subprocess.Popen
                process = launch(command, cwd=cwd, env=env, stdin=subprocess.DEVNULL,
                                           stdout=subprocess.PIPE, stderr=subprocess.PIPE, bufsize=0,
                                           start_new_session=owns_process_group, pass_fds=descriptors)
                command_error = settlement_error = None
                streams_drained = False
                try:
                    if native is not None:
                        native.started(process)
                    elif observer is not None:
                        try:
                            pgid = os.getpgid(process.pid)
                        except ProcessLookupError:
                            # An already reaped/terminated child cannot retain a new
                            # session's descriptors; named outputs still sampled.
                            pgid = process.pid
                        observer.native_started(process.pid, home, pgid=pgid)
                    self._drain_output(process, home, started, observer, out, err, limit)
                    streams_drained = True
                    if process.returncode != 0:
                        raise NativeCommandFailure(arguments[0], process.returncode, home)
                except BaseException as error:
                    command_error = error
                    try:
                        if process.poll() is None:
                            os.killpg(process.pid, signal.SIGTERM) if owns_process_group else process.terminate()
                            try:
                                process.wait(timeout=2)
                            except subprocess.TimeoutExpired:
                                os.killpg(process.pid, signal.SIGKILL) if owns_process_group else process.kill()
                                process.wait(timeout=2)
                    except BaseException as termination:
                        command_error = BaseExceptionGroup('native command and termination failed', [error, termination])
                finally:
                    try:
                        process.stdout.close()
                        process.stderr.close()
                        if native is not None:
                            native.finish(process)
                        elif observer is not None:
                            observer.native_finished(process.pid, home)
                        elif owns_process_group:
                            # A reaped leader and EOF do not prove its group is gone.
                            native_group_absent(process.pid)
                    except BaseException as error:
                        settlement_error = error
                    elapsed = time.monotonic()-started
                    self.command_seconds = getattr(self, 'command_seconds', 0.0) + elapsed
                    errors = [error for error in (command_error, settlement_error) if error is not None]
                    scope_settled = (native is not None or observer is not None or owns_process_group or streams_drained)
                    try:
                        atomic(home / 'result.json', {'returncode': process.poll(), 'elapsed_seconds': elapsed,
                            'stdout_bytes': stdout.stat().st_size, 'stderr_bytes': stderr.stat().st_size,
                            'command_error': native_error_record(command_error),
                            'settlement_error': native_error_record(settlement_error),
                            'settled': scope_settled and settlement_error is None and process.poll() is not None and not hasattr(native, 'completed'),
                            'scope_completion_authority': 'allocation-ledger' if hasattr(native, 'completed') else 'runner'})
                    except BaseException as reporting:
                        errors.append(reporting)
                    if len(errors) > 1:
                        raise BaseExceptionGroup('native execution/completion failed; retained causes', errors) from None
                    if errors:
                        raise errors[0]
        except BaseException as error:
            execution_error = error
            raise
        finally:
            if native is not None and hasattr(native, 'completed') and out is not None and err is not None:
                try:
                    native.completed((out, err))
                except BaseException as completion:
                    if execution_error is not None:
                        raise BaseExceptionGroup('native execution and closed-scope completion failed',
                            [execution_error, completion]) from None
                    raise
        if payload is not None:
            payload.ready(stdout)
        return stdout

    def _drain_output(self, process, home, started, observer, out, err, limit):
        deadline = started + self.limits.command_seconds
        next_sample = started
        stdout_bytes = stderr_bytes = 0
        with selectors.DefaultSelector() as selector:
            for source, target, ceiling in ((process.stdout, out, limit),
                                            (process.stderr, err, self.limits.command_output_bytes)):
                os.set_blocking(source.fileno(), False)
                selector.register(source, selectors.EVENT_READ, (target, ceiling))
            while selector.get_map() or process.poll() is None:
                now = time.monotonic()
                if self.cancel is not None and self.cancel():
                    raise SnapshotCancelled('native repository command cancelled; intent retained')
                if now >= deadline:
                    raise SnapshotResourceRefusal('native command deadline; intent retained')
                if now >= next_sample:
                    if observer is not None:
                        observer.tick()
                    if shutil.disk_usage(self.control).free < self.limits.min_free_bytes:
                        raise SnapshotResourceRefusal('native command free space budget')
                    if next_sample != started:
                        atomic(home / 'progress.json', {'pid': process.pid, 'elapsed_seconds': now - started,
                               'stdout_bytes': stdout_bytes, 'stderr_bytes': stderr_bytes,
                               'cpu_seconds': None, 'rss_bytes': None, 'resource_basis': 'sampled output/free space; native CPU/RSS unknown'})
                    next_sample = now + 1.0
                remaining_time = max(0.0, min(deadline, next_sample) - time.monotonic())
                if not selector.get_map():
                    try:
                        process.wait(timeout=remaining_time)
                    except subprocess.TimeoutExpired:
                        continue
                    break
                for key, _ in selector.select(remaining_time):
                    target, ceiling = key.data
                    remaining_bytes = ceiling - (stdout_bytes if target is out else stderr_bytes)
                    chunk = os.read(key.fd, min(64 * 1024, remaining_bytes + 1))
                    if not chunk:
                        selector.unregister(key.fileobj)
                        continue
                    retained = chunk[:remaining_bytes]
                    if retained and target.write(retained) != len(retained):
                        raise OSError('short native output write')
                    if len(chunk) > remaining_bytes:
                        raise SnapshotResourceRefusal('native command output budget')
                    if target is out:
                        stdout_bytes += len(retained)
                    else:
                        stderr_bytes += len(retained)

    def check(self):
        """Observe allocation/cancellation at bounded streaming boundaries."""
        from .snapshot_index import check_resources
        check_resources()
        if self.cancel is not None and self.cancel():
            raise SnapshotCancelled('repository streaming cancelled; completed units retained')
        if shutil.disk_usage(self.control).free < self.limits.min_free_bytes:
            raise SnapshotResourceRefusal('repository streaming free space budget')

    def snapshots(self, tag):
        return strict_json_loads(self.run(['snapshots', '--json', '--tag', tag]).read_bytes()) or []

    def dump(self, snapshot, relative, *, max_bytes=None):
        exact_id(snapshot)
        if relative.startswith('/') or any(p in ('', '.', '..') for p in relative.split('/')):
            raise OSError('invalid repository member path')
        return self.run(['dump', snapshot, '/' + relative], output_limit=max_bytes)

    def read_batch(self, snapshot, *, manifest=None):
        """Read one bounded native unit; callers independently hash its members.

        Only snapshots carrying our pre-dispatch batch contract are accepted.
        The metadata is read before allocation. Restore has no dependency on
        source paths and never overwrites a previous readback.
        """
        try:
            return self._read_batch(snapshot, manifest=manifest)
        except NativeCommandFailure as error:
            # This exact native authentication diagnostic is evidenced by the
            # pinned Restic binary. Exit status alone, I/O and access failures
            # are inconclusive. Unknown/new diagnostics fail closed without
            # inventing a permanent repository corruption report.
            diagnostic = (error.home / 'stderr').read_bytes().decode('utf-8', errors='replace')
            if re.search(r'decrypting blob <(?:data|tree)/[0-9a-f]+> from pack [0-9a-f]{64} failed: ciphertext verification failed(?:\n|$)', diagnostic):
                raise RepositoryIntegrityError(str(error) + '; native ciphertext authentication failed') from error
            raise

    def _read_batch(self, snapshot, *, manifest=None):
        if manifest is None:
            manifest = BatchManifest(exact_id(snapshot), self.dump(snapshot, 'batch.json').read_bytes())
        manifest = manifest.for_snapshot(snapshot)
        members = manifest['files']
        if manifest.get('contract_version') != 'LatticeRepositoryBatch/1.0' or manifest.get('repository_id') != self.repository_id:
            raise RepositoryIntegrityError('batch repository/contract differs')
        allowance = self.limits.large_file_bytes if len(members) == 1 else self.limits.batch_bytes
        if len(members) > self.limits.batch_files or sum(v['byte_count'] for v in members.values()) > allowance:
            raise SnapshotResourceRefusal('readback exceeds configured native batch bounds')
        for name, item in members.items():
            if not re.fullmatch(r'[A-Za-z0-9_.-]{1,128}', name) or name in ('.', '..') or type(item['byte_count']) is not int or item['byte_count'] < 0:
                raise RepositoryIntegrityError('invalid native batch member')
            exact_id(item['sha256'])
        target = self.control / ('readback-' + uuid.uuid4().hex)
        observer = allocation_observer()
        if observer is not None and hasattr(observer, 'prepare_native'):
            # Admission readback allocates before run(). Authorize this exact
            # fresh target, snapshot and one restore launch before mkdir.
            observer.prepare_readback(self.path, self.control, target, exact_id(snapshot))
        payload = getattr(self, 'admission_scratch', None) or getattr(self, 'payload_scratch', None)
        if payload is not None:
            payload.claim(target, 'readback')
        before_effect((target,), 'repository.readback')
        target.mkdir(mode=0o700)
        if payload is not None:
            payload.created(target)
        self.run(['restore', exact_id(snapshot), '--target', str(target), '--verify', '--quiet'])
        if {p.name for p in target.iterdir()} != set(members) | {'batch.json'}:
            raise RepositoryIntegrityError('native batch membership differs')
        if document(target / 'batch.json') != manifest:
            raise RepositoryIntegrityError('native batch manifest changed')
        for name, item in members.items():
            if identity(target / name, self.check) != (item['sha256'], item['byte_count']):
                raise RepositoryIntegrityError('independent logical admission readback differs')
        if payload is not None:
            payload.ready(target)
        return target, manifest

    def admit(self, unit, files, *, purpose='data', operation_lease=None, on_verified=None, node_sources=None):
        # Public low-level admission also joins owner exclusion. Internal calls
        # explicitly borrow the enclosing publication/scrub operation.
        with self.operation(operation_lease):
            return self._admit(unit, files, purpose=purpose, on_verified=on_verified, node_sources=node_sources)

    def _admit(self, unit, files, *, purpose='data', on_verified=None, node_sources=None):
        """Admit an independently identified logical batch, even if deduplicated.

        `files` is name -> (source path, expected SHA-256, expected byte count).
        Names are flat; the namespace above this layer owns application paths.
        A completed native snapshot is reconciled before any source is reopened.
        """
        if not re.fullmatch(r'[A-Za-z0-9_-]{1,128}', unit):
            raise ValueError('invalid admission unit identity')
        if purpose not in ('data', 'health', 'scrub', 'scrub-intent'):
            raise ValueError('unsupported repository admission purpose')
        allowance = self.limits.large_file_bytes if len(files) == 1 else self.limits.batch_bytes
        if not files or len(files) > self.limits.batch_files or sum(v[2] for v in files.values()) > allowance:
            raise SnapshotResourceRefusal('immutable batch exceeds declared bound')
        expected = {}
        for name, (_, digest, size) in sorted(files.items()):
            if not re.fullmatch(r'[A-Za-z0-9_.-]{1,128}', name) or name in ('.', '..', 'batch.json', '.staging-candidates') or type(size) is not int or size < 0:
                raise ValueError('invalid logical admission')
            expected[name] = {'sha256': exact_id(digest), 'byte_count': size}
        intent = {'contract_version': 'LatticeRepositoryBatch/1.0', 'repository_id': self.repository_id, 'unit': unit, 'purpose':purpose, 'files': expected}
        work = self.control / ('batch-' + unit)
        from .allocation_retirement import _ACTIVE
        from .protected_integrity import IntegrityCoverage
        coverage = _ACTIVE.get()
        if isinstance(coverage, IntegrityCoverage):
            if purpose not in ('scrub-intent', 'scrub', 'health'):
                raise OSError('integrity admission purpose differs')
            before_effect((work,), 'integrity.batch')
        if node_sources is not None:
            # Catalog bytes are already bounded by this group's count/byte cap.
            # They regenerate only this exact source directory, never old files.
            if on_verified is None or set(node_sources) != set(expected):
                raise OSError('node sources require exact membership and catalog admission')
            for name, raw in node_sources.items():
                if (name != 'n_' + sha(raw) or sha(raw) != expected[name]['sha256']
                        or len(raw) != expected[name]['byte_count']
                        or canonical_bytes(strict_json_loads(raw)) != raw
                        or Path(files[name][0]) != work / 'node-sources' / name):
                    raise OSError('namespace source differs from canonical catalog intent')
        work.mkdir(mode=0o700, exist_ok=True)
        intent_path = work / 'intent.json'
        if intent_path.exists():
            if document(intent_path) != intent:
                raise OSError('admission intent changed; no automatic retry')
        else:
            atomic(intent_path, intent)
        # Batch scratch has a narrower authority than source/capture payload.
        # Legacy/unclassified copies remain governed by their original scope.
        if getattr(self, 'payload_scratch', None) is None:
            return self._admit_prepared(unit, files, intent, work, purpose, on_verified=on_verified, node_sources=node_sources)
        from .payload_scratch import PayloadScratch
        self._settle_admission_payloads()
        binding = {'repository_id':self.repository_id, 'unit':unit,
                   'intent_sha256':sha(canonical_bytes(intent))}
        with closing(PayloadScratch(self.path, self.control,
                'batch-'+binding['intent_sha256'], binding, self._operation)) as scratch:
            self.admission_scratch = scratch
            try:
                receipt = self._admit_prepared(unit, files, intent, work, purpose, on_verified=on_verified, node_sources=node_sources)
                if node_sources is not None:
                    # on_verified has committed catalog admission. Receipt-only
                    # interruption must not dispose its unadmitted node source.
                    scratch.ready(work / 'node-sources')
                    scratch.prepare_admission_receipt()
                scratch.authorize_admission()
                self._settle_admission_payloads()
                return receipt
            finally:
                self.admission_scratch = None

    def _settle_admission_payloads(self):
        """Settle verified copies before allocating another batch, or pause.

        Existing bounded retirement units keep durable planning/disposal cursors.
        A command-sized opportunity limits waiting; cancellation leaves exact
        progress. No new payload is allocated while eligible copies are pending.
        Failed/unverified evidence is deliberately outside this space bound.
        """
        from .snapshot_index import job_connect, check_resources
        from .payload_scratch import ACTIVE_ADMISSION, PayloadScratch, prepare_settlement_index
        deadline = time.monotonic() + self.limits.command_seconds
        def check():
            check_resources()
            if self.cancel is not None and self.cancel():
                raise SnapshotCancelled('admission payload retirement cancelled; progress retained')
            if time.monotonic() >= deadline:
                raise SnapshotResourceRefusal('admission payload retirement pending; resume before new allocation')
        check()
        path = self.control / 'payload-scratch.sqlite3'
        if path.is_symlink():
            raise OSError('redirected payload catalog')
        if not path.exists():
            return
        check()
        with closing(job_connect(path, spool=True)) as db:
            prepare_settlement_index(db, check)
            if hasattr(db, 'job'):
                db.set_progress_handler(db.job.progress, 1000)
            while True:
                check()  # Includes empty selections and no-receipt histories.
                row = db.execute(ACTIVE_ADMISSION).fetchone()
                if row is None:
                    return
                scope, raw = row
                check()  # Do not initialize another scope after budget/cancel.
                binding = strict_json_loads(raw)
                with closing(PayloadScratch(self.path,self.control,scope,binding,self._operation)) as scratch:
                    try:
                        check()
                        if binding['repository_id'] != self.repository_id:
                            raise OSError('admission payload repository differs')
                        if scratch.status()['state'] == 'awaiting-success' and not (self.control/('batch-'+binding['unit'])/'receipt.json').exists():
                            check()  # Retain failure evidence, stop polling it.
                            scratch.db.execute('UPDATE scopes SET settlement_active=0 WHERE id=?', (scope,))
                            scratch.db.commit()
                            continue
                        check()
                        scratch.authorize_admission()
                        while scratch.status()['state'] != 'retired':
                            check()
                            remaining = deadline-time.monotonic()
                            status = scratch.retire(max_seconds=min(1,remaining), max_paths=4096, max_plan_entries=4096)
                            atomic(self.control/'admission-retirement.json', {'scope':scope, **status})
                        check()
                        scratch.db.execute('UPDATE failures SET detail=NULL WHERE scope=?', (scope,))
                        scratch.db.commit()
                        atomic(self.control/'admission-retirement.json', {'scope':scope, **scratch.status()})
                        # Keep reconciliation active across final status/ack loss.
                        scratch.db.execute('UPDATE scopes SET settlement_active=0 WHERE id=?', (scope,))
                        scratch.db.commit()
                    except Exception as error:
                        scratch.db.execute('INSERT OR REPLACE INTO failures VALUES(?,?)', (scope,type(error).__name__+': '+str(error)))
                        scratch.db.commit()
                        atomic(self.control/'admission-retirement.json', {'scope':scope, **scratch.status()})
                        raise

    def _admit_prepared(self, unit, files, intent, work, purpose, *, on_verified=None, node_sources=None):
        expected = intent['files']
        tag = 'lattice-unit:' + sha(canonical_bytes(intent))
        staging = StagingBatch(work)
        file_list = admission_file_list(work, intent, staging, self.check)
        matches = self.snapshots(tag)
        if len(matches) > 1:
            raise OSError('ambiguous native admission identity')
        if matches:
            staging.sync()
            snapshot = exact_id(matches[0]['id'])
        else:
            if (work / 'receipt.json').exists():
                raise OSError('admitted native snapshot missing; retained receipt forbids recopy')
            stage = work / 'stage'
            payload = getattr(self, 'admission_scratch', None) or getattr(self, 'payload_scratch', None)
            if node_sources is not None:
                source_root = work / 'node-sources'
                if payload is not None:
                    payload.claim(source_root, 'node-source')
                source_root.mkdir(mode=0o700, exist_ok=True)
                if payload is not None:
                    payload.created(source_root)
                sources = StagingBatch(work)
                for name, raw in node_sources.items():
                    sources.stage(source_root / name, (sha(raw), len(raw)),
                                  lambda out, raw=raw: out.write(raw), check=self.check)
                sources.sync()
            if payload is not None:
                payload.claim(stage, 'stage')
            stage.mkdir(mode=0o700, exist_ok=True)
            if payload is not None:
                payload.created(stage)
            for name, (source, digest, size) in files.items():
                target = stage / name
                staging.stage_file(target, (digest, size), source, check=self.check)
            raw_intent = canonical_bytes(intent)
            staging.stage(stage / 'batch.json', (sha(raw_intent), len(raw_intent)),
                          lambda output: output.write(raw_intent), check=self.check)
            staging.sync()
            # Relative entries yield a repository tree independent of staging path.
            result = self.run(['backup', '--json', '--no-scan', '--force', '--parent', '', '--read-concurrency', '1',
                               '--tag', tag, '--tag', 'lattice-purpose:'+purpose,
                               '--files-from-raw', str(file_list.absolute())], cwd=stage)
            summaries = [strict_json_loads(row) for row in result.read_bytes().splitlines()]
            snapshot = exact_id(next(row['snapshot_id'] for row in summaries if row.get('message_type') == 'summary'))
            if self.fault:
                self.fault('native-ack', unit)
        # Native success is never the application oracle. Compare logical bytes
        # from the exact snapshot to the separately persisted expected identities.
        manifest = BatchManifest(snapshot, self.dump(snapshot, 'batch.json').read_bytes())
        observed = manifest.for_snapshot(snapshot)
        if observed != intent:
            raise OSError('native admission manifest differs')
        receipt_path = work / 'receipt.json'
        if receipt_path.exists():
            receipt = document(receipt_path)
            if (receipt.get('contract_version') != 'LatticeRepositoryAdmission/1.0'
                    or receipt.get('repository_id') != self.repository_id
                    or receipt.get('snapshot') != snapshot
                    or receipt.get('intent_sha256') != sha(canonical_bytes(intent))
                    or receipt.get('files') != expected
                    or receipt.get('basis') != 'independent logical admission readback; native dedup never waives readback'
                    or type(receipt.get('verified_epoch')) not in (int, float)
                    or not 0 < receipt['verified_epoch'] < float('inf')):
                raise OSError('admission receipt binding differs')
            payload = getattr(self, 'admission_scratch', None) or getattr(self, 'payload_scratch', None)
            if payload is not None:
                payload.ready(work / 'stage')
            if on_verified is not None:
                on_verified(receipt, manifest)
            return receipt
        _, read_manifest = self.read_batch(snapshot, manifest=manifest)
        if read_manifest != intent:
            raise OSError('readback intent differs')
        self.metrics['readback_bytes'] += sum(v['byte_count'] for v in expected.values())
        receipt = {'contract_version': 'LatticeRepositoryAdmission/1.0', 'repository_id': self.repository_id,
                   'snapshot': snapshot, 'intent_sha256': sha(canonical_bytes(intent)), 'files': expected,
                   'verified_epoch': time.time(), 'basis': 'independent logical admission readback; native dedup never waives readback'}
        if getattr(self, 'admission_scratch', None) is not None:
            self.admission_scratch.prepare_admission_receipt()
        atomic(receipt_path, receipt)
        payload = getattr(self, 'admission_scratch', None) or getattr(self, 'payload_scratch', None)
        if payload is not None:
            payload.ready(work / 'stage')
        self.metrics['admitted_files'] += len(expected)
        self.metrics['admitted_bytes'] += sum(v['byte_count'] for v in expected.values())
        if on_verified is not None:
            on_verified(receipt, manifest)
        return receipt
