"""Detached, opt-in Backup/5 supervision; never part of service startup.

``BackupWorker.submit`` persists intent before starting a supervisor. Observers
can disappear and reattach with ``status``. Only the supervisor signals its own
unreaped Popen child; saved PIDs are diagnostics, never signal authority. Capture
owns generation checkpoints and publication. Resume names the retained generation;
a pre-generation interruption retries the same immutable request. Incompatible
jobs can be explicitly abandoned without deleting any generation or evidence.
This is a trusted same-user Unix process contract, not a hostile-process sandbox.
"""

from __future__ import annotations

from .allocation_retirement import before_effect, write_route
from .production_writer_boundary import retained_entry

from contextlib import closing, contextmanager, ExitStack
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import fcntl
import hashlib
import math
import os
from pathlib import Path
import shutil
import signal
import sqlite3
import subprocess
import sys
import threading
import time
import uuid
import warnings

from .canonical import canonical_bytes, generated_object, stamp, strict_json_loads
from .backup_observation import ObservationFlight, RSSFreshness, observe_process
from .durability import sync_directory, sync_file
from .snapshot_capture import CaptureLimits
from .snapshot_index import (InventoryLimits, JobResources, SnapshotCancelled,
                             SnapshotResourceRefusal, read_bounded_document)


TERMINAL = {'complete', 'failed', 'refused', 'cancelled', 'abandoned'}


class BackupJobActive(RuntimeError):
    """A control lease remained occupied after the bounded probe grace."""


@dataclass(frozen=True)
class WorkerLimits:
    # Explicit opt-in wall budget: the capture's 120s default is unqualified.
    wall_seconds: float
    poll_seconds: float = 0.5
    terminate_seconds: float = 2.0
    max_rss_bytes: int | None = None
    max_volume_growth_bytes: int | None = None
    observation_seconds: float = 2.0
    max_generation_entries: int = 256
    max_sqlite_heap_bytes: int | None = None
    # Three default observation periods: two missed samples can recover. Bound
    # elapsed time, not failure count; polling/retries must fit this budget.
    rss_freshness_seconds: float = 6.0

    def __post_init__(self):
        for key in ('wall_seconds', 'poll_seconds', 'terminate_seconds', 'observation_seconds', 'rss_freshness_seconds'):
            value = getattr(self, key)
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
                raise ValueError(f'invalid supervisor budget: {key}')
        if type(self.max_generation_entries) is not int or self.max_generation_entries < 2:
            raise ValueError('generation entry capacity must be an integer >= 2')
        if self.poll_seconds > self.wall_seconds:
            raise ValueError('poll interval exceeds wall budget')
        for key in ('max_rss_bytes', 'max_volume_growth_bytes', 'max_sqlite_heap_bytes'):
            value = getattr(self, key)
            if value is not None and (type(value) is not int or value <= 0):
                raise ValueError(f'invalid supervisor budget: {key}')


def _digest(path):
    value = hashlib.sha256()
    with path.open('rb') as stream:
        while block := stream.read(1024 * 1024):
            value.update(block)
    return value.hexdigest()


def _code():
    # Bind package code, including transitive imports, without inspecting data.
    root = Path(__file__).resolve().parent
    return {str(path): _digest(path) for path in sorted(root.rglob('*.py'))}


def _environment(home):
    return {'PATH': os.defpath, 'PYTHONPATH': str(Path(__file__).resolve().parent.parent),
            'TMPDIR': str(home / 'tmp'), 'SQLITE_TMPDIR': str(home / 'tmp'), 'LC_ALL': 'C'}


def _input_identity(source):
    return [[p.stat().st_dev, p.stat().st_ino] for p in (source, source / 'lattice.sqlite3')]


@write_route(lambda path, *a, **k: (Path(path),), 'worker.atomic')
def _atomic(path, value, *, durable=True, observe=True, startup_output=None):
    from .finalization_tail import current as current_tail
    tail = current_tail()
    if tail is not None:
        return tail.atomic(path, canonical_bytes(value))
    from .backup_allocation import current
    observer = current() if observe else None
    # The shared controller publication pointer is outside per-job ownership.
    # Instrument every atomic write inside the explicitly declared owned roots.
    if observer is not None and not any(path.is_relative_to(root) for root in observer.roots):
        observer = None
    if observer is not None:
        observer.watch(path)
    temporary = path.with_name(path.name + '.' + uuid.uuid4().hex + '.tmp')
    if observer is not None:
        observer.watch(temporary)
    with temporary.open('xb') as output:
        os.chmod(temporary, 0o600)
        output.write(canonical_bytes(value))
        output.flush()
        if durable:
            sync_file(output.fileno())
        if startup_output is not None:
            startup_output(temporary)
    if observer is not None:
        observer.settle(temporary)
        observer.replace(path)
    os.replace(temporary, path)
    if startup_output is not None:
        startup_output(path)
    if durable:
        sync_directory(path.parent)
    if observer is not None:
        observer.settle(path)


def _read(path):
    # The snapshot document reader intentionally aliases missing/type failures.
    # Control state needs to distinguish a not-yet-published first checkpoint.
    path.lstat()
    return strict_json_loads(read_bounded_document(path, InventoryLimits(document_bytes=2 * 1024 * 1024)))


def _lock(path, *, blocking=False):
    descriptor = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB))
    except BaseException:
        os.close(descriptor)
        raise
    return descriptor


def _control_lock(path):
    # Status probes briefly acquire flock too; they are not evidence of a job.
    deadline = time.monotonic() + 0.1
    while True:
        try:
            return _lock(path)
        except BlockingIOError as error:
            if time.monotonic() >= deadline:
                raise BackupJobActive('backup ownership is active; inspect status') from error
            time.sleep(0.005)


@contextmanager
def _observe_lease(path):
    try:
        descriptor = os.open(path,os.O_RDONLY|os.O_NOFOLLOW)
    except FileNotFoundError:
        yield False  # Observers must not allocate previously absent controls.
        return
    try:
        try:
            fcntl.flock(descriptor,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            yield True
        else:
            yield False
    finally:
        os.close(descriptor)


def _held(path):
    with _observe_lease(path) as held:
        return held


def _capture_root(home, request):
    return Path(request.get('generation_root', str(home / 'capture')))


def _entries(root, capacity):
    names = []
    with os.scandir(root) as entries:
        for entry in entries:
            if len(names) >= capacity:
                raise SnapshotResourceRefusal('retained generation entry capacity exceeded; nothing deleted')
            names.append(entry.name)
    return names


def _generation(home):
    """Bounded shared-root delta discovery, including a pre-checkpoint crash.

    The exclusive worker lease prevents another job adding a generation during
    this request. The immutable baseline excludes every earlier retained job.
    Legacy requests keep their original per-job capture root and eight-entry cap.
    """
    request = _read(home / 'request.json')
    if request.get('backend', {}).get('kind') == 'restic-online-v1':
        from .backup_repository import generation
        return generation(request)
    root = _capture_root(home, request)
    baseline = set(request.get('generation_baseline', []))
    capacity = request['limits'].get('max_generation_entries', 8)
    found = []
    # Once a successor starts, its delta must not become part of this job.
    try:
        fixed = _read(home / 'generation.json')
    except FileNotFoundError:
        fixed = None
    if fixed is not None:
        if not fixed.get('pending'):
            return Path(fixed['path']) if fixed['path'] else None
    for name in _entries(root, capacity):
        if name not in baseline and name.startswith('.lattice-online-') and name.endswith('.work'):
            entry = root / name
            if entry.is_symlink() or not entry.is_dir():
                raise OSError('capture work domain is redirected')
            found.append(root / name[:-5])
    if len(found) > 1:
        raise OSError('ambiguous capture generation')
    return found[0] if found else None


def _capture_status(home):
    generation = _generation(home)
    if generation is None:
        return None, None
    try:
        status = _read(generation.with_name(generation.name + '.work') / 'status.json')
        request = _read(home / 'request.json')
        if request.get('backend', {}).get('kind') == 'restic-online-v1':
            from .backup_repository import progress
            status = progress(request, generation, status)
        return generation, status
    except FileNotFoundError:
        return generation, None


def _observe(pid):
    """Process observations run off the control loop; unknown never aliases zero."""
    result = {'rss_bytes': None, 'cpu_seconds': None, 'io_read_bytes': None, 'io_write_bytes': None,
              'errors': {}, 'sampled_at': stamp()}
    result.update(observe_process(pid, os.getpid()))
    # procfs I/O is optional; macOS has no procfs. Do not invent an I/O count.
    if sys.platform.startswith('linux'):
        try:
            io = dict(line.split(': ') for line in Path(f'/proc/{pid}/io').read_text().splitlines())
            result.update(io_read_bytes=int(io['read_bytes']), io_write_bytes=int(io['write_bytes']))
        except (OSError, ValueError, KeyError) as error:
            result['errors']['io'] = str(error)
    else:
        result['errors']['io'] = 'OS byte I/O counters unavailable through this adapter'
    return result


def _observe_filesystem(source, home):
    """Keep disk/WAL enforcement independent of a stalled process query."""
    result = {'errors': {}, 'filesystem_sampled_at': stamp()}
    try:
        result['free_bytes'] = shutil.disk_usage(home).free
        # Shared-volume allocation is a conservative growth signal, not job usage.
        result['free_basis'] = 'shared filesystem available bytes; includes unrelated writers'
    except OSError as error:
        result['free_bytes'] = None
        result['errors']['free'] = str(error)
    try:
        result['wal_bytes'] = (source / 'lattice.sqlite3-wal').stat().st_size
    except FileNotFoundError:
        result['wal_bytes'] = 0
    except OSError as error:
        result['wal_bytes'] = None
        result['errors']['wal'] = str(error)
    return result


class _BaselineProgress:
    """Bounded publication between committed pages; never enters a sampler."""
    def __init__(self, home, state, started, filesystem):
        self.home, self.state, self.started = home, state, started
        self.filesystem = filesystem
        self.last_stage = None
        self.last_published = None

    def __call__(self, checkpoint, startup_output):
        now = time.monotonic()
        stage = checkpoint['stage']
        if (stage == self.last_stage and self.last_published is not None
                and now-self.last_published < 0.5):
            return
        observed, measured = self.filesystem()
        startup = checkpoint.get('startup_allocation')
        progress = dict(checkpoint, attempt_id=self.state['attempt_id'],
            published_epoch=time.time(),
            filesystem=dict(observed, age_seconds=now-measured) if observed is not None else None,
            startup_allocation=dict(startup, age_seconds=now-startup['sampled_monotonic']) if startup else None,
            process_resources={'rss_bytes': None, 'cpu_seconds': None, 'age_seconds': None,
                'reason': 'process observation starts after baseline; not sampled here'},
            throughput=None, throughput_basis='work counters include replay and legacy prior work is unknown')
        self.state.update(baseline_progress=progress, elapsed_seconds=now-self.started, updated_at=stamp())
        # Startup outputs are queued as metadata, then charged by the ledger
        # after this callback. No observer/sample/SQL can reenter publication.
        _atomic(self.home/'status.json', self.state,
            durable=stage != self.last_stage, observe=False, startup_output=startup_output)
        self.last_stage, self.last_published = stage, now


class BackupWorker:
    """Synchronous control API; assemble behind off-loop service routes later.

    One active job per control root. A dead supervisor leaves a discoverable
    orphan, which must be explicitly resumed or abandoned. Polling
    reads bounded status files, not historical job lists or payload trees.
    """
    def __init__(self, root: Path, *, launch_adapter=None):
        self.launch_adapter = launch_adapter
        self.root = root.expanduser().absolute()
        if not self.root.is_dir():
            before_effect((self.root,), 'worker.constructor-unclassified')
            self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        if self.root.is_symlink():
            raise OSError('backup control root is redirected')
        self.root = self.root.resolve()

    def home(self, job_id):
        if not isinstance(job_id, str) or len(job_id) != 32 or any(c not in '0123456789abcdef' for c in job_id):
            raise ValueError('invalid backup job identity')
        home = self.root / job_id
        if home.is_symlink():
            raise OSError('backup job is redirected')
        return home

    @write_route(lambda self, *a, **k: (self.root,), 'worker.submit-unclassified')
    def submit(self, source: Path, *, limits: WorkerLimits, capture_limits: CaptureLimits,
               row_limits: InventoryLimits = InventoryLimits(), reason: str,
               source_revision: str | None = None, consumer=None, inherited_fds=(), backend=None):
        inherited_fds = _open_descriptors(inherited_fds)
        source = source.expanduser().resolve(strict=True)
        if self.root == source or any(self.root.is_relative_to(source / name) for name in
                                      ('blobs', 'acceptance', 'model-runs', 'durable-runs')):
            raise ValueError('job domain must be outside retained source roots')
        lease = _control_lock(self.root / 'worker.lock')
        operations = ExitStack()
        try:
            from .backup_repository import bind
            from .repository_operation import operation
            owned = None
            if isinstance(backend, dict) and backend.get('kind') == 'restic-online-v1':
                owned = operations.enter_context(operation(backend['repository']))
            backend = bind(backend, source, operation_lease=owned)
            if backend['kind'] == 'restic-online-v1' and not consumer:
                raise ValueError('incremental publication requires retained independent validation limits')
            if (self.root / 'active.json').exists():
                prior_id = _read(self.root / 'active.json')['job_id']
                prior = self.status(prior_id, _owns_lease=True)
                previous_request = _read(self.home(prior_id) / 'request.json')
                if owned is not None and previous_request.get('backend', {}).get('repository') == backend['repository']:
                    from .backup_repository import retire_success
                    retire_success(previous_request, self.home(prior_id), owned, worker_fd=lease)
                if prior['state'] not in TERMINAL:
                    raise RuntimeError('previous job needs inspection/exact-generation resume')
                if consumer is not None and prior['state'] not in {'complete', 'abandoned'}:
                    raise BackupJobActive('scheduled predecessor requires explicit resume/reconciliation or abandonment; no automatic successor')
                # Freeze the prior job's delta before a successor adds entries.
                previous_home = self.home(prior_id)
                if prior['state'] != 'abandoned':
                    generation = _generation(previous_home)
                    _atomic(previous_home / 'generation.json', {'path': str(generation) if generation else None})
            generation_root = self.root / 'generations'
            generation_root.mkdir(mode=0o700, exist_ok=True)
            if generation_root.is_symlink():
                raise OSError('shared generation root is redirected')
            try:
                baseline = _entries(generation_root, limits.max_generation_entries)
                if len(baseline) + 2 > limits.max_generation_entries:
                    raise SnapshotResourceRefusal('retained generation entry capacity reached; nothing deleted')
            except SnapshotResourceRefusal as error:
                refusals = self.root / 'refusals'
                refusals.mkdir(mode=0o700, exist_ok=True)
                refused = {'source': str(source), 'source_identity': _input_identity(source),
                           'reason': str(error), 'limits': asdict(limits), 'at': stamp(), 'epoch': time.time()}
                _atomic(refusals / (uuid.uuid4().hex + '.json'), refused)
                _atomic(self.root / 'last-refusal.json', refused)
                raise
            job_id = uuid.uuid4().hex
            home = self.home(job_id)
            home.mkdir(mode=0o700)
            for name in ('tmp', 'attempts'):
                (home / name).mkdir(mode=0o700)
            code = _code()
            body = {'job_id': job_id, 'backend': backend, 'source': str(source), 'source_identity': _input_identity(source),
                    'source_root_identity': _input_identity(source)[0],
                    'generation_root': str(generation_root), 'generation_baseline': baseline,
                    'source_revision': source_revision, 'reason': reason, 'code': code,
                    'python': {'executable': sys.executable, 'version': sys.version, 'sqlite': sqlite3.sqlite_version},
                    'limits': asdict(limits), 'capture_limits': asdict(capture_limits), 'row_limits': asdict(row_limits),
                    'environment': _environment(home),
                    'created_at': stamp()}
            if consumer is not None:
                body['consumer'] = consumer
            body['generated_object'] = generated_object(kind='backup-job', schema_name='backup-job',
                schema_version=3, subject='lattice:backup:' + job_id, sources=[{'ref': path, 'revision': None, 'sha256': digest}
                                                          for path, digest in code.items()])
            _atomic(home / 'request.json', body)
            _atomic(self.root / 'active.json', {'job_id': job_id})
            if owned is not None:
                self._launch(home, lease, resume=None, inherited_fds=(*inherited_fds, owned.fd), operation_fd=owned.fd, operation_lease=owned)
            elif inherited_fds:
                self._launch(home, lease, resume=None, inherited_fds=inherited_fds)
            else:
                self._launch(home, lease, resume=None)
            return job_id
        finally:
            operations.close()
            os.close(lease)

    @write_route(lambda self, job_id, *a, **k: (self.home(job_id),), 'worker.resume')
    def resume(self, job_id, *, inherited_fds=(), recovery=None):
        inherited_fds = _open_descriptors(inherited_fds)
        home = self.home(job_id)
        retained = _read(home / 'status.json')
        request = _read(home / 'request.json')
        if request.get('backend', {}).get('kind') == 'restic-online-v1':
            from .backup_repository import successful_receipt, retire_success
            if successful_receipt(request,home) is not None:
                from .recovered_quiescence import worker_ownership
                from .repository_operation import operation
                with worker_ownership(self.root/'worker.lock') as owner, operation(request['backend']['repository']) as owned:
                    result = retire_success(request,home,owned,worker_fd=owner.fd,resume=True)
                return dict(state='complete',payload_retirement=result,redispatched=False)
        attempt_id = retained.get('attempt_id')
        if attempt_id and (home/'attempts'/attempt_id/'finalizer-intent.json').exists():
            from .backup_finalization import resume_finalizer
            return resume_finalizer(home, attempt_id)
        from .recovered_quiescence import worker_ownership, recover_before_dispatch
        operations = ExitStack()
        try:
            ownership = operations.enter_context(worker_ownership(self.root / 'worker.lock'))
            lease = ownership.fd
            if _read(self.root / 'active.json')['job_id'] != job_id:
                raise RuntimeError('only the active retained job can resume; inspect its publication first')
            request = _read(home / 'request.json')
            owned = None
            if request.get('backend', {}).get('kind') == 'restic-online-v1':
                from .backup_repository import successful_receipt, retire_success
                from .repository_operation import operation
                owned = operations.enter_context(operation(request['backend']['repository']))
                if recovery is None and self.launch_adapter is not None:
                    from .backup_finalization import recovery_dependencies
                    recovery = recovery_dependencies(home, self.launch_adapter.closure_qualification)
                recovered = recover_before_dispatch(home, request, ownership, owned, dependencies=recovery)
                if recovered is not None:
                    return recovered  # Accounting/ack recovery never redispatches capture.
                if successful_receipt(request, home) is not None:
                    retire_success(request, home, owned, worker_fd=lease)
                    return
            from .launchd_backup import refuse_redispatch
            refuse_redispatch(home)
            if self.status(job_id, _owns_lease=True)['state'] in {'complete', 'abandoned'}:
                raise RuntimeError('complete/abandoned job cannot resume; submit a successor')
            request = _read(home / 'request.json')
            from .repository_operation import operation
            _check_binding(request)
            generation = _generation(home)
            # Keep the original request, config, sealed image and application state.
            if owned is not None:
                self._launch(home, lease, resume=generation, inherited_fds=(*inherited_fds, owned.fd), operation_fd=owned.fd, operation_lease=owned)
            elif inherited_fds:
                self._launch(home, lease, resume=generation, inherited_fds=inherited_fds)
            else:
                self._launch(home, lease, resume=generation)
        finally:
            operations.close()

    def _launch(self, home, lease, *, resume, inherited_fds=(), operation_fd=None, operation_lease=None):
        attempt_id = uuid.uuid4().hex
        native_takeover = None
        if operation_fd is not None:
            from .backup_allocation import native_takeover_snapshot
            request = _read(home / 'request.json')
            if operation_lease is None or operation_lease.fd != operation_fd:
                raise OSError('native reconciliation requires a fresh launcher operation lease')
            native_takeover = native_takeover_snapshot(request['backend']['repository'],
                request['backend']['control'], operation_lease,
                execution='capture-'+request['job_id'], attempt_id=attempt_id)
        attempt = home / 'attempts' / attempt_id
        attempt.mkdir(mode=0o700)
        sync_directory(home / 'attempts')
        _atomic(attempt / 'launch.json', {'attempt_id': attempt_id, 'resume': str(resume) if resume else None, 'operation_fd': operation_fd,
                'request_sha256': _digest(home / 'request.json'), 'started_at': stamp(), 'started_epoch': time.time(),
                'native_takeover': native_takeover,
                'lifetime_route': 'launchd-foreground-v1' if self.launch_adapter is not None else None})
        if resume is None:
            _atomic(home / 'generation.json', {'path': None, 'pending': True})
        _atomic(home / 'status.json', {'state': 'prepared', 'attempt_id': attempt_id, 'updated_at': stamp()})
        if self.launch_adapter is not None:
            from .launchd_backup import LaunchdAdapter
            if not isinstance(self.launch_adapter, LaunchdAdapter):
                raise TypeError('explicit concrete launchd adapter required')
            self.launch_adapter.launch(home, attempt_id, lease, inherited_fds, operation_fd)
            return
        env = _read(home / 'request.json')['environment']
        with (attempt / 'supervisor.log').open('ab') as output:
            process = subprocess.Popen([sys.executable, '-m', 'lattice.backup_worker', 'supervise', str(home),
                                        attempt_id, str(lease), *map(str, inherited_fds)], stdin=subprocess.DEVNULL, stdout=output,
                                       stderr=output, start_new_session=True, pass_fds=(lease, *inherited_fds), env=env)
        # No wait: the supervisor owns capture. Popen identity is retained only
        # for this launcher's reap; the filesystem lease governs reattachment.
        threading.Thread(target=process.wait, daemon=True).start()

    @write_route(lambda self, job_id, *a, **k: (self.home(job_id),), 'worker.cancel')
    def cancel(self, job_id):
        home = self.home(job_id)
        current = self.status(job_id)
        retirement = current.get('payload_retirement') or {}
        if current['state']=='complete' and retirement.get('phase') not in {None,'not-started','complete'}:
            from .payload_retirement import cancel as cancel_retirement
            return dict(current,cancellation=cancel_retirement(home,current['attempt_id']))
        gate = _control_lock(home/'completion.lock')
        try:
            status = self.status(job_id)
            if status['state'] in TERMINAL or not status['ownership_held']:
                return dict(status, cancellation='not active; resume, reconcile or abandon explicitly')
            if not status.get('attempt_id'):
                return dict(status, cancellation='launch not yet inspectable; retry cancellation')
            _atomic(home / 'attempts' / status['attempt_id'] / 'cancel.json', {'requested_at': stamp()})
            return dict(self.status(job_id), cancellation='operator cancellation requested')
        finally:
            os.close(gate)

    @write_route(lambda self, job_id, *a, **k: (self.home(job_id),), 'worker.abandon')
    def abandon(self, job_id, *, reason):
        """Release an incompatible/orphaned job without deleting any evidence."""
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError('abandonment requires an operator reason')
        lease = _control_lock(self.root / 'worker.lock')
        try:
            home = self.home(job_id)
            if _held(home / 'supervisor.lock'):
                raise BackupJobActive('supervisor still active')
            status = self.status(job_id, _owns_lease=True)
            if status['state'] == 'complete':
                raise RuntimeError('complete job cannot be abandoned')
            if status['state'] == 'abandoned':
                return status
            generation = candidate = observation_error = None
            try:
                generation = _generation(home)
                _atomic(home / 'generation.json', {'path': str(generation) if generation else None})
                candidate = _publication_candidate(home, generation)
            except (OSError, ValueError, sqlite3.Error) as error:
                # Damaged controls are retained. An explicit disposition must
                # remain possible without hand-editing or deleting their bytes.
                observation_error = f'{type(error).__name__}: {error}'
            dispositions = home / 'dispositions'
            dispositions.mkdir(mode=0o700, exist_ok=True)
            receipt = {'job_id': job_id, 'reason': reason, 'at': stamp(),
                       'request_sha256': _digest(home / 'request.json'),
                       'generation': str(generation) if generation else None,
                       'unreconciled_publication': candidate, 'previous_state': status['state'],
                       'unreconciled_observation_error': observation_error}
            receipt['generated_object'] = generated_object(kind='backup-disposition', schema_name='backup-disposition',
                subject='lattice:backup:' + job_id, sources=[{'ref': str(home / 'request.json'),
                                                          'revision': None,
                                                          'sha256': receipt['request_sha256']}])
            _atomic(dispositions / (uuid.uuid4().hex + '.json'), receipt)
            status.update(state='abandoned', disposition=receipt, updated_at=stamp())
            if status.get('attempt_id'):
                _atomic(home / 'attempts' / status['attempt_id'] / 'abandoned.json', receipt)
            _atomic(home / 'status.json', status)
            return status
        finally:
            os.close(lease)

    @write_route(lambda self, job_id, *a, **k: (self.home(job_id),), 'worker.reconcile')
    def reconcile(self, job_id, *, cancel=None):
        """Explicitly verify a raced publication; never replay or signal work.

        This can perform full capture verification and belongs off the event loop.
        A current verifier may reject old formats; evidence then remains retained.
        """
        lease = _control_lock(self.root / 'worker.lock')
        try:
            home = self.home(job_id)
            request = _read(home / 'request.json')
            if request.get('backend', {}).get('kind') == 'restic-online-v1':
                raise RuntimeError('incremental publication requires supervised exact-generation resume')
            if request.get('consumer', {}).get('independent_validation_required'):
                raise RuntimeError('scheduled publication qualification requires supervised exact-generation resume')
            candidate = _publication_candidate(home, _generation(home))
            if not candidate:
                raise RuntimeError('no retained publication to reconcile')
            from .snapshot_capture import verify_online_snapshot
            publication = Path(candidate)
            config = CaptureLimits(**request['capture_limits'])
            resources = JobResources(directory=home / 'tmp', max_spool_bytes=config.max_spool_bytes,
                                     deadline=time.monotonic() + config.deadline_seconds, cancel=cancel)
            manifest = verify_online_snapshot(publication, limits=InventoryLimits(**request['row_limits']),
                                              resources=resources)
            independent = _consumer_validation(request, publication, home / 'tmp')
            resources.poll(force=True)
            receipt = _receipt(request, publication, manifest, resources=resources)
            if independent is not None:
                receipt['independent_validation'] = independent
            promoted = _promote(self.root, request, receipt)
            receipt = dict(receipt, promoted=promoted, reconciled_at=stamp())
            receipts = home / 'reconciliations'
            receipts.mkdir(mode=0o700, exist_ok=True)
            _atomic(receipts / (uuid.uuid4().hex + '.json'), receipt)
            return receipt
        finally:
            os.close(lease)

    def status(self, job_id, *, _owns_lease=False):
        home = self.home(job_id)
        try:
            result = _read(home / 'status.json')
        except (OSError, ValueError) as error:
            # A crash may precede first status publication; request is authority
            # for discoverability. Do not invent a child/attempt identity.
            _read(home / 'request.json')
            result = {'state': 'orphaned', 'attempt_id': None, 'status_observation_error': str(error)}
        request = _read(home / 'request.json')
        if request.get('backend', {}).get('kind') == 'restic-online-v1':
            from .backup_repository import successful_receipt
            success = successful_receipt(request, home)
            if success is not None:
                result.update(state='complete', publication=success[1], failure=None)
                from .payload_retirement import status as retirement_status
                try:
                    result['payload_retirement'] = retirement_status(home,success[0]['attempt_id'])
                except (OSError,ValueError,KeyError) as error:
                    result['payload_retirement'] = dict(state='pending',observation_error=str(error),continuation='inspect then resume')
        launch = None
        if result.get('attempt_id'):
            try:
                launch = _read(home / 'attempts' / result['attempt_id'] / 'launch.json')
            except (OSError, ValueError) as error:
                result['launch_observation_error'] = str(error)
        if launch and launch.get('lifetime_route') == 'launchd-foreground-v1' and result['state']=='complete':
            from .finalization_tail import completed
            if completed(home,result['attempt_id']) is None:
                result.update(state='finalizing',phase='awaiting-finalizer-tail-commit')
        if _owns_lease:
            ownership_held = False
            supervisor_alive = _held(home / 'supervisor.lock')
        else:
            # A supervisor inherits ownership and closes its own lock first.
            # Read ownership first and hold an idle observation until the
            # supervisor probe ends, so neither exit nor admission can mix
            # observations into an alive-but-unowned supervisor.
            with _observe_lease(self.root / 'worker.lock') as ownership_held:
                supervisor_alive = _held(home / 'supervisor.lock')
        result.update(job_id=job_id, supervisor_alive=supervisor_alive,
                      ownership_held=ownership_held, request=str(home / 'request.json'))
        # A different process cannot reconstruct the supervisor's monotonic
        # interval from a local wall timestamp. Preserve its last observation.
        result.setdefault('elapsed_seconds', None)
        result['elapsed_basis'] = 'last supervisor monotonic observation; may be stale after exit'
        if not supervisor_alive and result['state'] not in TERMINAL and result['state'] != 'interrupted':
            result['state'] = 'starting' if result['state'] == 'prepared' and ownership_held else 'orphaned'
            result['recovery'] = 'inspect retained generation; resume only after ownership lease is released'
        if launch and launch.get('lifetime_route') == 'launchd-foreground-v1':
            from .finalization_tail import read as read_tail
            tail_path = home/'attempts'/result['attempt_id']/'finalizer-tail.bin'
            try:
                checkpoint = read_tail(tail_path)
                tail = checkpoint['body']
                from .native_settlement import source
                if tail['request'] != source(home/'request.json')[0] or tail['attempt_id'] != result['attempt_id']:
                    raise OSError('finalizer status binding differs')
                active = _held(tail_path.parent/'finalizer.lock')
                from .finalization_tail import completed
                accepted = completed(home,result['attempt_id']) if tail['phase']=='complete' else None
                phase = 'commit-pending' if tail['phase']=='complete' and accepted is None else tail['phase']
                result['finalizer'] = dict(phase=phase,sequence=checkpoint['sequence'],
                    active=active,failure=tail.get('failure'),result=accepted.get('result') if accepted else None,
                    continuation='complete' if accepted else 'explicit resume under independent owner',
                    allocation_basis='retained positive inode maxima; acceptance pending until tail commit')
                if accepted is None and not supervisor_alive:
                    result.update(state='finalizing' if active else 'interrupted',phase='finalizer-'+phase)
            except FileNotFoundError:
                result['finalizer'] = dict(phase='not-initialized',continuation='inspect retained dispatch intent')
            except (OSError,ValueError,KeyError) as error:
                result.update(state='refused',finalizer_observation_error=str(error))
        try:
            generation, capture = _capture_status(home)
        except (OSError, ValueError) as error:
            # Preserve the last supervised checkpoint when the current control
            # document is unreadable; expose stale observation explicitly.
            generation, capture = result.get('generation'), result.get('capture')
            result['capture_observation_error'] = str(error)
        result['generation'] = str(generation) if generation else None
        result['capture'] = capture
        result.update(_resource_status(capture))
        result['resource_controls'] = None
        result['independent_validation'] = None
        if result.get('attempt_id'):
            try:
                result['resource_controls'] = _read(home / 'attempts' / result['attempt_id'] / 'resource-controls.json')
            except FileNotFoundError:
                pass  # No capture controls were published before gate refusal.
            except (OSError, ValueError) as error:
                result['resource_controls_observation_error'] = str(error)
            try:
                result['independent_validation'] = _read(home / 'attempts' / result['attempt_id'] / 'independent-validation.json')
            except FileNotFoundError:
                pass  # Validation has not started, or this is a legacy request.
            except (OSError, ValueError) as error:
                result['independent_validation_observation_error'] = str(error)
        validation = result['independent_validation']
        if validation and validation['state'] == 'running':
            if ownership_held:
                result['phase'] = 'independent-validation'
            else:
                result['independent_validation'] = dict(validation, state='interrupted',
                    observation='last validation checkpoint was running; no completed conclusion established')
        baseline = result.get('baseline_progress')
        if baseline is not None:
            active = (supervisor_alive and (ownership_held or _owns_lease)
                and result['state'] == 'active' and result.get('phase') == 'allocation-baseline'
                and baseline.get('attempt_id') == result.get('attempt_id'))
            age = time.time()-baseline['checkpoint_epoch']
            publication_age = time.time()-baseline['published_epoch']
            result['baseline_progress'] = dict(baseline, owner_active=active, stale=not active,
                status='owner-active; last committed checkpoint' if active else 'stale; owner or baseline phase no longer active',
                checkpoint_age_seconds=age if age >= 0 else None,
                publication_age_seconds=publication_age if publication_age >= 0 else None,
                age_basis='wall observation; clock changes may invalidate ages; resource ages are at publication')
        if capture is not None:
            result['latest_durable_checkpoint'] = capture['latest_durable_checkpoint']
        elif baseline is not None:
            result['latest_durable_checkpoint'] = {
                key: baseline[key] for key in ('execution', 'sequence', 'checkpoint_at', 'stage', 'cursor')}
        result['progress'] = {'complete': capture['completed_files'] if capture else None,
            'active': capture['active'] if capture else result.get('phase'),
            'remaining': capture['remaining_files'] if capture else None,
            'failed': result.get('failure') or (capture or {}).get('failed'),
            'basis': 'known capture census; concurrent creations are not exhaustively covered'}
        return result

    def protection(self, *, max_age_seconds: float):
        if not math.isfinite(max_age_seconds) or max_age_seconds <= 0:
            raise ValueError('protection age must be finite and positive')
        good = _committed_good(self.root)
        current = self.status(_read(self.root / 'active.json')['job_id']) if (self.root / 'active.json').exists() else None
        age, time_state = _boundary_age(good)
        applicable = False
        identity_error = None
        if good and good.get('source') and good.get('source_identity'):
            try:
                applicable = _input_identity(Path(good['source'])) == good['source_identity']
            except OSError as error:
                identity_error = str(error)
        elif good:
            identity_error = 'legacy receipt lacks source-generation applicability proof'
        if good and current:
            expected_source = _read(self.home(current['job_id']) / 'request.json')['source']
            applicable = applicable and expected_source == good.get('source')
        try:
            refused = _read(self.root / 'last-refusal.json')
        except FileNotFoundError:
            refused = None
        state = 'unprotected' if good is None else 'protected'
        if age is not None and age > max_age_seconds:
            state = 'overdue'
        if current and current['state'] in {'failed', 'cancelled', 'orphaned', 'refused', 'interrupted', 'abandoned'}:
            state = 'degraded' if current['state'] != 'refused' else 'refused'
        if refused and (not good or refused['epoch'] > good.get('verified_epoch', 0)):
            state = 'refused'
        if age is not None and age > max_age_seconds:
            state = 'overdue'
        if good is None or not applicable:
            state = 'unprotected'
        elif state == 'protected' and age is None:
            state = 'time-unknown' if time_state == 'legacy-unknown' else 'clock-uncertain'
        return {'status': state, 'overdue': age is not None and age > max_age_seconds,
                'publication_applies_to_current_source': applicable, 'source_observation_error': identity_error,
                'latest_admission_refusal': refused,
                'recovery_boundary_time_state': time_state,
                'recovery_boundary_age_seconds': age, 'latest_verified_publication': good,
                'current': current, 'service_health': 'independent; not assessed here',
                'scope': 'sealed SQLite boundary plus interval retention; excludes later writes'}


def _check_runtime_binding(request):
    if request['code'] != _code() or request['python'] != {
            'executable': sys.executable, 'version': sys.version, 'sqlite': sqlite3.sqlite_version}:
        raise OSError('backup code/runtime binding changed')


def _check_binding(request, *, require_source=True):
    _check_runtime_binding(request)
    # Independent finalization closes retained effects without reading input.
    # Runtime, backend and external bindings remain mandatory for every role.
    if require_source and _input_identity(Path(request['source'])) != request['source_identity']:
        raise OSError('backup source identity changed')
    from .backup_repository import check
    check(request)
    for path, digest in request.get('consumer', {}).get('external_bindings', {}).items():
        if _digest(Path(path)) != digest:
            raise OSError('backup operator external binding changed: ' + path)


def _open_descriptors(descriptors):
    # Only descriptors held by this caller cross exec. Saved numbers in control
    # files never authorize a future lease or signal.
    result = tuple(descriptors)
    if any(type(fd) is not int or fd < 3 for fd in result) or len(set(result)) != len(result):
        raise ValueError('invalid inherited backup leases')
    for fd in result:
        os.fstat(fd)
    return result


def _consumer_validation(request, publication, spool):
    if not request.get('consumer', {}).get('independent_validation_required'):
        return None
    from .backup_operator import verify_publication
    # Older operator requests already retain the complete row/capture budgets.
    # Reproduce their limits without importing current verifier defaults.
    limits = request['consumer'].get('validation_limits') or {
        **request['row_limits'], 'spool_bytes': request['capture_limits']['max_spool_bytes']}
    return verify_publication(publication, spool_directory=spool, limits=limits)


def _publication_candidate(home, generation):
    """Read one known generation's publication pointer, without a history walk."""
    request = _read(home / 'request.json')
    if request.get('backend', {}).get('kind') == 'restic-online-v1':
        candidate = Path(request['backend']['control']) / ('checkpoint-' + request['job_id']) / 'result.json'
        return 'restic:' + _read(candidate)['snapshot'] if candidate.exists() else None
    if generation is None:
        return None
    state = generation.with_name(generation.name + '.work') / 'state.sqlite3'
    if state.is_symlink():
        raise OSError('capture state redirected')
    if not state.exists():
        return None
    with sqlite3.connect(state.as_uri() + '?mode=ro', uri=True) as db:
        row = db.execute("SELECT value FROM meta WHERE key='final'").fetchone()
    if row is None:
        return None
    candidate = Path(strict_json_loads(row[0]))
    if candidate.parent != _capture_root(home, request) or candidate.is_symlink():
        raise OSError('publication outside bound generation root')
    return str(candidate) if (candidate / 'snapshot.json').is_file() else None


def _receipt(request, publication, manifest, *, resources=None, controls=None):
    if publication.parent != Path(request.get('generation_root', str(publication.parent))):
        raise OSError('capture publication outside bound root')
    binding = manifest['generation_binding']
    expected = [part for pair in request['source_identity'] for part in pair]
    if binding['source'] != request['source'] or binding['source_identity'] != expected:
        raise OSError('capture publication source-generation mismatch')
    # Receipt fields come from the verified seal, never finish time or local TZ.
    capture = manifest['capture']
    epoch, utc = capture.get('sealed_epoch'), capture.get('sealed_at_utc')
    if 'sealed_epoch' in capture or 'sealed_at_utc' in capture:
        if type(epoch) not in (int, float) or not math.isfinite(epoch) or epoch <= 0 or not isinstance(utc, str):
            raise OSError('verified seal epoch/UTC invalid')
        try:
            expected_utc = datetime.fromtimestamp(epoch, timezone.utc).strftime('%Y%m%dT%H%M%SZ+00')
        except (OSError, ValueError, OverflowError) as error:
            raise OSError('verified seal epoch/UTC invalid') from error
        if expected_utc != utc:
            raise OSError('verified seal epoch/UTC differs')
    basis = (capture.get('sealed_clock_basis') or 'capture epoch; clock basis unspecified') if epoch is not None else 'legacy local timestamp; epoch/timezone unknown'
    receipt = {'path': str(publication), 'manifest_sha256': _digest(publication / 'snapshot.json'),
            'artifact_id': manifest['generated_object']['artifact_id'], 'sealed_at': manifest['capture']['sealed_at'],
            'sealed_epoch': epoch, 'sealed_at_utc': utc, 'sealed_clock_basis': basis,
            'age_basis': basis, 'database': manifest['database'],
            'source': request['source'], 'source_identity': request['source_identity'],
            'verified_at': stamp(), 'verified_epoch': time.time(), 'job_id': request['job_id'],
            'verification': 'create_online_snapshot verification before publication or explicit reconciliation',
            'resource_accounting': _resource_status({'resources': resources.metrics()} if resources else None),
            'resource_controls': controls}
    receipt['generated_object'] = generated_object(kind='backup-publication-verification',
        schema_name='backup-publication-verification', schema_version=2, subject='lattice:backup:' + request['job_id'],
        role='attestation', binding={'artifact_id': receipt['artifact_id'], 'sha256': receipt['manifest_sha256']},
        validator={'name': 'lattice.snapshot_capture', 'version': '0.3.1'}, result='pass')
    return receipt


def _boundary_age(receipt):
    if receipt is None:
        return None, 'absent'
    epoch = receipt.get('sealed_epoch')
    if type(epoch) not in (int, float) or not math.isfinite(epoch) or epoch <= 0:
        return None, 'legacy-unknown'
    # Old worker receipts explicitly interpreted local stamps. Preserve their
    # bytes, but do not promote that interpretation into a verified epoch.
    if 'legacy local wall time' in (receipt.get('age_basis') or ''):
        return None, 'legacy-unknown'
    age = time.time() - epoch
    if age < 0:
        return None, 'clock-before-seal'
    verified = receipt.get('verified_epoch')
    if type(verified) in (int, float) and math.isfinite(verified):
        if verified < epoch:
            return None, 'clock-reversed-during-verification'
        if age < verified - epoch:
            return None, 'clock-before-verification'
    return age, 'wall-observation; external clock accuracy unqualified'


def _resource_status(capture):
    metrics = (capture or {}).get('resources')
    basis = ('partial: registered nested spools, temporary writers and sampled anonymous SQLite spill; no hard total-job cap'
             if metrics is not None else 'partial: absent/legacy capture accounting; nested and anonymous usage unknown')
    return {'spool_accounting': basis,
            'hard_total_job_cap': False,
            'capture_resources': metrics,
            'spool_bytes_complete': (capture or {}).get('spool_bytes_complete', False),
            'staging_bytes_complete': (capture or {}).get('staging_bytes_complete', False)}


def _committed_good(root):
    """Select the committed candidate or its retained committed predecessor.

    A publishing candidate never displaces protection or orders a later
    candidate. The fallback is flattened at publication, not a history chain.
    """
    try:
        candidate = _read(root/'last-good.json')
    except FileNotFoundError:
        return None
    for good in (candidate,candidate.get('previous_committed')):
        if good is None:
            continue
        bound = good.get('managed_finalization')
        if bound:
            from .backup_repository import successful_receipt
            home=Path(bound['home'])
            try:
                found=successful_receipt(_read(home/'request.json'),home)
            except (OSError,ValueError,KeyError) as error:
                warnings.warn('last-good candidate authority unavailable: '+str(error),RuntimeWarning)
                continue
            if found is None or found[0]['attempt_id']!=bound['attempt_id']:
                continue
            projection=dict(good)
            projection.pop('managed_finalization',None)
            projection.pop('previous_committed',None)
            if projection!=found[1]:
                warnings.warn('last-good projection differs from committed receipt',RuntimeWarning)
                continue
        result=dict(good)
        result.pop('previous_committed',None)
        return result
    return None


def _promote(root, request, receipt):
    # Source directory is the continuing subject; DB inode is the generation.
    # A rollback/restore may replace only the latter. Preserve that publication
    # as history, without claiming it protects the replacement generation.
    try:
        unchanged = _input_identity(Path(request['source'])) == request['source_identity']
    except OSError:
        unchanged = False
    if not unchanged:
        return False
    active = _read(root / 'active.json')['job_id']
    selected = _read(root / active / 'request.json')
    if (selected['source'], selected['source_identity']) != (request['source'], request['source_identity']):
        return False  # Historical verification cannot displace another subject.
    prior = _committed_good(root)
    if prior and prior.get('source_identity') == receipt['source_identity']:
        if prior['manifest_sha256'] == receipt['manifest_sha256'] and prior['path'] == receipt['path']:
            return True  # Idempotent reconciliation preserves exact last-good bytes.
        prior_epoch = prior.get('sealed_epoch') if _boundary_age(prior)[1] != 'legacy-unknown' else None
        epoch = receipt.get('sealed_epoch') if _boundary_age(receipt)[1] != 'legacy-unknown' else None
        if prior_epoch is not None and (epoch is None or prior_epoch > epoch):
            return False
        if active != request['job_id'] and (epoch is None or (prior_epoch is not None and prior_epoch >= epoch)):
            return False  # Legacy second-resolution timestamps cannot order a tie.
    publication=dict(receipt)
    if receipt.get('managed_finalization'):
        publication['previous_committed']=prior
    _atomic(root / 'last-good.json', publication)
    return True


def _refusal(observation, baseline_free, limits, capture, *, allocation_binding=None):
    if observation['free_bytes'] is None or observation['wal_bytes'] is None:
        return 'required disk/WAL observation unavailable'
    if observation['free_bytes'] < capture.min_free_bytes:
        return 'free disk budget exceeded'
    if observation['wal_bytes'] > capture.max_wal_bytes:
        return 'WAL budget exceeded'
    if limits.max_rss_bytes is not None:
        # A known breach wins even during degraded observation. Last-good is
        # diagnostic evidence, never substituted for the current RSS value.
        if observation['rss_bytes'] is not None and observation['rss_bytes'] > limits.max_rss_bytes:
            return 'RSS budget exceeded'
        freshness = observation.get('rss_observation')
        if freshness is None:
            if observation['rss_bytes'] is None:
                return 'required RSS observation unavailable'
        elif freshness['state'] == 'expired':
            return 'required RSS observation unavailable: freshness budget expired'
    if limits.max_volume_growth_bytes is not None:
        if allocation_binding is not None:
            from .backup_attribution import owned_growth
            try:
                growth = owned_growth(observation.get('owned_allocation'),
                    execution=allocation_binding[0], baseline=allocation_binding[1],
                    now=time.monotonic(), freshness_seconds=6.0)
            except (OSError, ValueError, TypeError) as error:
                return 'required owned allocation observation unavailable: '+str(error)
            if growth > limits.max_volume_growth_bytes:
                return 'owned allocation growth budget exceeded'
        else:
            # The non-repository Backup/5 path has no native allocation ledger.
            # Preserve its legacy pressure policy without calling it job usage.
            if baseline_free is None:
                return 'allocation baseline unavailable'
            if baseline_free - observation['free_bytes'] > limits.max_volume_growth_bytes:
                return 'shared-volume allocation growth budget exceeded'
    return None


def _sqlite_heap_budget(limits):
    """Apply only in the dedicated child, never a service/shared interpreter.

    sqlite3.h's hard heap limit covers all SQLite connections in a process.
    This closes allocator growth between RSS samples, not Python/kernel usage.
    An explicit SQLite budget or the smaller configured RSS ceiling supplies
    the bound. Neither is inferred from a disk budget; absence stays explicit.
    """
    budgets = [value for value in (limits.max_rss_bytes, limits.max_sqlite_heap_bytes) if value is not None]
    if not budgets:
        return {'sqlite_heap_limit_bytes': None, 'basis': 'SQLite/RSS ceiling not configured; SQLite heap uncapped',
                'hard_total_job_cap': False}
    budget = min(budgets)
    with closing(sqlite3.connect(':memory:')) as db:
        row = db.execute(f'PRAGMA hard_heap_limit={budget}').fetchone()
        if row is None or type(row[0]) is not int or not 0 < row[0] <= budget:
            raise SnapshotResourceRefusal('SQLite hard heap limit unavailable; configured allocation control not established')
        actual = row[0]
    return {'sqlite_heap_limit_bytes': actual,
            'basis': 'dedicated child SQLite allocator ceiling from configured SQLite/RSS budget; Python/RSS/disk sampled separately',
            'hard_total_job_cap': False}


def _finalization_refusal(state, reason):
    """Keep the initiating failure while retaining every teardown refusal.

    Accounting still downgrades an otherwise successful publication; a second
    failure must not erase the deadline/cancellation that initiated teardown.
    """
    state.setdefault('finalization_failures', []).append(reason)
    if not state.get('failure'):
        state.update(state='refused', failure=reason)


@retained_entry
def _supervise(home, attempt_id, lease, inherited_fds=(), *, managed_operation_fd=None):
    # worker.lock is already exclusively inherited. Wait out an observational
    # probe instead of letting that probe crash the only permitted supervisor.
    supervisor_lease = _lock(home / 'supervisor.lock', blocking=True)
    attempt = home / 'attempts' / attempt_id
    launch = _read(attempt / 'launch.json')
    request = _read(home / 'request.json')
    if launch.get('lifetime_route') == 'launchd-foreground-v1':
        from .launchd_backup import bound, read as managed_read
        intent, _ = bound(home, attempt_id)
        consumed = managed_read(attempt/'launch-consumed.json')
        if (consumed != managed_read(attempt/'caller-commit.json')
                or consumed['intent_sha256'] != _digest(attempt/'dispatch-intent.json')
                or consumed['ack_sha256'] != _digest(attempt/'ownership-ack.json')
                or managed_operation_fd is None or os.getpid() != os.getpgrp()):
            raise OSError('managed supervisor requires committed ownership handoff')
        launch = dict(launch, operation_fd=managed_operation_fd)
    elif managed_operation_fd is not None:
        raise OSError('managed descriptor on fallback route')
    limits = WorkerLimits(**request['limits'])
    capture_limits = CaptureLimits(**request['capture_limits'])
    state = {'state': 'active', 'attempt_id': attempt_id, 'supervisor_pid': os.getpid(), 'phase': 'launching'}
    process = None
    observer = None
    stopping = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stopping.set())
    signal.signal(signal.SIGINT, lambda *_: stopping.set())
    started = time.monotonic()
    failure = None
    source_lease = None
    allocation_stack = ExitStack()
    allocation = None
    repository_lease = None
    try:
        if request.get('backend', {}).get('kind') == 'restic-online-v1':
            from .repository_operation import OperationLease
            if launch['operation_fd'] not in inherited_fds:
                raise OSError('repository operation descriptor was not inherited')
            repository_lease = OperationLease.inherited(request['backend']['repository'], launch['operation_fd'])
        # Recovery/rollback takes EX here; ordinary SQLite writers do not.
        source_lease = os.open(Path(request['source']) / 'maintenance-writer.lock',
                               os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
        fcntl.flock(source_lease, fcntl.LOCK_SH | fcntl.LOCK_NB)
        resource_fds = (lease, *inherited_fds, source_lease)
        _check_binding(request)
        if repository_lease is not None:
            from .backup_allocation import observed_operation
            baseline_filesystem = [None, None]
            baseline_progress = _BaselineProgress(home, state, started, lambda: tuple(baseline_filesystem))
            def accounting_check():
                # Entry must remain cancellable before any payload writer. Once
                # entered, the child loop owns cancellation; mandatory accounting
                # and teardown still enforce the original wall/resource bounds.
                if allocation is None and (stopping.is_set() or (attempt/'cancel.json').exists()):
                    raise SnapshotCancelled('cancelled during allocation baseline; finite inventory retained')
                if time.monotonic()-started >= limits.wall_seconds:
                    raise SnapshotResourceRefusal('supervisor wall-time budget exceeded during allocation accounting')
                observed = _observe_filesystem(Path(request['source']),home)
                baseline_filesystem[:] = [observed, time.monotonic()]
                observed['rss_bytes'] = None
                # Enforce global pressure independently of baseline size and
                # child RSS, including before enabling any payload writer.
                from dataclasses import replace
                reason = _refusal(observed,None,replace(limits,
                    max_rss_bytes=None,max_volume_growth_bytes=None),capture_limits)
                if reason:
                    raise SnapshotResourceRefusal(reason)
            state.update(phase='allocation-baseline')
            _atomic(home/'status.json',dict(state,updated_at=stamp()))
            resources = JobResources(directory=home/'tmp',
                max_spool_bytes=min(capture_limits.max_spool_bytes,
                    limits.max_volume_growth_bytes or capture_limits.max_spool_bytes),
                deadline=started+limits.wall_seconds)
            from .installed_accounting import worker_options
            accounting_options = worker_options(request,attempt,lease,
                role='supervisor',managed=managed_operation_fd is not None)
            allocation = allocation_stack.enter_context(observed_operation(
                request['backend']['repository'],request['backend']['control'],repository_lease,
                execution='capture-'+request['job_id'],resources=resources,outputs=(home,),
                min_free_bytes=capture_limits.min_free_bytes,
                growth_bytes=limits.max_volume_growth_bytes,check=accounting_check,
                native_takeover=launch.get('native_takeover'), attempt_id=attempt_id,
                baseline_progress=baseline_progress,**accounting_options))
            if managed_operation_fd is not None:
                from .launchd_backup import cover_controls
                cover_controls(allocation, attempt)
        try:
            os.nice(10)  # Inherited by child; no unsafe preexec_fn in threaded service.
            state['priority'] = {'nice': os.getpriority(os.PRIO_PROCESS, 0), 'io_policy': 'OS background CPU priority; I/O throttling unqualified'}
        except OSError as error:
            state['priority'] = {'error': str(error), 'io_policy': 'unavailable'}
        with (attempt / 'child.log').open('ab') as output:
            mode = 'capture-managed' if managed_operation_fd is not None else 'capture'
            operation_args = [str(managed_operation_fd)] if managed_operation_fd is not None else []
            process = subprocess.Popen([sys.executable, '-B', '-m', 'lattice.backup_worker', mode, str(home), attempt_id,
                                        *operation_args, *map(str, resource_fds)],
                    stdin=subprocess.PIPE, stdout=output, stderr=output, pass_fds=resource_fds)
        state.update(child_pid=process.pid, child_identity=attempt_id, phase='awaiting-initial-observation')
        # Durable identity before gate release; Popen remains the signal authority.
        _atomic(home / 'status.json', dict(state, updated_at=stamp()))
        observation_started = time.monotonic()
        rss = RSSFreshness(observation_started, limits.rss_freshness_seconds, process.pid, attempt_id)
        # Leave time to schedule and consume a fresh sample, including an
        # initial failed query, even when the requested poll is very slow.
        poll_seconds = (min(limits.poll_seconds, limits.rss_freshness_seconds / 3)
                        if limits.max_rss_bytes is not None else limits.poll_seconds)
        if allocation is not None:
            poll_seconds = min(poll_seconds,allocation.freshness/3)
        child_pid = process.pid
        observer = ObservationFlight(lambda: _observe(child_pid))
        observer.start(observation_started)
        baseline = None
        gate_open = False
        stop_at = None
        cooperative_at = None
        kill_sent = False
        last_observed = observation_started
        last_filesystem_observed = None
        filesystem = None
        process_observation = {'rss_bytes': None, 'cpu_seconds': None,
                        'errors': {'rss': 'initial observation pending'}, 'sampled_at': None}
        last_durable_phase = 'awaiting-initial-observation'
        while process.poll() is None:
            now = time.monotonic()
            completed = observer.take()
            if completed is not None:
                if process.poll() is not None:
                    break  # Exit while sampling is not missing live-process evidence.
                sampled_monotonic, process_observation = completed
                last_observed = sampled_monotonic
                rss.accept(process_observation, sampled_monotonic)
            if last_filesystem_observed is None or now - last_filesystem_observed >= limits.observation_seconds:
                filesystem = _observe_filesystem(Path(request['source']), home)
                last_filesystem_observed = now
                if baseline is None:
                    baseline = filesystem['free_bytes']
            observations = dict(process_observation, **filesystem)
            observations['errors'] = dict(process_observation['errors'], **filesystem['errors'])
            pending_since = observer.pending['started'] if observer.pending is not None else None
            observations['rss_observation'] = rss.status(now, observations, pending_since)
            try:
                generation, capture = _capture_status(home)
                state.pop('capture_observation_error', None)
            except (OSError, ValueError) as error:
                # Capture telemetry is advisory. Mandatory resource observations
                # below still refuse on absence; they are not silently relaxed.
                state['capture_observation_error'] = str(error)
                generation, capture = state.get('generation'), state.get('capture')
            if allocation is not None:
                try:
                    allocation.tick(force=True)
                    observations['owned_allocation'] = allocation.last
                except (OSError, ValueError, sqlite3.Error) as error:
                    observations['owned_allocation'] = None
                    observations['errors']['allocation'] = str(error)
            refusal = _refusal(observations, baseline, limits, capture_limits,
                allocation_binding=(allocation.execution,allocation.baseline) if allocation is not None else None)
            if failure is None:
                if (attempt / 'cancel.json').exists():
                    failure = ('cancelled', 'cancellation requested')
                elif stopping.is_set():
                    failure = ('interrupted', 'supervisor shutdown; retained generation requires resume/reconciliation')
                elif time.monotonic() - started >= limits.wall_seconds:
                    failure = ('refused', 'supervisor wall-time budget exceeded')
                elif refusal:
                    failure = ('refused', refusal)
            if (failure is None and not gate_open
                    and (limits.max_rss_bytes is None or observations['rss_observation']['state'] == 'healthy')):
                process.stdin.write(b'G')
                process.stdin.flush()
                gate_open = True
                if allocation is not None:
                    allocation.required_peer = (process.pid,time.monotonic())
            # One measurement at a time. Failed RSS retries at the bounded poll cadence;
            # a hung measurement is neither joined nor multiplied into threads.
            interval = poll_seconds if observations['rss_bytes'] is None else min(
                limits.observation_seconds, limits.rss_freshness_seconds / 3)
            if failure is None and now - last_observed >= interval:
                observer.start(now)
            if failure and stop_at is None:
                # Let cancellation reach the job context and save its typed
                # cause first. A blocking operation still gets owned-child
                # TERM/KILL escalation after a bounded grace.
                if failure[0] == 'cancelled' and cooperative_at is None:
                    cooperative_at = time.monotonic()
                if cooperative_at is None or time.monotonic() - cooperative_at >= limits.terminate_seconds:
                    process.terminate()
                    stop_at = time.monotonic()
            if stop_at is not None and not kill_sent and time.monotonic() - stop_at >= limits.terminate_seconds:
                # kill() uses the still-owned, unreaped direct child, not a
                # saved PID/group. D-state I/O may delay actual process death.
                process.kill()
                kill_sent = True
            state.update(phase='stopping' if failure else (
                             (capture or {}).get('phase', 'capture') if gate_open else 'awaiting-initial-observation'),
                         observations=observations, capture=capture, generation=str(generation) if generation else None,
                         failure=failure[1] if failure else None, elapsed_seconds=time.monotonic() - started,
                         termination='requested; awaiting proven child exit' if stop_at else None,
                         updated_at=stamp())
            # Metrics are disposable observations. Identity, phase/stop changes
            # and terminal records are durable; a poll alone forces no flush.
            durable = state['phase'] != last_durable_phase
            _atomic(home / 'status.json', state, durable=durable)
            if durable:
                last_durable_phase = state['phase']
            time.sleep(poll_seconds)
        returncode = process.wait()
        process.stdin.close()
        state['returncode'] = returncode
        if allocation is not None:
            allocation.required_peer = None
            allocation.tick(force=True)  # Child result/failure/log writes after its context exit.
            final = _observe_filesystem(Path(request['source']),home)
            final['rss_bytes'] = None  # No live direct child remains.
            final['owned_allocation'] = allocation.last
            from dataclasses import replace
            reason = _refusal(final,baseline,replace(limits,max_rss_bytes=None),capture_limits,
                allocation_binding=(allocation.execution,allocation.baseline))
            if reason and failure is None:
                failure = ('refused',reason)
        try:
            child_failure = _read(attempt / 'failure.json')
        except FileNotFoundError:
            child_failure = None
        if child_failure:
            state.update(child_failure=child_failure, failure_type=child_failure['type'])
        if failure:
            state.update(state=failure[0], failure=failure[1], publication='unknown until exact-generation reconciliation')
        elif returncode != 0:
            child_failure = child_failure or {'refused': False, 'message': 'capture child failed; inspect retained child.log'}
            classification = 'cancelled' if child_failure.get('cancelled') else ('refused' if child_failure['refused'] else 'failed')
            state.update(state=classification, failure=child_failure['message'])
        else:
            receipt = _read(attempt / 'result.json')
            if request.get('backend', {}).get('kind') == 'restic-online-v1':
                from .backup_repository import verify_receipt
                verify_receipt(request, receipt)
            else:
                publication = Path(receipt['path'])
                if publication.parent != _capture_root(home, request) or _digest(publication / 'snapshot.json') != receipt['manifest_sha256']:
                    raise OSError('capture publication receipt mismatch')
            if managed_operation_fd is not None:
                # The independent owner completes only after this process and
                # all control writers have exited. A zero exit is necessary,
                # but cannot itself authorize publication or payload retirement.
                from .backup_finalization import stage_outcome
                stage_outcome(home, attempt_id, receipt, returncode)
                state.update(state='finalizing', phase='awaiting-independent-closure',
                             publication=receipt, failure=None)
                return
            if allocation is not None and allocation.last['native_descriptors']:
                raise OSError('successful capture still has registered native owners')
            promoted = _promote(home.parent, request, receipt)
            state.update(state='complete', publication=receipt, failure=None,
                         publication_scope='current-source' if promoted else 'historical; source changed or newer boundary already retained')
            if request.get('backend', {}).get('kind') == 'restic-online-v1':
                from .backup_repository import record_success
                record_success(request, home, attempt_id)
    except BaseException as error:
        terminal_state = failure[0] if failure else ('cancelled' if isinstance(error,SnapshotCancelled) else 'refused' if isinstance(error,SnapshotResourceRefusal) else 'failed')
        state.update(state=terminal_state, failure=failure[1] if failure else f'{type(error).__name__}: {error}',
                     supervisor_failure={'type':type(error).__name__,'message':str(error)})
        if process is not None and process.poll() is None:
            state.update(state='active', phase='stopping', termination='capture failure; awaiting proven child exit')
            try:
                # Failure reporting cannot call the same failed accounting
                # observer again. No successful publication is admitted here.
                _atomic(home / 'status.json', dict(state, updated_at=stamp()), observe=False)
            finally:
                # Even ENOSPC in diagnostic publication must not skip ownership
                # cleanup. The EOF watcher remains the abrupt-parent fallback.
                process.kill()
                process.wait()
                state.update(state=terminal_state, returncode=process.returncode)
    finally:
        if observer is not None:
            observer.close()
        if process is not None and process.stdin is not None:
            process.stdin.close()
        state.update(updated_at=stamp(), elapsed_seconds=time.monotonic() - started)
        try:
            generation = _generation(home)
            _atomic(home / 'generation.json', {'path': str(generation) if generation else None})
            _atomic(home / 'status.json', state)
            _atomic(attempt / 'terminal.json', state)
            if state['state'] == 'complete' and request.get('backend', {}).get('kind') == 'restic-online-v1':
                from .backup_repository import retire_success
                from .repository_operation import OperationLease
                try:
                    retire_success(request, home, OperationLease.inherited(request['backend']['repository'], launch['operation_fd']), worker_fd=lease)
                except Exception as error:
                    # Backup success is durable; cleanup failure remains visible
                    # and retries under resume/successor operation ownership.
                    _atomic(home / 'payload-retirement.json', {'state': 'pending',
                        'error': {'type': type(error).__name__, 'message': str(error)}})
            if allocation is not None:
                allocation.required_peer = None
                allocation.tick(force=True)
                from .backup_attribution import owned_growth
                final_growth = owned_growth(allocation.last,execution=allocation.execution,
                    baseline=allocation.baseline,now=time.monotonic(),freshness_seconds=allocation.freshness)
                state['final_owned_growth_bytes'] = final_growth
                if limits.max_volume_growth_bytes is not None and final_growth > limits.max_volume_growth_bytes:
                    _finalization_refusal(state,'owned allocation growth budget exceeded during finalization')
                _atomic(home/'status.json',state)
                _atomic(attempt/'terminal.json',state)
                allocation.tick(force=True)
        except (OSError,ValueError,sqlite3.Error) as error:
            _finalization_refusal(state,'final owned accounting unavailable: '+str(error))
            _atomic(home/'status.json',state,observe=False)
            _atomic(attempt/'terminal.json',state,observe=False)
        finally:
            try:
                try:
                    allocation_stack.close()
                except (OSError,ValueError,sqlite3.Error) as error:
                    _finalization_refusal(state,'final owned accounting unavailable: '+str(error))
                    _atomic(home/'status.json',state,observe=False)
                    _atomic(attempt/'terminal.json',state,observe=False)
            finally:
                try:
                    if managed_operation_fd is not None:
                        from .backup_finalization import seal_supervisor_outcome
                        seal_supervisor_outcome(home, attempt_id, state)
                finally:
                    os.close(supervisor_lease)
                    if managed_operation_fd is None:
                        os.close(lease)
                        for fd in inherited_fds:
                            os.close(fd)
                    if source_lease is not None:
                        os.close(source_lease)


@retained_entry
def _capture(home, attempt_id, inherited_fds=(), *, managed_operation_fd=None):
    # EOF after launcher/supervisor loss cannot leave a free-running capture.
    # No parent PID test or PID-based signal is involved.
    if os.read(0, 1) != b'G':
        return 75
    def parent_watch():
        if not os.read(0, 1):
            os._exit(75)
    threading.Thread(target=parent_watch, daemon=True).start()
    request = _read(home / 'request.json')
    _check_binding(request)
    launch = _read(home / 'attempts' / attempt_id / 'launch.json')
    if _digest(home / 'request.json') != launch['request_sha256']:
        raise OSError('backup request changed after launch')
    from .snapshot_capture import create_online_snapshot
    config = CaptureLimits(**request['capture_limits'])
    resources = JobResources(directory=home / 'tmp', max_spool_bytes=config.max_spool_bytes,
        deadline=time.monotonic() + config.deadline_seconds,
        cancel=lambda: (home / 'attempts' / attempt_id / 'cancel.json').exists())
    controls = None
    independent = None
    def publication_check(path):
        nonlocal independent
        validation_path = home / 'attempts' / attempt_id / 'independent-validation.json'
        state = {'state': 'running', 'capture_complete': True, 'path': str(path),
                 'manifest_sha256': _digest(path / 'snapshot.json'), 'started_at': stamp()}
        _atomic(validation_path, state)
        resources.poll(force=True)
        try:
            independent = _consumer_validation(request, path, home / 'tmp')
            resources.poll(force=True)
        except Exception as error:
            _atomic(validation_path, dict(state, state='failed', cause=type(error).__name__, message=str(error), ended_at=stamp()))
            raise
        _atomic(validation_path, dict(state, state='complete', conclusion=independent, ended_at=stamp()))
    try:
        controls = _sqlite_heap_budget(WorkerLimits(**request['limits']))
        _atomic(home / 'attempts' / attempt_id / 'resource-controls.json', controls)
        if request.get('backend', {}).get('kind') == 'restic-online-v1':
            from .backup_repository import capture
            receipt = capture(request, home / 'attempts' / attempt_id, inherited_fds=_open_descriptors(inherited_fds),
                              managed_operation_fd=managed_operation_fd)
            receipt['resource_controls'] = controls
            _atomic(home / 'attempts' / attempt_id / 'result.json', receipt)
            return 0
        result = create_online_snapshot(Path(request['source']), backup_root=_capture_root(home, request),
            reason=request['reason'], source_revision=request['source_revision'],
            resume=Path(launch['resume']) if launch['resume'] else None,
            limits=config, row_limits=InventoryLimits(**request['row_limits']), resources=resources,
            publication_check=publication_check if request.get('consumer') else None)
    except Exception as error:
        # Preserve the cause and resource classification outside volatile memory.
        # The original traceback remains in child.log, including failure to save
        # this record on a full/unavailable filesystem.
        _atomic(home / 'attempts' / attempt_id / 'failure.json', {
            'type': type(error).__name__, 'message': str(error) or 'capture memory allocation refused',
            'refused': isinstance(error, (SnapshotResourceRefusal, MemoryError)),
            'cancelled': isinstance(error, SnapshotCancelled), 'resources': resources.metrics(),
            'resource_controls': controls, 'at': stamp()})
        raise
    manifest = _read(result / 'snapshot.json')
    receipt = _receipt(request, result, manifest, resources=resources, controls=controls)
    if independent is not None:
        receipt['independent_validation'] = independent
    _atomic(home / 'attempts' / attempt_id / 'result.json', receipt)
    return 0


def main():
    mode, home, attempt_id, *rest = sys.argv[1:]
    if mode == 'supervise':
        _supervise(Path(home), attempt_id, int(rest[0]), tuple(map(int, rest[1:])))
        return 0
    if mode == 'capture-managed':
        return _capture(Path(home), attempt_id, tuple(map(int, rest[1:])), managed_operation_fd=int(rest[0]))
    if mode == 'capture':
        return _capture(Path(home), attempt_id, tuple(map(int, rest)))
    raise ValueError('unknown backup worker mode')


if __name__ == '__main__':
    raise SystemExit(main())
