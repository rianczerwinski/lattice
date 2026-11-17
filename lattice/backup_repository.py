"""Incremental worker bridge; capture and native verification remain owner APIs.

The native runner must inherit live resource descriptors on every command,
including constructor probes. Unsupported assemblies refuse before dispatch.
"""
from __future__ import annotations

from contextlib import closing
from dataclasses import asdict, replace
import inspect
from pathlib import Path
import sqlite3

from .repository_operation import OperationLease, operation
from .snapshot_repository import Repository, RepositoryLimits, document, exact_id, identity


KIND = 'restic-online-v1'
LEGACY = {'kind': 'backup-v5'}


def require_resource_inheritance():
    if 'inherited_fds' not in inspect.signature(Repository).parameters:
        raise RuntimeError('incremental worker deferred: Repository must inherit resource descriptors on every native command; parent interface integration required')


def bind(value, source, *, retained=None, operation_lease=None, select_baseline=True):
    # Retained binding checks do not select a baseline and remain read-only.
    if isinstance(value, dict) and value.get('kind') == KIND and retained is None:
        with operation(value['repository'], borrow=operation_lease):
            return _bind(value, source, retained=retained, select_baseline=select_baseline)
    return _bind(value, source, retained=retained, select_baseline=select_baseline)


def _bind(value, source, *, retained=None, select_baseline=True):
    if value is None or value == LEGACY:
        return dict(LEGACY)
    if not isinstance(value, dict) or set(value) - {'kind', 'repository', 'kit', 'control', 'limits'} or value.get('kind') != KIND:
        raise ValueError('unsupported explicit backup backend')
    require_resource_inheritance()
    paths = {}
    for name in ('repository', 'kit', 'control'):
        path = Path(value[name]).expanduser()
        if not path.is_absolute() or path.is_symlink():
            raise ValueError('absolute unredirected repository paths required')
        path = path.resolve(strict=True)
        if path == source or path.is_relative_to(source) or source.is_relative_to(path):
            raise ValueError('repository paths must be separate from source')
        paths[name] = str(path)
    locations = list(map(Path, paths.values()))
    if any(a == b or a.is_relative_to(b) or b.is_relative_to(a) for i, a in enumerate(locations) for b in locations[i+1:]):
        raise ValueError('repository, kit and control must be separate')
    settings = document(Path(paths['kit']) / 'recovery.json')
    binary = identity(Path(paths['kit']) / 'restic')[0]
    if binary != settings['binary_sha256']:
        raise OSError('repository recovery binary changed')
    selected = Path(paths['control']) / 'selected.json'
    baseline = retained['baseline'] if retained is not None else (document(selected)['snapshot'] if select_baseline and selected.exists() else None)
    if baseline is not None:
        exact_id(baseline)
    result = {'kind': KIND, **paths, 'limits': asdict(RepositoryLimits(**value.get('limits', {}))),
        'repository_id': exact_id(settings['repository_id']), 'baseline': baseline,
        'binary_sha256': binary, 'recovery_sha256': identity(Path(paths['kit']) / 'recovery.json')[0],
        'path_identities': {name: [Path(path).stat().st_dev, Path(path).stat().st_ino] for name, path in paths.items()}}
    if retained is not None and result != retained:
        raise OSError('retained repository backend binding changed')
    return result


def check(request):
    backend = request.get('backend', LEGACY)
    if backend['kind'] == KIND:
        value = {key: backend[key] for key in ('kind', 'repository', 'kit', 'control', 'limits')}
        bind(value, Path(request['source']), retained=backend)
    elif backend != LEGACY:
        raise ValueError('unsupported retained backup backend')


def home(request):
    return Path(request['backend']['control']) / ('online-' + request['job_id'])


def generation(request):
    pointer = home(request) / 'capture.json'
    if not pointer.exists():
        return None
    path = Path(document(pointer)['staging'])
    if path.parent != home(request) or path.is_symlink() or not path.name.startswith('.lattice-online-'):
        raise OSError('repository capture pointer outside exact job')
    return path


def progress(request, staging, sampled):
    """Read a fixed number of indexed metadata rows, never walk payload/history.

    Capture's metrics sample may precede its last commit. The durable state is
    the checkpoint authority; native admission progress is a separate sample.
    """
    from .canonical import strict_json_loads
    state = staging.with_name(staging.name + '.work') / 'state.sqlite3'
    try:
        with closing(sqlite3.connect(state.as_uri() + '?mode=ro', uri=True, timeout=0.1)) as db:
            rows = db.execute("SELECT key,value FROM meta WHERE key IN ('checkpoint','repository_ready','sealed','copy_completed_at')").fetchall()
    except sqlite3.Error as error:
        raise OSError('repository checkpoint observation unavailable: ' + str(error)) from error
    values = {key: strict_json_loads(raw) for key, raw in rows}
    result = dict(sampled)
    result['latest_durable_checkpoint'] = values.get('checkpoint')
    result['progress_basis'] = 'last capture metrics sample; counters may lag committed work; checkpoint read from durable state'
    if values.get('repository_ready'):
        result['latest_durable_checkpoint'] = {'prepared_manifest_sha256': values['repository_ready'],
            'copy_completed_at': values['copy_completed_at'], 'file_checkpoint': values.get('checkpoint')}
        result.update(phase='repository-publication', active='independent validation and native publication')
    native = Path(request['backend']['control']) / ('checkpoint-' + request['job_id']) / 'status.json'
    if native.exists():
        result['native_progress'] = document(native)
        result['phase'] = 'repository-' + result['native_progress']['phase']
    return result


def capture(request, attempt, *, inherited_fds, managed_operation_fd=None):
    from . import backup_worker as worker
    from .repository_checkpoint import Checkpoints
    backend = request['backend']
    from .backup_pressure import PhasePressure
    limits = RepositoryLimits(**backend['limits'])
    limits = replace(limits, min_free_bytes=max(limits.min_free_bytes, request['capture_limits']['min_free_bytes']))
    from .backup_allocation import observed_operation
    from .snapshot_index import JobResources
    from .snapshot_capture import CaptureLimits
    import time
    config = CaptureLimits(**request['capture_limits'])
    def cancelled():
        return (attempt / 'cancel.json').exists()
    launch = worker._read(attempt/'launch.json')
    managed = launch.get('lifetime_route') == 'launchd-foreground-v1'
    if managed != (managed_operation_fd is not None):
        raise OSError('managed capture requires transferred repository description')
    if managed and managed_operation_fd not in inherited_fds:
        raise OSError('managed repository description not inherited')
    lease = OperationLease.inherited(backend['repository'],
        managed_operation_fd if managed else launch['operation_fd'])
    resources = JobResources(directory=attempt, max_spool_bytes=config.max_spool_bytes,
        deadline=time.monotonic()+config.deadline_seconds, cancel=cancelled)
    from .installed_accounting import worker_options
    if not inherited_fds:
        raise OSError('capture accounting requires inherited live worker exclusion')
    accounting_options = worker_options(request,attempt,inherited_fds[0],
        role='capture',managed=managed)
    with operation(backend['repository'], borrow=lease), observed_operation(
            backend['repository'], backend['control'], lease,
            execution='capture-'+request['job_id'], resources=resources, outputs=(attempt.parent.parent,),
            min_free_bytes=limits.min_free_bytes,**accounting_options) as ledger:
        if managed:
            from .launchd_backup import guardian
            authority = guardian(ledger, attempt, inherited_fds)
            ledger.bind_native_guardian(authority)
        pressure = PhasePressure(backend['control'],
            growth_bytes=request['limits'].get('max_volume_growth_bytes'), min_free_bytes=limits.min_free_bytes)
        def stopped():
            pressure.check()
            return cancelled()
        repo = Repository(backend['repository'], backend['kit'], backend['control'],
            limits=limits, cancel=stopped, inherited_fds=inherited_fds, native_route_required=managed)
        with repo.operation(lease), closing(Checkpoints(repo)) as store:
            from .payload_scratch import PayloadScratch
            with closing(PayloadScratch(repo.path, repo.control,
                    'backup-' + request['job_id'], payload_binding(request), lease)) as payload:
                repo.payload_scratch = payload
                result = _capture_owned(request, attempt, repo, store, lease)
                pressure.check(force=True)
                result['native_phase_pressure'] = pressure.observation
                payload.ready(generation(request))
                return result


def _capture_owned(request, attempt, repo, store, lease):
    from . import backup_worker as worker
    from .repository_online import create_repository_capture
    from .snapshot_capture import CaptureLimits
    from .snapshot_index import InventoryLimits
    from .snapshot_verification import ValidationLimits, verified_repository_baseline
    backend = request['backend']
    validation = ValidationLimits(**request['consumer']['validation_limits'])
    result = create_repository_capture(store, request['job_id'], Path(request['source']),
        baseline=backend['baseline'], reason=request['reason'], source_revision=request['source_revision'],
        limits=CaptureLimits(**request['capture_limits']), row_limits=InventoryLimits(**request['row_limits']),
        validation_limits=validation, operation_lease=lease)
    # Exact native bytes, independent semantic authority and health gates.
    body = verified_repository_baseline(store, result['snapshot'], limits=validation)
    qualification = body['semantic_qualification']
    staging = generation(request)
    manifest = document(staging / 'snapshot.json')
    receipt = worker._receipt(dict(request, generation_root=str(staging.parent)), staging, manifest)
    receipt.update(path='restic:' + result['snapshot'], backend=backend,
        repository_snapshot=result['snapshot'], checkpoint_sha256=result['checkpoint_sha256'],
        namespace=result['namespace'], verification='independent native namespace and sparse Backup/5 validation',
        independent_validation={'module': 'lattice.snapshot_verification',
            'code_sha256': worker._digest(Path(__file__).with_name('snapshot_verification.py')),
            'result': qualification['source_conclusion'], 'limits': asdict(validation),
            'native_checkpoint_sha256': result['checkpoint_sha256']})
    worker._atomic(attempt / 'independent-validation.json', {'state': 'complete',
        'capture_complete': True, 'conclusion': receipt['independent_validation']})
    return receipt


def verify_receipt(request, receipt):
    backend = request['backend']
    result = document(Path(backend['control']) / ('checkpoint-' + request['job_id']) / 'result.json')
    if (receipt.get('backend') != backend or receipt.get('repository_snapshot') != result['snapshot']
            or receipt.get('path') != 'restic:' + result['snapshot']
            or receipt.get('checkpoint_sha256') != result['checkpoint_sha256']
            or not result.get('repository_verified') or not result.get('lattice_semantics_verified')):
        raise OSError('repository worker publication receipt mismatch')



def payload_binding(request):
    from .canonical import canonical_bytes
    from .snapshot_repository import sha
    return {'repository_id': request['backend']['repository_id'], 'job_id': request['job_id'],
            'request_sha256': sha(canonical_bytes(request))}


def record_success(request, home, attempt_id):
    """Commit worker acknowledgment before any payload becomes disposable."""
    from . import backup_worker as worker
    attempt = home / 'attempts' / attempt_id
    receipt = worker._read(attempt / 'result.json')
    verify_receipt(request, receipt)
    validation = worker._read(attempt / 'independent-validation.json')
    if (receipt.get('job_id') != request['job_id'] or validation.get('state') != 'complete'
            or validation.get('conclusion') != receipt['independent_validation']
            or receipt['independent_validation']['native_checkpoint_sha256'] != receipt['checkpoint_sha256']):
        raise OSError('successful native worker qualification differs')
    success = {'contract_version': 'NativeWorkerSuccess/1.0', 'outcome': 'success',
        'binding': payload_binding(request), 'request_sha256': worker._digest(home / 'request.json'),
        'receipt_sha256': worker._digest(attempt / 'result.json'), 'attempt_id': attempt_id,
        'repository_id': request['backend']['repository_id'], 'snapshot': receipt['repository_snapshot'],
        'checkpoint_sha256': receipt['checkpoint_sha256']}
    launch = worker._read(attempt/'launch.json')
    if launch.get('lifetime_route') == 'launchd-foreground-v1':
        from .finalization_tail import current
        tail = current()
        if tail is None or tail.body['phase'] != 'publishing':
            raise OSError('managed success requires accounted independent finalizer')
        success['managed_finalization'] = dict(home=str(home), attempt_id=attempt_id)
    worker._atomic(home / 'native-success.json', success)
    return success


def successful_receipt(request, home):
    """Acknowledge durable completion independently of retired capture payload.

    Managed completion idempotently flushes its accepted finalizer pair under
    the finalizer gate. It never writes records or accepts provisional bytes.
    """
    from . import backup_worker as worker
    path = home / 'native-success.json'
    if not path.exists():
        return None
    success = worker._read(path)
    attempt = success['attempt_id']
    if not isinstance(attempt, str) or len(attempt) != 32 or any(c not in '0123456789abcdef' for c in attempt):
        raise OSError('invalid successful worker attempt')
    launch = worker._read(home/'attempts'/attempt/'launch.json')
    if launch.get('lifetime_route') == 'launchd-foreground-v1':
        from .finalization_tail import completed
        tail = completed(home, attempt)
        if tail is None or not tail['result'].get('success_published'):
            return None  # Visible success bytes alone never authorize disposal.
        if (tail['result']['success'] != worker._digest(path)
                or tail['result']['receipt'] != worker._digest(home/'attempts'/attempt/'result.json')):
            raise OSError('managed success differs from committed finalizer tail')
    result = home / 'attempts' / attempt / 'result.json'
    receipt = worker._read(result)
    verify_receipt(request, receipt)
    if (success['outcome'] != 'success' or success['binding'] != payload_binding(request)
            or success['request_sha256'] != worker._digest(home / 'request.json')
            or success['receipt_sha256'] != worker._digest(result)
            or success['snapshot'] != receipt['repository_snapshot']
            or success['checkpoint_sha256'] != receipt['checkpoint_sha256']
            or success['repository_id'] != request['backend']['repository_id']):
        raise OSError('durable successful worker receipt differs')
    return success, receipt


def retire_success(request, home, lease, *, worker_fd=None, resume=False):
    found = successful_receipt(request, home)
    if found is None:
        return None  # Awaiting worker acknowledgment; no disposal authority.
    from . import backup_worker as worker
    launch = worker._read(home/'attempts'/found[0]['attempt_id']/'launch.json')
    if launch.get('lifetime_route') != 'launchd-foreground-v1':
        from .payload_scratch import PayloadScratch, drain
        success, receipt = found
        backend = request['backend']
        with closing(PayloadScratch(backend['repository'], backend['control'],
                'backup-' + request['job_id'], payload_binding(request), lease)) as scratch:
            scratch.authorize(success)
        drain(backend['repository'], backend['control'], lease)
        with closing(PayloadScratch(backend['repository'], backend['control'],
                'backup-' + request['job_id'], payload_binding(request), lease)) as scratch:
            result = scratch.status()
        worker._atomic(home / 'payload-retirement.json', result)
        return result
    if worker_fd is None:
        raise OSError('payload retirement requires live worker exclusion')
    from .payload_retirement import retire
    return retire(request, home, lease, worker_fd=worker_fd, resume=resume)
