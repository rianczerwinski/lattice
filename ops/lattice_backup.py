#!/usr/bin/env python3
"""Admit the installed Lattice backup against the shared volume reservation."""
from __future__ import annotations

import argparse
import os
import shutil
import stat
import sys
import time
import uuid
from pathlib import Path

import storage


def estimate(data_root, files, roots, *, deadline=None, progress=None):
    database = data_root / files[0]
    if not database.is_file() or database.is_symlink():
        raise OSError('canonical Lattice database is absent or redirected')
    items = []
    # Historical admission estimate, not a hard native allocation bound.
    # Native staging/readback, metadata and concurrent growth need separate
    # aggregate accounting before a smaller incremental estimate is safe.
    total = 3 * (database.stat().st_size + sum(p.stat().st_size for p in (Path(str(database)+'-wal'),) if p.exists()))
    measured_files = 0
    def observed(path, logical=0, count=0):
        if progress is not None:
            progress({'currentSource': str(path), 'estimatedBytesSoFar': total + logical,
                      'censusFiles': measured_files + count, 'estimationComplete': False})
    observed(database)
    for name in (*files[1:], *roots):
        path = data_root / name
        if path.is_symlink():
            raise OSError('reservation estimate contains redirected content: ' + str(path))
        if path.exists():
            # Directory iterators retain one entry at a time. The old storage
            # census queued every sibling in Python before reservation admission.
            item = _measure(path, deadline=deadline, progress=lambda size, count: observed(path, size, count))
            total += item['logicalBytes']
            measured_files += item['files']
            items.append({'path': str(path), **item})
        else:
            items.append({'path': str(path), 'absentOptionalContent': True})
    return total, items


def _measure(path, *, deadline, progress=None):
    logical = allocated = files = 0
    pending = path
    stack = []
    last_progress = time.monotonic()
    try:
        while pending is not None or stack:
            now = time.monotonic()
            if progress is not None and now - last_progress >= 0.5:
                progress(logical, files)
                last_progress = now
            if deadline is not None and now >= deadline:
                raise TimeoutError('backup reservation estimate deadline exceeded')
            if pending is None:
                entry = next(stack[-1], None)
                if entry is None:
                    stack.pop().close()
                    continue
                pending = Path(entry.path)
            if len(str(pending).encode()) > 4096:
                raise OSError('reservation estimate path exceeds 4096 bytes')
            info = pending.lstat()
            allocated += info.st_blocks * 512
            if stat.S_ISDIR(info.st_mode):
                if len(stack) >= 256:
                    raise OSError('reservation estimate depth exceeds 256')
                stack.append(os.scandir(pending))
            elif stat.S_ISREG(info.st_mode):
                logical += info.st_size
                files += 1
            else:
                raise OSError('reservation estimate contains redirected/unsupported content: ' + str(pending))
            pending = None
    finally:
        for iterator in stack:
            iterator.close()
    if progress is not None:
        progress(logical, files)
    return {'logicalBytes': logical, 'reportedAllocatedBytes': allocated, 'files': files,
            'physicalReclaimableBytes': None, 'allocationLimit': 'logical conservative estimate; clone sharing and concurrent growth unknown'}


def predecessor_preflight(controller):
    """Refuse a conclusive predecessor before census, without granting admission.

    Borrow the worker's existing control lock only for this observation. Submit
    must still repeat its authoritative check after volume/repository admission.
    """
    from lattice import backup_worker as worker
    lease = worker._control_lock(controller.root / 'worker.lock')
    try:
        pointer = controller.root / 'active.json'
        if pointer.exists():
            prior_id = worker._read(pointer)['job_id']
            prior = controller.status(prior_id, _owns_lease=True)
            if prior['state'] not in worker.TERMINAL:
                raise RuntimeError('previous job needs inspection/exact-generation resume: ' + prior_id)
            if prior['state'] not in {'complete', 'abandoned'}:
                raise worker.BackupJobActive('scheduled predecessor requires explicit resume/reconciliation or abandonment; no automatic successor: ' + prior_id)
    finally:
        os.close(lease)


def execute(data_root, files, roots, invoke, *, state=storage.STATE, reserve=None, estimate_seconds=30, control_context=None, result_out=None, extra_bytes=0, preflight=None, admission=None):
    status_path = state / 'lattice-backup.json'
    status = {'started': time.time(), 'checked_at': time.time(), 'dataRoot': str(data_root), 'phase': 'preflight', 'severity': 'warn', 'headline': 'checking backup admission'}
    status.update(control_context or {})
    storage.atomic_json(status_path, status)
    try:
        if preflight is not None:
            preflight()
        started = time.monotonic()
        def progress(observation):
            status.update(observation, phase='estimating', checked_at=time.time(),
                          estimationElapsedSeconds=time.monotonic()-started,
                          estimationBasis='current source metadata; concurrent growth and native aggregate peak are not bounded by this estimate',
                          headline='estimating installed Lattice backup')
            if reserve is None:
                required = observation['estimatedBytesSoFar'] + extra_bytes + storage.OPERATING_RESERVE
                available = shutil.disk_usage(data_root).free
                if available < required:
                    status.update(observedRequiredBytes=required, observedFreeBytes=available)
                    raise storage.InsufficientSpace(
                        f'lattice-backup: {available} bytes free; the partial census and reserve '
                        f'already require at least {required} bytes')
            storage.atomic_json(status_path, status)
        if admission is None:
            total, items = estimate(data_root, files, roots, deadline=started + estimate_seconds, progress=progress)
        else:
            status.update(phase='admitting-native', estimationBasis='configured phase growth budgets; sampled enforcement, not a hard allocation cap',
                          headline='admitting bounded native phases without a source-size walk')
            storage.atomic_json(status_path, status)
            total, items = admission()
        total += extra_bytes
        status.update(plannedBytes=total, sources=items, estimationComplete=True)
        gate = reserve or storage.reservation
        with gate(data_root, total, owner='lattice-backup', state=state) as fd:
            status.update(phase='running', checked_at=time.time(), headline='installed Lattice backup running under disk reservation')
            storage.atomic_json(status_path, status)
            result = invoke(fd)
            status['protection'] = {'status': 'unknown'}
            if result is not None:
                status['job'] = dict(result)
                status['protection'] = status['job'].pop('protection', status['protection'])
        # Successful capture may be historical or older than the configured
        # recovery window. Only current qualified protection earns green status.
        protection_state = status['protection']['status']
        status.update(phase='complete', ended=time.time(), checked_at=time.time(),
                      severity='ok' if protection_state == 'protected' else 'warn',
                      headline='installed Lattice backup verified and published; current protection: ' + protection_state)
        storage.atomic_json(status_path, status)
        if result_out is not None:
            result_out.update(status)
        return 0
    except storage.InsufficientSpace as error:
        status.update(phase='deferred-space', reason=str(error), ended=time.time(), checked_at=time.time(), severity='warn', headline=str(error))
        storage.atomic_json(status_path, status)
        print(str(error), flush=True)
        if result_out is not None:
            result_out.update(status)
        return 0
    except Exception as error:
        status.update(phase='failed', reason=str(error), ended=time.time(), checked_at=time.time(), severity='alert', headline=str(error))
        storage.atomic_json(status_path, status)
        if result_out is not None:
            result_out.update(status)
        raise


def integrity_reservation(config):
    if config.get('integrity') is None:
        return 0
    return config['integrity']['reservation_bytes']


def main(*, result_out=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-root', type=Path, required=True)
    parser.add_argument('--operator-config', type=Path)
    parser.add_argument('--resume-job')
    parser.add_argument('--reason')
    parser.add_argument('--invocation-id', default=None)
    args = parser.parse_args()
    context = {'invocation_id': args.invocation_id or uuid.uuid4().hex, 'dataRoot': str(args.data_root.resolve())}
    def report(value):
        value = {**context, **value}
        storage.atomic_json(storage.STATE / 'lattice-backup.json', value)
        if result_out is not None:
            result_out.update(value)
    # The launch agent invokes this with its immutable installed interpreter,
    # so source roots and the backup behavior belong to that exact runtime.
    from lattice.snapshot import SNAPSHOT_CONTENT_FILES, SNAPSHOT_CONTENT_ROOTS
    from lattice import backup_operator as operator
    from lattice import backup_worker as worker
    from lattice.config import LatticeConfig
    if LatticeConfig.from_environment().data_root.resolve() != args.data_root.resolve():
        raise RuntimeError('admitted data root differs from installed backup configuration')
    config_path = args.operator_config or args.data_root / 'backup-operator.json'
    try:
        _, config = operator.configuration(config_path)
        context['configuration_sha256'] = worker._digest(config_path)
        if args.reason is not None and not args.reason.strip():
            raise ValueError('backup reason required')
        if Path(config['source']).resolve() != args.data_root.resolve():
            raise ValueError('operator source differs from admitted data root')
        allocation_root = Path(config['control_root'])
        while not allocation_root.exists():
            allocation_root = allocation_root.parent
        if allocation_root.stat().st_dev != args.data_root.stat().st_dev:
            raise ValueError('backup control/generation volume differs from the admitted storage volume')
        if config.get('backend', {}).get('kind') == 'restic-online-v1':
            for name in ('repository', 'kit', 'control'):
                if Path(config['backend'][name]).stat().st_dev != args.data_root.stat().st_dev:
                    raise ValueError('repository resources must share the admitted storage volume')
        operator.verifier_module()
        controller = operator.managed_controller(config)
        if args.resume_job:
            retained = worker._read(controller.home(args.resume_job) / 'request.json')
            worker._check_binding(retained, require_source=False)
            if args.reason is not None and args.reason != retained['reason']:
                raise ValueError('resume reason differs from retained job')
            if retained.get('consumer', {}).get('configuration') != config:
                raise ValueError('resume configuration differs from retained job')
    except (FileNotFoundError, operator.VerifierUnavailable, operator.ManagedRouteUnavailable) as error:
        report({
            'phase': 'deferred-configuration', 'severity': 'warn', 'checked_at': time.time(),
            'dataRoot': str(args.data_root), 'headline': str(error), 'reason': str(error)})
        return 0  # Existing schedule argv remains accepted; activation is explicit.
    except Exception as error:
        report({
            'phase': 'failed', 'severity': 'alert', 'checked_at': time.time(),
            'dataRoot': str(args.data_root), 'headline': str(error), 'reason': str(error)})
        raise
    # A finite selected worker growth threshold permits constant-time admission.
    # Unbounded/legacy configurations retain their existing census route.
    growth = config['worker_limits'].get('max_volume_growth_bytes')
    from lattice.snapshot_capture import CaptureLimits
    from lattice.snapshot_repository import RepositoryLimits
    floor = max(CaptureLimits(**config['capture_limits']).min_free_bytes,
                RepositoryLimits(**config.get('backend', {}).get('limits', {})).min_free_bytes)
    fast_native = (config.get('backend', {}).get('kind') == 'restic-online-v1'
                   and type(growth) is int and growth > 0 and floor >= storage.OPERATING_RESERVE)
    integrity = None
    def integrity_opportunity(fd):
        if config.get('integrity') is not None:
            from lattice.backup_integrity import run as integrity_run
            from lattice.snapshot_index import SnapshotResourceRefusal
            try:
                if config.get('writer_boundary') is not None:
                    from lattice.protected_integrity import scheduled
                    result = scheduled(config_path, fd, storage)
                else:
                    result = integrity_run(config, lease_fds=(fd,))
            except (BlockingIOError, SnapshotResourceRefusal) as error:
                # A bounded maintenance opportunity is not a prerequisite for
                # capture. The worker's owner health gate still refuses known
                # corruption or unresolved native intent under its own lease.
                result = {'state': 'deferred', 'cause': type(error).__name__, 'message': str(error),
                             'basis': 'capture remains subject to independent repository health admission'}
            if result['state'] not in {'complete', 'deferred'}:
                raise RuntimeError('native integrity recovery requires continuation: ' + result['state'])
            return result
        return None
    def native_admission():
        nonlocal integrity
        # Integrity outputs remain on disk. Re-admission after its lease closes
        # charges them through current free space; never subtract retained bytes
        # from the next phase's capacity or promise their eventual deletion.
        # Give optional maintenance only headroom beyond the next capture's
        # budget. Contention can still change it; capture rechecks under lock.
        if config.get('integrity') is not None:
            try:
                with storage.reservation(args.data_root, integrity_reservation(config),
                        owner='lattice-backup-integrity', state=storage.STATE, reserve_bytes=floor + growth) as fd:
                    integrity = integrity_opportunity(fd)
            except storage.InsufficientSpace as error:
                integrity = {'state': 'deferred', 'cause': type(error).__name__, 'message': str(error)}
        return growth, [{'phase': 'backup', 'growthBudgetBytes': growth,
            'operatingReserveBytes': floor, 'integrityOpportunity': integrity,
            'basis': 'separate serial phase leases; existing retained bytes remain charged through current free space'}]
    def native_reservation(path, planned, **kwargs):
        return storage.reservation(path, planned, **kwargs, reserve_bytes=floor)
    def invoke(fd):
        nonlocal integrity
        if not fast_native:
            integrity = integrity_opportunity(fd)
        # Popen.pass_fds transfers the actual locked open description twice:
        # wrapper -> detached supervisor -> capture/independent verifier child.
        if args.resume_job:
            admitted = operator.resume(controller.root, args.resume_job, lease_fds=(fd,))
        else:
            admitted = operator.start(config_path, lease_fds=(fd,), external_paths=(Path(__file__), Path(storage.__file__)), reason=args.reason)
        job_id = admitted['job_id']
        previous_phase = None
        while True:
            status = controller.status(job_id)
            phase = status.get('phase', status['state']) if status['ownership_held'] else status['state']
            observation = {
                'phase': 'running' if status['ownership_held'] else status['state'],
                'severity': 'warn', 'checked_at': time.time(), 'dataRoot': str(args.data_root),
                'job_id': job_id, 'control_root': str(controller.root), 'status': status,
                'integrity_opportunity': integrity,
                'headline': 'online backup; service lifetime independent'}
            # Worker status is the live observation surface. Flush this wrapper
            # receipt on transitions, never duplicate its durability per poll.
            if phase != previous_phase:
                storage.atomic_json(storage.STATE / 'lattice-backup.json', observation)
                previous_phase = phase
            if not status['ownership_held']:
                if status['state'] == 'complete' and status.get('publication', {}).get('independent_validation'):
                    return {'job_id': job_id, 'control_root': str(controller.root),
                            'integrity_opportunity': integrity,
                            'state': status['state'], 'generation': status['generation'],
                            'request_sha256': worker._digest(controller.home(job_id) / 'request.json'),
                            'publication': status['publication'], 'publication_scope': status['publication_scope'],
                            'protection': operator.protection(controller.root, max_age_seconds=config['max_age_seconds'])}
                raise RuntimeError('backup outcome requires inspection; no automatic retry: ' + status['state'])
            time.sleep(config['worker_limits'].get('poll_seconds', 0.5))
    return execute(args.data_root, SNAPSHOT_CONTENT_FILES, SNAPSHOT_CONTENT_ROOTS, invoke,
                   state=storage.STATE, estimate_seconds=config['worker_limits']['wall_seconds'],
                   extra_bytes=0 if fast_native else integrity_reservation(config),
                   admission=native_admission if fast_native else None,
                   reserve=native_reservation if fast_native else None,
                   preflight=None if args.resume_job else lambda: predecessor_preflight(controller),
                   control_context={**context, 'control_root': str(controller.root), 'operator_configuration': str(config_path.resolve())}, result_out=result_out)


if __name__ == '__main__':
    raise SystemExit(main())
