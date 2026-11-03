"""Service-independent, explicit BackupWorker controls.

Run with the pinned interpreter: ``python -m lattice.backup_operator``. Start
retains configuration before launching; resume uses only that retained request.
Neither operation retries an unresolved earlier job automatically.
"""
from __future__ import annotations

import argparse
from dataclasses import asdict
import importlib
import math
import os
from pathlib import Path
import sys

from . import backup_worker as worker
from .canonical import canonical_bytes, strict_json_loads
from .snapshot_capture import CaptureLimits
from .snapshot_index import InventoryLimits, read_bounded_document


class VerifierUnavailable(RuntimeError):
    pass


def verifier_module():
    try:
        module = importlib.import_module('lattice.snapshot_verification')
    except ModuleNotFoundError as error:
        if error.name != 'lattice.snapshot_verification':
            raise
        raise VerifierUnavailable('packaged independent snapshot verifier is not assembled; schedule activation remains blocked') from error
    if any(not callable(getattr(module, name, None)) for name in ('verify_snapshot_v5', 'ValidationLimits')):
        raise VerifierUnavailable('packaged independent snapshot verifier interface is absent')
    return module


def verify_publication(path, *, spool_directory, limits):
    """Consumer seam for the separately owned verifier; never falls back.

    Its established ops signature returns data, not an attestation. Bind that
    result to the exact publication here, inside the owned capture child.
    """
    module = verifier_module()
    before = worker._digest(path / 'snapshot.json')
    explicit_limits = module.ValidationLimits(**limits)
    result = module.verify_snapshot_v5(path, spool_directory=spool_directory, limits=explicit_limits)
    manifest = worker._read(path / 'snapshot.json')
    if (not isinstance(result, dict) or result.get('capture_verified') is not True
            or result.get('manifest_sha256') != before
            or result.get('snapshot_artifact_id') != manifest['generated_object']['artifact_id']
            or result.get('database_sha256') != manifest['database']['sha256']
            or worker._digest(path / 'snapshot.json') != before):
        raise OSError('independent verifier publication binding differs')
    return {'module': module.__name__, 'code_sha256': worker._digest(Path(module.__file__)),
            'result': result, 'limits': limits, 'verified_at': worker.stamp()}


def configuration(path):
    path = path.expanduser().resolve(strict=True)
    raw = read_bounded_document(path, InventoryLimits(document_bytes=128 * 1024))
    value = strict_json_loads(raw)
    required = {'contract_version', 'source', 'control_root', 'reason', 'worker_limits',
                'capture_limits', 'max_age_seconds', 'volume_reservation_required'}
    if not isinstance(value, dict) or not required <= value.keys() or value.keys() - required - {'row_limits', 'source_revision', 'backend'}:
        raise ValueError('backup operator configuration fields differ')
    if value['contract_version'] != 'BackupOperator/1.0':
        raise ValueError('unsupported backup operator configuration')
    for name in ('source', 'control_root'):
        if not isinstance(value[name], str) or not Path(value[name]).is_absolute():
            raise ValueError('backup operator paths must be absolute')
    if not isinstance(value['reason'], str) or not value['reason'].strip():
        raise ValueError('backup operator reason required')
    if type(value['volume_reservation_required']) is not bool:
        raise ValueError('volume reservation requirement must be explicit')
    age = value['max_age_seconds']
    if type(age) not in (int, float) or not math.isfinite(age) or age <= 0:
        raise ValueError('protection age must be finite and positive')
    WorkerLimits = worker.WorkerLimits
    WorkerLimits(**value['worker_limits'])
    CaptureLimits(**value['capture_limits'])
    InventoryLimits(**value.get('row_limits', {}))
    if 'backend' in value:
        backend = value['backend']
        if not isinstance(backend, dict) or backend.get('kind') not in {'backup-v5', 'restic-online-v1'}:
            raise ValueError('unsupported explicit backup backend')
    return path, value


def start(config_path, *, lease_fds=(), external_paths=(), reason=None):
    path, config = configuration(config_path)
    if reason is not None and (not isinstance(reason, str) or not reason.strip()):
        raise ValueError('backup reason required')
    module = verifier_module()  # Absence is a visible assembly deferral, before launch.
    validation_limits = {**asdict(InventoryLimits(**config.get('row_limits', {}))),
                         'spool_bytes': CaptureLimits(**config['capture_limits']).max_spool_bytes}
    module.ValidationLimits(**validation_limits)
    descriptors = worker._open_descriptors(lease_fds)
    if config['volume_reservation_required'] and not descriptors:
        raise ValueError('this configuration requires a live volume reservation descriptor')
    bindings = {str(p.resolve(strict=True)): worker._digest(p.resolve(strict=True)) for p in
                (path, Path(sys.executable), Path(module.__file__), *map(Path, external_paths))}
    consumer = {'contract_version': 'BackupOperatorRequest/1.0', 'configuration': config,
                'configuration_path': str(path), 'external_bindings': bindings,
                'independent_validation_required': True,
                'validation_limits': validation_limits,
                'resource_qualification': 'explicit budgets; production calibration pending; no hard total-job cap'}
    controller = worker.BackupWorker(Path(config['control_root']))
    job = controller.submit(Path(config['source']), limits=worker.WorkerLimits(**config['worker_limits']),
        capture_limits=CaptureLimits(**config['capture_limits']), row_limits=InventoryLimits(**config.get('row_limits', {})),
        reason=config['reason'] if reason is None else reason, source_revision=config.get('source_revision'), consumer=consumer, inherited_fds=descriptors,
        backend=config.get('backend'))
    return {'job_id': job, 'control_root': str(controller.root), 'state': 'submitted',
            'request': str(controller.home(job) / 'request.json')}


def resume(control_root, job_id, *, lease_fds=()):
    controller = worker.BackupWorker(control_root)
    request = worker._read(controller.home(job_id) / 'request.json')
    consumer = request.get('consumer')
    if not consumer or consumer.get('contract_version') != 'BackupOperatorRequest/1.0':
        raise ValueError('job lacks retained backup operator configuration')
    verifier_module()
    if consumer['configuration']['volume_reservation_required'] and not lease_fds:
        raise ValueError('resume requires a newly admitted live volume reservation')
    controller.resume(job_id, inherited_fds=lease_fds)
    return {'job_id': job_id, 'control_root': str(controller.root), 'state': 'resuming'}


def protection(control_root, *, max_age_seconds):
    result = worker.BackupWorker(control_root).protection(max_age_seconds=max_age_seconds)
    publication = result['latest_verified_publication']
    result['independent_validation'] = 'no publication'
    if publication:
        proof = publication.get('independent_validation') or {}
        conclusion = proof.get('result') or {}
        try:
            module = verifier_module()
            qualified = (proof.get('module') == module.__name__
                and proof.get('code_sha256') == worker._digest(Path(module.__file__))
                and conclusion.get('capture_verified') is True
                and conclusion.get('manifest_sha256') == publication['manifest_sha256']
                and conclusion.get('snapshot_artifact_id') == publication['artifact_id']
                and conclusion.get('database_sha256') == publication['database']['sha256'])
            result['independent_validation'] = 'qualified retained conclusion' if qualified else 'missing, failed or incompatible retained conclusion'
        except (VerifierUnavailable, OSError) as error:
            qualified = False
            result['independent_validation'] = str(error)
        if not qualified:
            result['status'] = 'unqualified'
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    start_parser = commands.add_parser('start')
    start_parser.add_argument('--config', type=Path, required=True)
    start_parser.add_argument('--lease-fd', type=int, action='append', default=[])
    for name in ('status', 'resume', 'cancel', 'protection'):
        command = commands.add_parser(name)
        command.add_argument('--control-root', type=Path, required=True)
        if name != 'protection':
            command.add_argument('--job', required=True)
        if name == 'resume':
            command.add_argument('--lease-fd', type=int, action='append', default=[])
        if name == 'protection':
            command.add_argument('--max-age-seconds', type=float, required=True)
    args = parser.parse_args(argv)
    try:
        if args.command == 'start':
            result = start(args.config, lease_fds=args.lease_fd)
        elif args.command == 'resume':
            result = resume(args.control_root, args.job, lease_fds=args.lease_fd)
        elif args.command == 'protection':
            result = protection(args.control_root, max_age_seconds=args.max_age_seconds)
        else:
            result = getattr(worker.BackupWorker(args.control_root), args.command)(args.job)
        print(canonical_bytes(result).decode())
        return 0
    except (OSError, RuntimeError, ValueError) as error:
        print(canonical_bytes({'state': 'deferred' if isinstance(error, (VerifierUnavailable, worker.BackupJobActive)) else 'failed',
                               'cause': type(error).__name__, 'message': str(error)}).decode())
        return 75 if isinstance(error, (VerifierUnavailable, worker.BackupJobActive)) else 1


if __name__ == '__main__':
    raise SystemExit(main())
