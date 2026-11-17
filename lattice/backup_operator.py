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
from .production_writer_boundary import operator_entry, resume_entry
from .canonical import canonical_bytes, strict_json_loads
from .snapshot_capture import CaptureLimits
from .snapshot_index import InventoryLimits, read_bounded_document


class VerifierUnavailable(RuntimeError):
    pass


class ManagedRouteUnavailable(RuntimeError):
    pass


def launch_adapter(config, *, qualification=None):
    """Consume retained admission; never grant closure/accounting authority.

    The managed child validates the actual job, domain and installed sources
    through InstalledQualifier before its first allocation sample or payload.
    """
    if config.get('backend', {}).get('kind') != 'restic-online-v1':
        return None
    path = config.get('closure_qualification')
    if path is None:
        raise ManagedRouteUnavailable('repository backup requires independent managed accounting admission')
    from .native_settlement import source
    reference, document = source(path)
    if qualification is not None and reference != qualification:
        raise OSError('managed accounting admission bytes differ')
    if document.get('contract_version') not in {'LatticeQuiescenceQualification/1.0', 'IsolatedClosureExperiment/1'}:
        raise ManagedRouteUnavailable('unsupported independent managed accounting admission')
    if not isinstance(document.get('allocation_accounting'), dict):
        raise ManagedRouteUnavailable('independent installed allocation qualification missing')
    from .launchd_backup import LaunchdAdapter
    return LaunchdAdapter(closure_qualification=reference)


def managed_controller(config, *, qualification=None):
    return worker.BackupWorker(Path(config['control_root']), launch_adapter=launch_adapter(config, qualification=qualification))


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
    if not isinstance(value, dict) or not required <= value.keys() or value.keys() - required - {'row_limits', 'source_revision', 'backend', 'integrity', 'closure_qualification', 'writer_boundary'}:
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
    if 'writer_boundary' in value:
        if (not isinstance(value['writer_boundary'], str) or not Path(value['writer_boundary']).is_absolute()
                or 'closure_qualification' not in value or value.get('backend', {}).get('kind') != 'restic-online-v1'):
            raise ValueError('supported writer boundary requires exact repository admission')
    if 'closure_qualification' in value:
        admission_path = value['closure_qualification']
        if not isinstance(admission_path, str) or not Path(admission_path).is_absolute():
            raise ValueError('managed accounting admission path must be absolute')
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
        if backend['kind'] == 'backup-v5' and backend != {'kind': 'backup-v5'}:
            raise ValueError('Backup/5 backend has no repository settings')
        if backend['kind'] == 'restic-online-v1':
            from .snapshot_repository import RepositoryLimits
            if not {'kind', 'repository', 'kit', 'control'} <= backend.keys() or backend.keys() - {'kind', 'repository', 'kit', 'control', 'limits'}:
                raise ValueError('repository backend fields differ')
            for name in ('repository', 'kit', 'control'):
                if not isinstance(backend[name], str) or not Path(backend[name]).is_absolute():
                    raise ValueError('repository backend paths must be absolute')
            RepositoryLimits(**backend.get('limits', {}))
    from .backup_integrity import validate
    validate(value.get('integrity'), value.get('backend', {}))
    return path, value


def configure_online(base, output, *, repository, kit, control, max_bytes, max_seconds, reservation_bytes):
    """Create a new explicit configuration, preserving the supplied Backup/5 budgets."""
    _, config = configuration(base)
    from .backup_repository import bind
    from .backup_integrity import validate
    backend = {'kind': 'restic-online-v1', 'repository': str(repository.resolve(strict=True)),
               'kit': str(kit.resolve(strict=True)), 'control': str(control.resolve(strict=True))}
    bound = bind(backend, Path(config['source']))
    backend['limits'] = bound['limits']
    integrity = {'max_bytes': max_bytes, 'max_seconds': max_seconds, 'max_enroll_batches': 256,
                 'catalog_bytes': 1024 * 1024 * 1024, 'metadata_records': 4096, 'reservation_bytes': reservation_bytes}
    validate(integrity, backend)
    config.update(backend=backend, integrity=integrity)
    # Never overwrite an installed configuration or an unfinished request's input.
    with output.open('x') as stream:
        os.chmod(output, 0o600)
        stream.write(canonical_bytes(config).decode())
        stream.flush()
        os.fsync(stream.fileno())
    return {'state': 'configured', 'configuration': str(output.resolve()), 'backend': backend['kind']}


@operator_entry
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
    adapter = launch_adapter(config)  # Refuse missing admission before creating a request.
    admission_paths = () if adapter is None else (Path(adapter.closure_qualification['ref']),)
    bindings = {str(p.resolve(strict=True)): worker._digest(p.resolve(strict=True)) for p in
                (path, Path(sys.executable), Path(module.__file__), *admission_paths, *map(Path, external_paths))}
    consumer = {'contract_version': 'BackupOperatorRequest/1.0', 'configuration': config,
                'configuration_path': str(path), 'external_bindings': bindings,
                'independent_validation_required': True,
                'validation_limits': validation_limits,
                'resource_qualification': 'explicit budgets; production calibration pending; no hard total-job cap'}
    if adapter is not None:
        # Keep this hash outside configuration: admission itself may bind the
        # configuration bytes. Resume never resolves a replacement admission.
        consumer['closure_qualification'] = adapter.closure_qualification
    control = worker.BackupWorker(Path(config['control_root']), launch_adapter=adapter)
    job = control.submit(Path(config['source']), limits=worker.WorkerLimits(**config['worker_limits']),
        capture_limits=CaptureLimits(**config['capture_limits']), row_limits=InventoryLimits(**config.get('row_limits', {})),
        reason=config['reason'] if reason is None else reason, source_revision=config.get('source_revision'), consumer=consumer, inherited_fds=descriptors,
        backend=config.get('backend'))
    return {'job_id': job, 'control_root': str(control.root), 'state': 'submitted',
            'request': str(control.home(job) / 'request.json')}


@resume_entry
def resume(control_root, job_id, *, lease_fds=()):
    # Read retained authority before constructing a controller or touching controls.
    if not isinstance(job_id, str) or len(job_id) != 32 or any(c not in '0123456789abcdef' for c in job_id):
        raise ValueError('invalid backup job identity')
    root = control_root.expanduser().resolve(strict=True)
    request = worker._read(root / job_id / 'request.json')
    consumer = request.get('consumer')
    if not consumer or consumer.get('contract_version') != 'BackupOperatorRequest/1.0':
        raise ValueError('job lacks retained backup operator configuration')
    # H6/finalization need no source read. Code, backend and external bytes must
    # still match before either recovery or the worker's early success branch.
    worker._check_binding(request, require_source=False)
    verifier_module()
    if consumer['configuration']['volume_reservation_required'] and not lease_fds:
        raise ValueError('resume requires a newly admitted live volume reservation')
    qualification = consumer.get('closure_qualification')
    if request.get('backend', {}).get('kind') == 'restic-online-v1' and qualification is None:
        raise ManagedRouteUnavailable('retained job lacks exact managed admission; no implicit upgrade')
    controller = managed_controller(consumer['configuration'], qualification=qualification)
    if controller.root != control_root.expanduser().resolve():
        raise OSError('retained operator control root differs')
    controller.resume(job_id, inherited_fds=lease_fds)
    current = controller.status(job_id)
    if current['state'] == 'complete':
        return {'job_id': job_id, 'control_root': str(controller.root), 'state': 'complete',
                'payload_retirement': current.get('payload_retirement')}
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
        if publication.get('backend', {}).get('kind') == 'restic-online-v1':
            from .backup_integrity import status
            request = worker._read(worker.BackupWorker(control_root).home(publication['job_id']) / 'request.json')
            result['integrity'] = status(request['consumer']['configuration'])
            integrity = result['integrity']
            # A subsequent independently qualified publication passed native
            # health admission. An earlier budget refusal remains visible but
            # cannot invalidate that publication or require finishing a scrub.
            budget_requalified = (integrity['state'] == 'refused'
                and integrity.get('observed_epoch') is not None
                and publication.get('sealed_epoch', 0) > integrity['observed_epoch'])
            if result['status'] == 'protected' and integrity['state'] in {'failed', 'refused', 'cancelled', 'paused', 'interrupted'} and not budget_requalified:
                result['status'] = 'degraded'
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    start_parser = commands.add_parser('start')
    start_parser.add_argument('--config', type=Path, required=True)
    start_parser.add_argument('--lease-fd', type=int, action='append', default=[])
    configure = commands.add_parser('configure-online')
    for name in ('base', 'output', 'repository', 'kit', 'control'):
        configure.add_argument('--' + name, type=Path, required=True)
    configure.add_argument('--integrity-bytes', type=int, required=True)
    configure.add_argument('--integrity-seconds', type=float, required=True)
    configure.add_argument('--integrity-reservation-bytes', type=int, required=True)
    for name in ('integrity', 'integrity-status', 'integrity-cancel'):
        command = commands.add_parser(name)
        command.add_argument('--config', type=Path, required=True)
        if name == 'integrity':
            command.add_argument('--lease-fd', type=int, action='append', default=[])
            command.add_argument('--adopt-invocation', help='explicit unfinished integrity invocation')
            command.add_argument('--expected-request-sha256', help='SHA-256 of retained original request bytes')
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
        if args.command == 'configure-online':
            result = configure_online(args.base, args.output, repository=args.repository, kit=args.kit,
                control=args.control, max_bytes=args.integrity_bytes, max_seconds=args.integrity_seconds, reservation_bytes=args.integrity_reservation_bytes)
        elif args.command.startswith('integrity'):
            from . import backup_integrity
            _, config = configuration(args.config)
            result = (backup_integrity.run(config, lease_fds=args.lease_fd,
                        adopt_invocation=args.adopt_invocation,
                        expected_request_sha256=args.expected_request_sha256) if args.command == 'integrity'
                      else backup_integrity.status(config) if args.command == 'integrity-status'
                      else backup_integrity.cancel(config))
        elif args.command == 'start':
            result = start(args.config, lease_fds=args.lease_fd)
        elif args.command == 'resume':
            result = resume(args.control_root, args.job, lease_fds=args.lease_fd)
        elif args.command == 'protection':
            result = protection(args.control_root, max_age_seconds=args.max_age_seconds)
        else:
            result = getattr(worker.BackupWorker(args.control_root), args.command)(args.job)
        print(canonical_bytes(result).decode())
        if args.command == 'integrity' and result['state'] not in {'complete', 'disabled'}:
            return 75
        return 0
    except (OSError, RuntimeError, ValueError) as error:
        print(canonical_bytes({'state': 'deferred' if isinstance(error, (VerifierUnavailable, ManagedRouteUnavailable, worker.BackupJobActive)) else 'failed',
                               'cause': type(error).__name__, 'message': str(error)}).decode())
        return 75 if isinstance(error, (VerifierUnavailable, ManagedRouteUnavailable, worker.BackupJobActive)) else 1


if __name__ == '__main__':
    raise SystemExit(main())
