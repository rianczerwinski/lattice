"""Change only the committed launchd backup selection under installer ownership."""
from __future__ import annotations

from contextlib import ExitStack, contextmanager
import json
from pathlib import Path
import plistlib

from lattice.canonical import generated_object, validate_generated_object_envelope
from ops import installer_backup_preservation as preservation


CONTRACT = 'LatticeBackupSelection/1.0'
PHASE = 'backup-selecting'


def _entrypoint(i):
    source = Path(i.__file__).resolve()
    paths = (source, Path(__file__).resolve(), Path(preservation.__file__).resolve())
    return {
        'command': [str(i.source_python()), '-B', str(source), '--recover'],
        'sources': {str(path): i.exact_sha256(path) for path in paths},
    }


def _sources(record):
    files = record['recovery_entrypoint']['sources'] | record['previous']['pin']['files'] | record['candidate']['pin']['files']
    return [{'ref': path, 'revision': None, 'sha256': digest} for path, digest in sorted(files.items())]


def validate(i, record):
    if (record.get('phase') != PHASE
            or record.get('recovery_entrypoint') != _entrypoint(i)
            or not isinstance(record.get('source_revision'), str)):
        raise i.MaintenanceRecoveryRefused('backup selection recovery source or phase differs')
    for key in ('previous', 'candidate'):
        selection = record[key]
        state = i._decode_file_state(selection['plist'])
        if (state is None or type(selection.get('loaded')) is not bool
                or not isinstance(selection.get('pin'), dict)):
            raise i.MaintenanceRecoveryRefused('retained backup selection is incomplete')
    if record['candidate']['loaded'] is not True:
        raise i.MaintenanceRecoveryRefused('retained backup candidate must select a loaded job')
    envelope = record['generated_object']
    validate_generated_object_envelope(envelope)
    if (envelope['kind'] != 'backup-selection' or envelope['role'] != 'canonical'
            or envelope['schema'] != {'name': 'lattice-backup-selection', 'version': 1}
            or envelope['subject'] != str(_plist(i)) or envelope['sources'] != _sources(record)):
        raise i.MaintenanceRecoveryRefused('backup selection evidence differs from retained pins')


def _plist(i):
    return i.LAUNCH_AGENTS / (i.BACKUP_LABEL + '.plist')


def _configuration(i, selection):
    from lattice.scheduled_settings import resolve
    target = Path(selection['pin']['runtime'])
    return resolve(target, data_root=i.DEFAULT_DATA_ROOT)


def _check_candidate(i, selected):
    from lattice.migration_permit import preparation_deadline, remaining_seconds
    operator = selected.operator
    if operator.get('backend', {}).get('kind') != 'restic-online-v1':
        return
    if operator.get('writer_boundary') is None:
        raise i.MaintenanceRecoveryRefused('incremental scheduler requires protected production writer admission')
    i.run([*i.candidate_python(selected.runtime, '-c'),
           "from pathlib import Path; import sys; "
           "from lattice.backup_operator import configuration, launch_adapter; "
           "from lattice.production_writer_boundary import admission; "
           "_, config = configuration(Path(sys.argv[1])); "
           "admission(config); launch_adapter(config)", str(selected.configuration)],
          cwd=selected.runtime, capture=True, timeout=remaining_seconds(preparation_deadline()))


@contextmanager
def _exclude_workers(i, record):
    roots = {Path(_configuration(i, selection).operator['control_root'])
             for selection in (record['previous'], record['candidate'])}
    with ExitStack() as stack:
        leases = {root: stack.enter_context(i._ProductionExclusion({'worker_root': root}, include_repository=False))
                  for root in sorted(roots)}
        yield leases


def _check_leases(leases):
    for lease in leases.values():
        lease.check()


def _check_predecessors(i, leases):
    from lattice import backup_worker as worker
    for root in leases:
        try:
            job = worker._read(root / 'active.json')['job_id']
        except FileNotFoundError:
            continue
        status = worker.BackupWorker(root).status(job, _owns_lease=True)
        if status['state'] not in {'complete', 'abandoned'} or status['supervisor_alive']:
            raise i.MaintenanceRecoveryRefused(
                f'backup predecessor {job} needs its native recovery or explicit disposition before switching'
            )


def _verify_pin(i, selection):
    state = i._decode_file_state(selection['plist'])
    if preservation.pinned(i, state) != selection['pin']:
        raise i.MaintenanceRecoveryRefused('retained backup runtime or component pin changed')
    return state


def _observed(i, states, *, idle=False):
    path = _plist(i)
    state = i._file_state(path)
    if state not in states:
        raise i.MaintenanceRecoveryRefused('installed backup plist matches neither retained selection')
    loaded = preservation.loaded(i, plistlib.loads(state.content), path, idle=idle)
    return state, loaded


def _settle(i, record, leases):
    previous = record['previous']
    candidate = record['candidate']
    old_state = _verify_pin(i, previous)
    new_state = _verify_pin(i, candidate)
    _check_leases(leases)
    path = _plist(i)
    state, loaded = _observed(i, (old_state, new_state))
    if (state, loaded) == (new_state, True):
        # Bootstrap may have succeeded just before the operator died. Keep a
        # valid published selection, including any work admitted since then.
        _check_candidate(i, _configuration(i, candidate))
    elif (state, loaded) != (old_state, previous['loaded']):
        _observed(i, (state,), idle=True)
        _check_leases(leases)
        if loaded:
            i.unload_job(i.BACKUP_LABEL)
        if state != old_state:
            i._restore_file(path, old_state)
        if previous['loaded']:
            i.reload_job(i.BACKUP_LABEL, path)
        if _observed(i, (old_state,)) != (old_state, previous['loaded']):
            raise i.MaintenanceRecoveryRefused('previous backup selection did not settle')
    _check_leases(leases)
    i.clear_maintenance_record(backup_selection=True)


def recover(i, record):
    """Resolve retained selection intent while the installer lock is held."""
    with _exclude_workers(i, record) as leases:
        _settle(i, record, leases)
    return True


def publish(i, target):
    """Publish an existing immutable candidate while the installer lock is held."""
    if i.sys.platform != 'darwin':
        raise RuntimeError('backup-only selection requires launchd')
    if i.read_maintenance_record() is not None:
        raise i.MaintenanceRecoveryRefused('another maintenance operation is retained; use its recovery entrypoint')
    target = target.expanduser().resolve(strict=True)
    old, loaded, old_pin = preservation.capture(i, idle=True)
    new = i.FileState(
        content=plistlib.dumps(i.plist_payload(i.BACKUP_LABEL, backup=True, runtime_id=target.name, target=target),
                               sort_keys=True),
        mode=old.mode,
    )
    old_pin.pop('loaded')
    record = {
        'contract_version': CONTRACT,
        'phase': PHASE,
        'source_revision': i.git_revision(i.SOURCE_ROOT),
        'recovery_entrypoint': _entrypoint(i),
        'previous': {'plist': i._encode_file_state(old), 'loaded': loaded, 'pin': old_pin},
        'candidate': {'plist': i._encode_file_state(new), 'loaded': True, 'pin': preservation.pinned(i, new)},
    }
    record['generated_object'] = generated_object(
        kind='backup-selection', schema_name='lattice-backup-selection', subject=str(_plist(i)), sources=_sources(record),
    )
    with _exclude_workers(i, record) as leases:
        _check_candidate(i, _configuration(i, record['candidate']))
        _check_predecessors(i, leases)
        _verify_pin(i, record['previous'])
        _verify_pin(i, record['candidate'])
        if _observed(i, (old,), idle=True) != (old, loaded):
            raise i.MaintenanceRecoveryRefused('previous backup selection changed during preparation')
        if old == new and loaded:
            return
        validate(i, record)
        _check_leases(leases)
        i.write_atomic(i.maintenance_record_path(), json.dumps(record, sort_keys=True).encode(), mode=0o600)
        try:
            if _observed(i, (old,), idle=True) != (old, loaded):
                raise i.MaintenanceRecoveryRefused('previous backup selection changed before cutover')
            # Unload before swapping files so an interrupted state has either
            # the matching loaded job or no loaded job for the current plist.
            if loaded:
                i.unload_job(i.BACKUP_LABEL)
            _check_leases(leases)
            i._restore_file(_plist(i), new)
            i.reload_job(i.BACKUP_LABEL, _plist(i))
            if _observed(i, (new,)) != (new, True):
                raise i.MaintenanceRecoveryRefused('candidate backup job did not load')
            _verify_pin(i, record['candidate'])
            _check_leases(leases)
            i.clear_maintenance_record(backup_selection=True)
        except BaseException as error:
            try:
                with i.rollback_section():
                    _settle(i, record, leases)
            except BaseException as recovery_error:
                raise BaseExceptionGroup('backup selection and recovery both failed', [error, recovery_error])
            raise
