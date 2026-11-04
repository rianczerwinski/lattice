"""Bounded scheduled opportunities over the repository's native scrub journal.

The native intents/resolutions own work identity and completed coverage. This
adapter retains only invocation bindings and observations, never another queue.
"""
from contextlib import closing
from dataclasses import replace
import math
from pathlib import Path
import sys
import time
import uuid

from . import backup_worker as worker
from .backup_repository import KIND, bind
from .canonical import generated_object
from .repository_checkpoint import Checkpoints
from .repository_operation import operation
from .repository_verification import Scrubber, scrub_state, health
from .snapshot_index import SnapshotCancelled, SnapshotResourceRefusal
from .snapshot_repository import Repository, RepositoryLimits, atomic, document


def validate(value, backend):
    if value is None:
        return None
    fields = {'max_bytes', 'max_seconds', 'max_enroll_batches', 'catalog_bytes', 'metadata_records', 'reservation_bytes'}
    if not isinstance(value, dict) or set(value) != fields or backend.get('kind') != KIND:
        raise ValueError('integrity requires restic-online-v1 and explicit bounded fields')
    for name, number in value.items():
        if (type(number) not in (int, float) or not math.isfinite(number) or number <= 0
                or name != 'max_seconds' and type(number) is not int):
            raise ValueError('positive finite integrity bound required: ' + name)
    ceiling = RepositoryLimits(**backend.get('limits', {})).catalog_bytes
    if not 4096 <= value['catalog_bytes'] <= ceiling:
        raise ValueError('integrity catalog must fit selected repository ceiling')
    if value['reservation_bytes'] < value['max_bytes'] + value['catalog_bytes']:
        raise ValueError('integrity reservation must cover readback and catalog budgets')
    return value


def status(config):
    if config.get('integrity') is None:
        return {'state': 'disabled', 'basis': 'no configured integrity opportunity'}
    pointer = Path(config['backend']['control']) / 'scheduled-integrity.json'
    if not pointer.exists():
        return {'state': 'not-started', 'oldest_age_seconds': None}
    result = document(pointer)
    try:
        with operation(config['backend']['repository']):
            result['repository_ownership_held'] = False
    except BlockingIOError:
        result['repository_ownership_held'] = True
    if result['state'] == 'running' and not result['repository_ownership_held']:
        result['state'] = 'interrupted'
    epoch = (result.get('coverage') or {}).get('oldest_verified_epoch')
    result['oldest_age_seconds'] = max(0, time.time() - epoch) if epoch else None
    result['observation_age_seconds'] = max(0, time.time() - result['observed_epoch'])
    native_status = pointer.with_name('scrub-status.json')
    if native_status.exists():
        result['native_progress'] = document(native_status)
        result['native_progress_basis'] = 'repository-wide latest completed or failed native unit; may predate this opportunity'
    result['basis'] = 'retained bounded opportunity; daily opportunity is not daily coverage'
    return result


def cancel(config):
    if config.get('integrity') is None:
        raise ValueError('integrity is not configured')
    path = Path(config['backend']['control']) / 'scheduled-integrity-cancel.json'
    current = status(config)
    if current['state'] == 'not-started':
        return {'state': 'not-started'}
    atomic(path, {'attempt_id': current['attempt_id']})
    return {'state': 'cancel-requested', 'status': status(config)}


def run(config, *, lease_fds=()):
    budget = validate(config.get('integrity'), config.get('backend', {}))
    if budget is None:
        return status(config)
    descriptors = worker._open_descriptors(lease_fds)
    if config['volume_reservation_required'] and not descriptors:
        raise ValueError('integrity requires a live volume reservation descriptor')
    started, epoch = time.monotonic(), time.time()
    attempt_id = uuid.uuid4().hex
    control = Path(config['backend']['control'])
    cancel_path = control / 'scheduled-integrity-cancel.json'
    from .backup_pressure import PhasePressure
    limits = RepositoryLimits(**config['backend'].get('limits', {}))
    limits = replace(limits, min_free_bytes=max(limits.min_free_bytes,
        worker.CaptureLimits(**config['capture_limits']).min_free_bytes))
    pressure = PhasePressure(control, growth_bytes=budget['reservation_bytes'], min_free_bytes=limits.min_free_bytes)
    def stopped():
        pressure.check()
        if cancel_path.exists() and document(cancel_path)['attempt_id'] == attempt_id:
            raise SnapshotCancelled('scheduled integrity cancelled; native units retained')
        if time.monotonic() - started >= budget['max_seconds']:
            raise SnapshotResourceRefusal('scheduled integrity deadline; native units retained')
        return False
    # Acquisition is nonblocking. Constructor probes inherit both reservations
    # and operation ownership, including when this operator dies unexpectedly.
    with operation(config['backend']['repository']) as lease:
        backend = bind(config['backend'], Path(config['source']), operation_lease=lease, select_baseline=False)
        backend.pop('baseline')  # Scrub has no selected checkpoint dependency.
        binding = {'configuration': config, 'backend': backend, 'code': worker._code(),
                   'python': {'executable': sys.executable, 'version': sys.version}}
        pointer = control / 'scheduled-integrity.json'
        previous = document(pointer) if pointer.exists() else None
        # A healthy zero-work deferral admitted no native intent. The next
        # opportunity may use corrected budgets; unresolved work stays bound.
        resume = previous is not None and previous['state'] not in {'complete', 'deferred'}
        if resume:
            home = control / previous['invocation']
            request = document(home / 'request.json')
            if request['binding'] != binding:
                raise OSError('unfinished integrity binding changed; use retained compatible runtime/configuration')
        else:
            home = control / ('integrity-' + uuid.uuid4().hex)
            home.mkdir(mode=0o700)
            request = {'contract_version': 'ScheduledIntegrityRequest/1.0', 'binding': binding,
                       'started_epoch': epoch, 'before_intents': None}
            atomic(home / 'binding.json', binding)
        def save_request():
            previous_id = request.get('generated_object', {}).get('artifact_id')
            request['generated_object'] = generated_object(kind='scheduled-integrity-request',
                schema_name='scheduled-integrity-request', subject='lattice:integrity:' + home.name,
                sources=[{'ref': str(home/'binding.json'), 'revision': None, 'sha256': worker._digest(home/'binding.json')}],
                parent_artifact_id=previous_id)
            atomic(home / 'request.json', request)
        if not resume:
            save_request()
        observation = {'state': 'running', 'invocation': home.name, 'attempt_id': attempt_id, 'started_epoch': epoch,
                       'observed_epoch': epoch, 'resumed': resume, 'coverage': (previous or {}).get('coverage')}
        def observe(**values):
            observation.update(values, observed_epoch=time.time(), elapsed_seconds=time.monotonic()-started,
                               phase_pressure=pressure.observation)
            atomic(home / 'status.json', observation)
            atomic(pointer, observation)
        observe()
        try:
            stopped()
            repo = Repository(backend['repository'], backend['kit'], backend['control'],
                limits=limits, cancel=stopped, inherited_fds=(*descriptors, lease.fd))
            with repo.operation(lease), closing(Checkpoints(repo, catalog_bytes=budget['catalog_bytes'],
                    scrub_metadata_records=budget['metadata_records'])) as store:
                scrub = Scrubber(store)
                state = scrub_state(store)
                if request['before_intents'] is None:
                    request['before_intents'] = sorted(state['intents'])
                    # Existing unresolved checks must also be recovered. Their
                    # exact native checker binding is enforced by recover().
                    request['pending_at_start'] = sorted(state['pending'])
                    save_request()
                admitted = set(state['intents']) - set(request['before_intents'])
                admitted.update(request.get('pending_at_start', []))
                pending = sorted(admitted & state['pending'].keys())
                if pending:
                    # One recovery unit per opportunity; successful prior units
                    # are never read again after interruption/acknowledgment loss.
                    check = state['pending'][pending[0]]
                    result = scrub.recover(check['check_id'], max_bytes=budget['max_bytes'],
                        max_seconds=budget['max_seconds'], operation_lease=lease)
                    remaining = pending[1:]
                elif admitted:
                    # The last resolution survived an operator acknowledgment
                    # loss. Import its receipt, without issuing another check.
                    health(store)
                    scrub.retire_resolved(state)
                    scrub.enroll(max_batches=budget['max_enroll_batches'], deadline=started+budget['max_seconds'])
                    result, remaining = scrub.status(), []
                else:
                    result = scrub.step(max_bytes=budget['max_bytes'], max_seconds=budget['max_seconds'],
                        max_enroll_batches=budget['max_enroll_batches'], operation_lease=lease)
                    if not result['completed_batches_this_step'] and (result['population_bytes'] or not result['enrollment_complete']):
                        observe(state='deferred', coverage=result, remaining_intents=[],
                                reason='no batch fits this opportunity; coverage remains pending, increase explicit byte/time budgets if persistent')
                        return dict(observation)
                    remaining = []
                pressure.check(force=True)
                observe(state='paused' if remaining else 'complete', coverage=result,
                        remaining_intents=remaining, time_bound_basis='cooperative deadline; native sampling up to one second and settlement up to four seconds; metadata work separately bounded')
                return dict(observation)
        except Exception as error:
            observe(state='cancelled' if isinstance(error, SnapshotCancelled) else 'refused' if isinstance(error, SnapshotResourceRefusal) else 'failed',
                    error={'type': type(error).__name__, 'message': str(error)})
            raise
