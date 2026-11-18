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
from .canonical import canonical_bytes, generated_object
from .repository_checkpoint import Checkpoints
from .repository_operation import operation
from .repository_verification import Scrubber, scrub_state, health
from .snapshot_index import SnapshotCancelled, SnapshotResourceRefusal
from .snapshot_repository import Repository, RepositoryLimits, atomic, document, exact_id, sha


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


def _newer_accepted_observation(value, failure):
    # A malformed pointer's timestamp cannot supersede an observed read/validation
    # failure. Keep the legacy admission classification exactly as retained.
    return (isinstance(value, dict)
        and isinstance(value.get('state'), str)
        and value.get('state') in {'running', 'complete', 'deferred', 'paused', 'failed', 'refused', 'cancelled', 'interrupted'}
        and isinstance(value.get('invocation'), str)
        and value['invocation'].startswith('integrity-')
        and Path(value['invocation']).name == value['invocation']
        and (value.get('coverage') is None or isinstance(value['coverage'], dict))
        and type(value.get('observed_epoch')) in (int, float)
        and math.isfinite(value['observed_epoch'])
        and value['observed_epoch'] > failure['observed_epoch'])


def status(config):
    if config.get('integrity') is None:
        return {'state': 'disabled', 'basis': 'no configured integrity opportunity'}
    pointer = Path(config['backend']['control']) / 'scheduled-integrity.json'
    # One fixed record exposes failures that could not safely own the pointer.
    # Per-attempt evidence remains immutable; status never scans that history.
    failure_path = pointer.with_name('scheduled-integrity-latest-failure.json')
    try:
        failure = document(failure_path)
    except FileNotFoundError:
        failure = None
    except (OSError, ValueError, TypeError) as error:
        raise OSError(f'integrity failure observation unavailable: {failure_path}: {error}') from error
    else:
        if (not isinstance(failure, dict)
                or not isinstance(failure.get('state'), str)
                or failure['state'] not in {'failed', 'refused', 'cancelled', 'interrupted'}
                or not isinstance(failure.get('attempt_id'), str)
                or not failure['attempt_id']
                or type(failure.get('observed_epoch')) not in (int, float)
                or not math.isfinite(failure['observed_epoch'])
                or not isinstance(failure.get('error'), dict)
                or not all(isinstance(failure['error'].get(k), str) for k in ('type', 'message'))
                or failure.get('coverage') is not None and not isinstance(failure['coverage'], dict)):
            raise OSError(f'integrity failure observation malformed: {failure_path}')
        covered = (failure.get('coverage') or {}).get('oldest_verified_epoch')
        if covered is not None and (type(covered) not in (int, float) or not math.isfinite(covered)):
            raise OSError(f'integrity failure coverage malformed: {failure_path}')
    pointer_error = None
    pointer_present = pointer.exists()
    try:
        result = document(pointer) if pointer_present else None
    except Exception as error:
        if failure is None:
            raise
        result = None
        pointer_error = {'type': type(error).__name__, 'message': str(error)}
    if failure is not None and not _newer_accepted_observation(result, failure):
        result = {**failure, 'accepted_work': result, 'accepted_work_pointer': str(pointer)}
        if pointer_error is not None:
            result['accepted_work_error'] = pointer_error
        result['basis'] = 'latest failed observation; accepted-work pointer preserved separately'
    else:
        if not pointer_present:
            return {'state': 'not-started', 'oldest_age_seconds': None}
        result['basis'] = 'retained bounded opportunity; daily opportunity is not daily coverage'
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


# Whole-file identities for the calls used by scrub, not every imported module.
# Checkpoints supplies catalog construction/close; snapshot_capture supplies
# CaptureLimits and the copy_extent helpers used by native receipt admission.
# Execution adapters may change; their bounds, reservation and pressure controls
# are still validated on the normal run path. The full inventory stays retained.
_SCRUB_MODULES = {'repository_verification.py', 'repository_listing.py',
    'snapshot_repository.py', 'repository_checkpoint.py', 'backup_repository.py',
    'canonical.py', 'durability.py', 'snapshot_index.py', 'repository_operation.py',
    'payload_scratch.py', 'snapshot_capture.py', 'backup_attribution.py'}


def _execution_compatible(previous, successor):
    def semantic(binding):
        config = binding['configuration']
        # Source participates in repository/source exclusion, never scrub input.
        # Other operator settings select capture/protection, not native checks.
        return {key:config[key] for key in ('contract_version', 'source')}
    if (semantic(previous) != semantic(successor)
            or {k:v for k,v in previous['backend'].items() if k != 'limits'} !=
               {k:v for k,v in successor['backend'].items() if k != 'limits'}):
        raise OSError('integrity adoption repository/semantic binding differs')
    def modules(binding):
        code = binding['code']
        anchors = [Path(p).parent for p in code if Path(p).name == 'repository_verification.py']
        if len(anchors) != 1:
            raise OSError('integrity adoption checker inventory unavailable')
        root = anchors[0]
        if any(not Path(p).is_relative_to(root) for p in code):
            raise OSError('integrity adoption code inventory outside package')
        return {Path(p).relative_to(root).as_posix(): digest for p,digest in code.items()}
    old, new = modules(previous), modules(successor)
    from . import repository_verification
    checker = worker._digest(Path(repository_verification.__file__))
    if (old.get('repository_verification.py') != checker
            or new.get('repository_verification.py') != checker
            or not _SCRUB_MODULES <= old.keys() or not _SCRUB_MODULES <= new.keys()
            or any(old[name] != new[name] for name in _SCRUB_MODULES)):
        raise OSError('integrity adoption native checker/dependencies differ; compatibility unproven')
    return checker


def _adopt_execution(home, request, binding, state, repo, *, expected_digest=None):
    """Retain an immutable execution transition, never rewrite native work.

    Called under repository exclusion and catalog lock after authenticated native
    journal reconstruction. Each successor has its own record; retries reuse it
    and later compatible corrections can retain another without a one-shot lock.
    """
    path = home / ('execution-' + sha(canonical_bytes(binding)) + '.json')
    original = home / 'request.json'
    request_digest = worker._digest(original)
    if (original.is_symlink() or (home/'binding.json').is_symlink()
            or document(original) != request or document(home/'binding.json') != request['binding']
            or request['before_intents'] is None
            or expected_digest is not None and request_digest != exact_id(expected_digest)):
        raise OSError('integrity adoption original request differs or lacks accepted boundary')
    checker = _execution_compatible(request['binding'], binding)
    if repo.repository_id != binding['backend']['repository_id']:
        raise OSError('integrity adoption actual repository differs')
    intents = state['intents']
    if not (set(request['before_intents']) | set(request['pending_at_start'])) <= intents.keys():
        raise OSError('integrity adoption original native journal evidence unavailable')
    eligible = (intents.keys() - set(request['before_intents'])) | set(request['pending_at_start'])
    if any(intents[key]['checker_sha256'] != checker for key in eligible):
        raise OSError('integrity adoption recorded native checker differs')
    if state['corrupt']:
        raise OSError('integrity adoption blocked by native corruption finding')
    evidence = {kind: {key:sha(canonical_bytes(value)) for key,value in state[kind].items()}
        for kind in ('intents', 'resolved')}
    fixed = {'contract_version':'ScheduledIntegrityExecution/1.0', 'invocation':home.name,
        'original_request_sha256':request_digest,
        'original_binding_sha256':worker._digest(home/'binding.json'),
        'execution_binding':binding, 'checker_sha256':checker,
        'compatibility':'exact repository/kit/native checker and named scrub dependency modules; validated operational selections'}
    if path.is_symlink():
        raise OSError('redirected integrity execution record')
    if path.exists():
        retained = document(path)
        if any(retained.get(k) != v for k,v in fixed.items()):
            raise OSError('integrity execution continuation binding differs')
        for kind in ('intents', 'resolved'):
            if any(evidence[kind].get(k) != v for k,v in retained['native_evidence'][kind].items()):
                raise OSError('integrity execution native evidence differs')
    else:
        if expected_digest is None:
            raise OSError('integrity execution adoption requires explicit original request digest')
        record = {**fixed, 'native_evidence':evidence}
        record['generated_object'] = generated_object(kind='scheduled-integrity-execution',
            schema_name='scheduled-integrity-execution', subject='lattice:integrity:' + home.name,
            sources=[{'ref':str(original), 'revision':None, 'sha256':request_digest},
                {'ref':str(home/'binding.json'), 'revision':None, 'sha256':fixed['original_binding_sha256']}])
        atomic(path, record)
    return path


def run(config, *, lease_fds=(), adopt_invocation=None, expected_request_sha256=None):
    if config.get('writer_boundary') is not None:
        from .protected_integrity import active
        from .allocation_retirement import route_coverage
        coverage=active(config,lease_fds)
        with route_coverage(coverage):
            return _run(config,lease_fds=lease_fds,adopt_invocation=adopt_invocation,
                expected_request_sha256=expected_request_sha256,coverage=coverage)
    return _run(config,lease_fds=lease_fds,adopt_invocation=adopt_invocation,
        expected_request_sha256=expected_request_sha256)


def _run(config, *, lease_fds=(), adopt_invocation=None, expected_request_sha256=None, coverage=None):
    if (adopt_invocation is None) != (expected_request_sha256 is None):
        raise ValueError('integrity adoption requires invocation and expected original request digest')
    if expected_request_sha256 is not None:
        exact_id(expected_request_sha256)
    budget = validate(config.get('integrity'), config.get('backend', {}))
    if budget is None:
        if adopt_invocation is not None:
            raise ValueError('integrity adoption requires a configured opportunity')
        return status(config)
    started, epoch = time.monotonic(), time.time()
    attempt_id = uuid.uuid4().hex
    control = Path(config['backend']['control'])
    cancel_path = control / 'scheduled-integrity-cancel.json'
    from .backup_pressure import PhasePressure
    pressure = None
    def stopped():
        if pressure is not None:
            pressure.check()
        if cancel_path.exists() and document(cancel_path)['attempt_id'] == attempt_id:
            raise SnapshotCancelled('scheduled integrity cancelled; native units retained')
        if time.monotonic() - started >= budget['max_seconds']:
            raise SnapshotResourceRefusal('scheduled integrity deadline; native units retained')
        return False
    # Contention must never replace another owner's observation.
    with operation(config['backend']['repository']) as lease:
        pointer = control / 'scheduled-integrity.json'
        pointer_owned = False
        home, pressure, home_ready = None, None, False
        native_may_have_started = True  # Unknown predecessors are never empty.
        observation = {'state': 'running', 'invocation': None, 'attempt_id': attempt_id,
            'started_epoch': epoch, 'observed_epoch': epoch, 'resumed': False,
            'coverage': None, 'native_admission': 'unknown'}

        def observe(**values):
            observation.update(values, observed_epoch=time.time(), elapsed_seconds=time.monotonic()-started,
                phase_pressure=pressure.observation if pressure is not None else None,
                phase_pressure_basis='observed' if pressure is not None else 'not constructed; no pressure observation')
            # An unreadable predecessor may be the only accepted-work reference.
            # Until validated, report beside it without replacing its bytes.
            errors = []
            paths = [pointer if pointer_owned else
                control / ('scheduled-integrity-failure-' + attempt_id + '.json')]
            if not pointer_owned:
                # Attempt both publications independently: a reporting error must
                # not hide the primary error or prevent the latest-health signal.
                paths.append(control / 'scheduled-integrity-latest-failure.json')
            if home_ready:
                paths.insert(0, home / 'status.json')
                if observation['state'] not in {'running', 'complete', 'deferred', 'paused'}:
                    paths.insert(0, home / ('failure-' + attempt_id + '.json'))
            for path in paths:
                try:
                    atomic(path, observation)
                except Exception as reporting_error:
                    errors.append(str(path) + ': ' + type(reporting_error).__name__ + ': ' + str(reporting_error))
            if errors:
                raise OSError('integrity publication incomplete: ' + '; '.join(errors))

        def save_request():
            previous_id = request.get('generated_object', {}).get('artifact_id')
            request['generated_object'] = generated_object(kind='scheduled-integrity-request',
                schema_name='scheduled-integrity-request', subject='lattice:integrity:' + home.name,
                sources=[{'ref': str(home/'binding.json'), 'revision': None, 'sha256': worker._digest(home/'binding.json')}],
                parent_artifact_id=previous_id)
            atomic(home / 'request.json', request)

        try:
            pre_native_previous = None
            pointer_present = pointer.exists()
            previous = document(pointer) if pointer_present else None
            if pointer_present:
                if (not isinstance(previous, dict)
                        or previous.get('state') not in {'running', 'complete', 'deferred', 'paused', 'failed', 'refused', 'cancelled', 'interrupted'}
                        or not isinstance(previous.get('invocation'), str)
                        or not previous['invocation'].startswith('integrity-')
                        or Path(previous['invocation']).name != previous['invocation']
                        or previous.get('coverage') is not None and not isinstance(previous['coverage'], dict)):
                    raise OSError('integrity accepted-work state unavailable; explicit recovery required')
            observation['coverage'] = (previous or {}).get('coverage')
            resume = previous is not None and previous['state'] not in {'complete', 'deferred'}
            if resume:
                invocation = previous['invocation']
                home = control / invocation
                home_ready = home.is_dir()
                observation.update(invocation=invocation, resumed=True,
                    binding_sha256=previous.get('binding_sha256'))
                if 'native_admission' in previous:
                    observation['native_admission'] = previous['native_admission']
                else:
                    # Absence identifies a legacy request until its saved
                    # baseline classifies it; interruption must preserve that.
                    observation.pop('native_admission')
                pointer_owned = True
                observe()
                if observation.get('native_admission', 'unknown') not in {'not-started', 'possible', 'unknown'}:
                    raise OSError('integrity admission state damaged; explicit recovery required')
                if observation.get('native_admission') == 'not-started':
                    # This successor publishes the admission fence before any
                    # scrub entry. Partial setup is safe to abandon only here.
                    resume = False
                    pre_native_previous = previous
                else:
                    request = document(home / 'request.json')
                    if (not isinstance(request, dict) or not
                            {'contract_version', 'binding', 'before_intents'} <= request.keys()):
                        raise OSError('integrity accepted-work request damaged; explicit recovery required')
                    before = request['before_intents']
                    if (request['contract_version'] != 'ScheduledIntegrityRequest/1.0'
                            or not isinstance(request['binding'], dict)
                            or request['binding'] != document(home / 'binding.json')
                            or before is not None and (not isinstance(before, list)
                                or any(not isinstance(item, str) for item in before))
                            or before is None and 'pending_at_start' in request
                            or before is not None and 'pending_at_start' not in request
                            or not isinstance(request.get('pending_at_start', []), list)
                            or any(not isinstance(item, str) for item in request.get('pending_at_start', []))):
                        raise OSError('integrity accepted-work request damaged; explicit recovery required')
                    if before is None:
                        if 'native_admission' in previous:
                            raise OSError('integrity admission fence lacks baseline; explicit recovery required')
                        # Compatible legacy requests also saved a baseline before
                        # entering the scrubber. Absence/unreadability proves nothing.
                        resume = False
                        pre_native_previous = {**previous, 'binding_sha256': sha(canonical_bytes(request['binding']))}
            if adopt_invocation is not None:
                if not resume or adopt_invocation != invocation:
                    raise OSError('integrity adoption requires exact unfinished invocation')
                if worker._digest(home/'request.json') != expected_request_sha256:
                    raise OSError('integrity adoption original request digest differs')
            if not resume and pre_native_previous is None:
                invocation = 'integrity-' + uuid.uuid4().hex
                home = control / invocation
                home_ready = False
                observation.update(invocation=invocation, native_admission='not-started')
            observation['resumed'] = resume
            native_may_have_started = resume
            if not resume:
                observation['native_admission'] = 'not-started'
            # Cancellation and interruption now refer to this attempt throughout
            # read-only binding, resource setup, and observer entry.
            pointer_owned = True
            observe()
            descriptors = worker._open_descriptors(lease_fds)
            if config['volume_reservation_required'] and not descriptors:
                raise ValueError('integrity requires a live volume reservation descriptor')
            limits = RepositoryLimits(**config['backend'].get('limits', {}))
            limits = replace(limits, min_free_bytes=max(limits.min_free_bytes,
                worker.CaptureLimits(**config['capture_limits']).min_free_bytes))
            from .backup_allocation import observed_operation
            from .snapshot_index import JobResources
            resources = JobResources(directory=control,
                max_spool_bytes=budget['catalog_bytes'], deadline=started+budget['max_seconds'], cancel=lambda: cancel_path.exists() and document(cancel_path)['attempt_id'] == attempt_id)
            backend = bind(config['backend'], Path(config['source']), operation_lease=lease, select_baseline=False)
            backend.pop('baseline')  # Scrub has no selected checkpoint dependency.
            binding = {'configuration': config, 'backend': backend, 'code': worker._code(),
                       'python': {'executable': sys.executable, 'version': sys.version}}
            binding_digest = sha(canonical_bytes(binding))
            execution_adoption = resume and (adopt_invocation is not None or
                (home/('execution-' + binding_digest + '.json')).exists())
            if execution_adoption:
                _execution_compatible(request['binding'], binding)
                if not descriptors or not config['volume_reservation_required']:
                    raise ValueError('integrity adoption requires live reservation enforcement')
            elif resume and request['binding'] != binding:
                raise OSError('unfinished integrity binding changed; use retained compatible runtime/configuration or explicit execution adoption')
            if pre_native_previous is not None and pre_native_previous.get('binding_sha256') != binding_digest:
                invocation = 'integrity-' + uuid.uuid4().hex
                home, home_ready = control / invocation, False
                observation.update(invocation=invocation, native_admission='not-started')
            # Exact preflight retries retain the observer's inventory/cursor.
            # Corrected inputs get a fresh observation without discarding old work.
            observe(binding_sha256=binding_digest)
            from contextlib import nullcontext
            observation_context = nullcontext(coverage.monitor) if coverage is not None else observed_operation(config['backend']['repository'], control, lease,
                    execution=invocation, resources=resources, min_free_bytes=limits.min_free_bytes)
            with observation_context:
                pressure = coverage if coverage is not None else PhasePressure(control, growth_bytes=budget['reservation_bytes'],
                    min_free_bytes=limits.min_free_bytes)
                if not resume:
                    if coverage is not None:
                        coverage.begin('integrity','home',(home,),route='integrity.home')
                    home.mkdir(mode=0o700, exist_ok=True)
                    home_ready = True
                    atomic(home / 'binding.json', binding)
                    request = {'contract_version': 'ScheduledIntegrityRequest/1.0', 'binding': binding,
                               'started_epoch': epoch, 'before_intents': None}
                    save_request()
                observe()
                stopped()
                repo = Repository(backend['repository'], backend['kit'], backend['control'],
                    limits=limits, cancel=stopped, inherited_fds=(*descriptors, lease.fd))
                with repo.operation(lease), closing(Checkpoints(repo, catalog_bytes=budget['catalog_bytes'],
                        scrub_metadata_records=budget['metadata_records'])) as store:
                    scrub = Scrubber(store)
                    if execution_adoption:
                        with repo.locked():
                            state = scrub_state(store)
                            execution = _adopt_execution(home, request, binding, state, repo,
                                expected_digest=expected_request_sha256)
                        observe(execution_record=str(execution),
                            original_request_sha256=worker._digest(home/'request.json'))
                    else:
                        state = scrub_state(store)
                    if request['before_intents'] is None:
                        request['before_intents'] = sorted(state['intents'])
                        # Existing unresolved checks must also be recovered. Their
                        # exact native checker binding is enforced by recover().
                        request['pending_at_start'] = sorted(state['pending'])
                        save_request()
                    # No scrub admission/recovery may precede this durable fence.
                    observe(native_admission='possible')
                    native_may_have_started = True
                    admitted = set(state['intents']) - set(request['before_intents'])
                    admitted.update(request.get('pending_at_start', []))
                    pending = sorted(admitted & state['pending'].keys())
                    terminal = None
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
                        if not result['completed_batches_this_step']:
                            observation['native_admission'] = 'not-started'
                        if not result['completed_batches_this_step'] and (result['population_bytes'] or not result['enrollment_complete']):
                            terminal = dict(state='deferred', coverage=result, remaining_intents=[],
                                    reason='no batch fits this opportunity; coverage remains pending, increase explicit byte/time budgets if persistent')
                        remaining = []
                    # A later pressure/settlement refusal does not undo an
                    # independently completed native result.
                    observation.update(coverage=result, remaining_intents=remaining)
                    pressure.check(force=True)
                    if terminal is None:
                        terminal = dict(state='paused' if remaining else 'complete', coverage=result,
                            remaining_intents=remaining, time_bound_basis='cooperative deadline; native sampling up to one second and settlement up to four seconds; metadata work separately bounded')
                    observe()

            # Settlement is part of success. Never publish a terminal receipt
            # while observer exit can still reject this attempt.
            observe(**terminal)
            return dict(observation)
        except BaseException as error:
            if not native_may_have_started:
                # A failed fence write never entered scrub. This attempt can
                # prove absence even if atomic replacement preceded its error.
                observation['native_admission'] = 'not-started'
            state = ('cancelled' if isinstance(error, SnapshotCancelled) else
                'refused' if isinstance(error, SnapshotResourceRefusal) else
                'failed' if isinstance(error, Exception) else 'interrupted')
            notices = []
            if not pointer_owned:
                notices.append('scheduled integrity pointer unavailable; existing pointer preserved: '
                    + type(error).__name__ + ': ' + str(error))
            try:
                observe(state=state, error={'type': type(error).__name__, 'message': str(error)})
            except Exception as reporting_error:
                notices.append('scheduled integrity failure publication incomplete: ' + str(reporting_error))
            for note in notices:
                error.add_note(note)
                # Operator.main reports str(error), so notes alone are not an
                # operator-visible signal of an unavailable status publication.
                try:
                    print(note, file=sys.stderr)
                except OSError as stderr_error:
                    error.add_note('publication warning unavailable: ' + str(stderr_error))
            raise
