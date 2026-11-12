"""Integrity recovery boundaries; inert backend, real lease, no native dispatch."""
from contextlib import contextmanager
import hashlib
import json
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace

import pytest

from lattice import backup_allocation, backup_integrity as integrity, backup_operator as operator
from lattice import backup_pressure, snapshot_index
from lattice.repository_operation import operation
from lattice.snapshot_index import SnapshotCancelled, SnapshotResourceRefusal
from lattice.snapshot_repository import atomic, document


@pytest.fixture
def fixture(tmp_path, monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail('native dispatch forbidden in preflight status regression')
    monkeypatch.setattr(subprocess, 'Popen', forbidden)
    monkeypatch.setattr(integrity, 'Repository', forbidden)
    for name in ('source', 'repo', 'kit', 'native'):
        (tmp_path/name).mkdir()
    # These bytes are inert binding inputs, never an executable/native repository.
    binary = b'inert recovery binary for read-only binding'
    (tmp_path/'kit/restic').write_bytes(binary)
    atomic(tmp_path/'kit/recovery.json', {'repository_id': 'a'*64,
        'binary_sha256': hashlib.sha256(binary).hexdigest()})
    (tmp_path/'repo/retained-native-state').write_bytes(b'completed and pending native units: unchanged')
    setting = {'contract_version': 'BackupOperator/1.0', 'source': str(tmp_path/'source'),
        'control_root': str(tmp_path/'jobs'), 'reason': 'synthetic-integrity-preflight',
        'worker_limits': {'wall_seconds': 25, 'poll_seconds': 0.05, 'terminate_seconds': 0.1},
        'capture_limits': {'deadline_seconds': 25, 'min_free_bytes': 0, 'checkpoint_files': 1},
        'volume_reservation_required': True, 'max_age_seconds': 3600,
        'backend': {'kind': 'restic-online-v1', 'repository': str(tmp_path/'repo'),
            'kit': str(tmp_path/'kit'), 'control': str(tmp_path/'native'), 'limits': {'min_free_bytes': 1024}},
        'integrity': {'max_bytes': 8, 'max_seconds': 60, 'max_enroll_batches': 1,
            'catalog_bytes': 1024*1024, 'metadata_records': 16, 'reservation_bytes': 2*1024*1024}}
    path = tmp_path/'operator.json'
    path.write_text(json.dumps(setting))
    with (tmp_path/'reservation').open('a+b') as stream:
        import fcntl
        fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield path, setting, stream.fileno()


def files(root):
    return {str(p.relative_to(root)): p.read_bytes() for p in root.rglob('*') if p.is_file()}


def predecessor(setting, state):
    control = Path(setting['backend']['control'])
    home = control/'integrity-predecessor'
    home.mkdir()
    backend = integrity.bind(setting['backend'], Path(setting['source']), select_baseline=False)
    backend.pop('baseline')
    binding = {'configuration': setting, 'backend': backend, 'code': integrity.worker._code(),
        'python': {'executable': sys.executable, 'version': sys.version}}
    atomic(home/'binding.json', binding)
    atomic(home/'request.json', {'contract_version': 'ScheduledIntegrityRequest/1.0',
        'binding': binding, 'started_epoch': 1, 'before_intents': ['completed-intent'],
        'pending_at_start': ['pending-intent']})
    previous = {'state': state, 'attempt_id': 'predecessor-attempt', 'invocation': home.name,
        'observed_epoch': 1, 'started_epoch': 1, 'resumed': False,
        'coverage': {'oldest_verified_epoch': 1, 'checked_bytes': 16}}
    atomic(home/'status.json', previous)
    atomic(control/'scheduled-integrity.json', previous)
    return home, previous




def observer(monkeypatch, setting, *, entry=None, exit=None):
    @contextmanager
    def scope(*args, **kwargs):
        if entry:
            entry(kwargs)
        yield
        if exit:
            exit()
    monkeypatch.setattr(backup_allocation, 'observed_operation', scope)
    monkeypatch.setattr(backup_pressure, 'PhasePressure', lambda *a, **k: SimpleNamespace(
        observation={'basis': 'synthetic lifecycle; no allocation claim'}, check=lambda **k: False))


def synthetic(monkeypatch, setting, *, state=None, step=None, recover=None, status=None):
    class SyntheticRepository:
        def __init__(self, *args, **kwargs):
            pass
        def operation(self, lease):
            return operation(setting['backend']['repository'], borrow=lease)
    monkeypatch.setattr(integrity, 'Repository', SyntheticRepository)
    monkeypatch.setattr(integrity, 'Checkpoints', lambda *a, **k: SimpleNamespace(close=lambda: None))
    monkeypatch.setattr(integrity, 'scrub_state', lambda *a: state or {'intents': {}, 'pending': {}})
    def forbidden(*a, **k):
        pytest.fail('completed native work must not be replayed')
    empty = {'completed_batches_this_step': 0, 'population_bytes': 0, 'enrollment_complete': True}
    monkeypatch.setattr(integrity, 'Scrubber', lambda *a: SimpleNamespace(
        step=step or (lambda **k: empty), recover=recover or forbidden,
        status=status or (lambda: empty), retire_resolved=lambda *a: None, enroll=lambda **k: None))
    monkeypatch.setattr(integrity, 'health', lambda *a: None)


def refuse(kwargs):
    raise SnapshotResourceRefusal('planted pre-native refusal')


def test_current_attempt_is_published_before_preflight_and_cancel_targets_it(fixture, monkeypatch):
    _, setting, fd = fixture
    home, old = predecessor(setting, 'complete')
    prior = files(home)
    def entry(kwargs):
        current = integrity.status(setting)
        assert current['state'] == 'running'
        assert current['attempt_id'] != old['attempt_id']
        assert current['repository_ownership_held']
        assert integrity.cancel(setting)['state'] == 'cancel-requested'
        assert document(Path(setting['backend']['control'])/'scheduled-integrity-cancel.json')['attempt_id'] == current['attempt_id']
        kwargs['resources'].poll(force=True)
        pytest.fail('current cancellation was ignored')
    observer(monkeypatch, setting, entry=entry)
    with pytest.raises(SnapshotCancelled):
        integrity.run(setting, lease_fds=(fd,))
    assert integrity.status(setting)['state'] == 'cancelled'
    assert files(home) == prior


@pytest.mark.parametrize('boundary', ['kit', 'code', 'resources', 'capture-limits'])
def test_early_failures_replace_prior_success_through_operator(fixture, monkeypatch, capsys, boundary):
    path, setting, fd = fixture
    home, old = predecessor(setting, 'complete')
    prior = files(home)
    if boundary == 'kit':
        (Path(setting['backend']['kit'])/'restic').write_bytes(b'changed inert binary')
    elif boundary == 'code':
        def failed():
            raise OSError('planted code identity read failure')
        monkeypatch.setattr(integrity.worker, '_code', failed)
    elif boundary == 'resources':
        def failed(**kwargs):
            raise OSError('planted resource assembly failure')
        monkeypatch.setattr(snapshot_index, 'JobResources', failed)
    else:
        def failed(**kwargs):
            raise OSError('planted capture limits failure')
        monkeypatch.setattr(integrity.worker, 'CaptureLimits', failed)
    assert operator.main(['integrity', '--config', str(path), '--lease-fd', str(fd)]) == 1
    output = json.loads(capsys.readouterr().out)
    result = integrity.status(setting)
    assert result['state'] == 'failed'
    assert result['attempt_id'] != old['attempt_id']
    assert result['error'] == {'type': output['cause'], 'message': output['message']}
    assert result['coverage'] == old['coverage']
    assert result['phase_pressure'] is None
    assert 'no pressure observation' in result['phase_pressure_basis']
    assert files(home) == prior


@pytest.mark.parametrize('change', ['config', 'code'])
def test_pre_native_refusal_allows_corrected_binding(fixture, monkeypatch, change):
    _, setting, fd = fixture
    home, _ = predecessor(setting, 'complete')
    prior = files(home)
    observer(monkeypatch, setting, entry=refuse)
    with pytest.raises(SnapshotResourceRefusal):
        integrity.run(setting, lease_fds=(fd,))
    first = integrity.status(setting)
    if change == 'config':
        setting['integrity']['max_seconds'] = 120
    else:
        original = integrity.worker._code()
        monkeypatch.setattr(integrity.worker, '_code', lambda: {**original, 'new-code': 'b'*64})
    reached = []
    def entry(kwargs):
        reached.append(kwargs['execution'])
        refuse(kwargs)
    observer(monkeypatch, setting, entry=entry)
    with pytest.raises(SnapshotResourceRefusal):
        integrity.run(setting, lease_fds=(fd,))
    second = integrity.status(setting)
    assert reached == [second['invocation']]
    assert second['invocation'] != first['invocation']
    assert not second['resumed']
    assert files(home) == prior


@pytest.mark.parametrize('which', ['binding', 'request', 'baseline'])
@pytest.mark.parametrize('after_replace', [False, True])
def test_partial_request_write_never_strands_proven_pre_native_retry(fixture, monkeypatch, which, after_replace):
    _, setting, fd = fixture
    home, _ = predecessor(setting, 'complete')
    prior = files(home)
    observer(monkeypatch, setting)
    if which == 'baseline':
        synthetic(monkeypatch, setting, step=lambda **k: pytest.fail('failed baseline reached scrub admission'))
    injected = OSError('planted partial '+which+' write')
    original = integrity.atomic
    def broken(path, value):
        target = (Path(path).name == 'binding.json' if which == 'binding' else
            Path(path).name == 'request.json' and (value['before_intents'] is not None) == (which == 'baseline'))
        if target:
            if after_replace:
                original(path, value)
            raise injected
        original(path, value)
    monkeypatch.setattr(integrity, 'atomic', broken)
    with pytest.raises(OSError) as caught:
        integrity.run(setting, lease_fds=(fd,))
    assert caught.value is injected
    failed = integrity.status(setting)
    assert failed['state'] == 'failed' and failed['native_admission'] == 'not-started'
    monkeypatch.setattr(integrity, 'atomic', original)
    observer(monkeypatch, setting, entry=refuse)
    with pytest.raises(SnapshotResourceRefusal):
        integrity.run(setting, lease_fds=(fd,))
    second = integrity.status(setting)
    assert second['invocation'] == failed['invocation'], 'unchanged inputs lost retained observer progress'
    assert second['state'] == 'refused' and not second['resumed']
    assert files(home) == prior


@pytest.mark.parametrize('marker', [None, 'possible'])
@pytest.mark.parametrize('damage', ['missing', 'unreadable', 'corrupt', 'malformed', 'binding-mismatch'])
def test_ambiguous_accepted_request_never_silently_starts_over(fixture, monkeypatch, marker, damage):
    _, setting, fd = fixture
    home, previous = predecessor(setting, 'failed')
    if marker:
        previous['native_admission'] = marker
        atomic(Path(setting['backend']['control'])/'scheduled-integrity.json', previous)
    prior = files(home)
    native_before = files(Path(setting['backend']['repository']))
    original = integrity.document
    def broken(path):
        if Path(path) == home/'request.json':
            if damage == 'missing':
                raise FileNotFoundError('planted missing accepted request')
            if damage == 'unreadable':
                raise PermissionError('planted unreadable accepted request')
            if damage == 'corrupt':
                raise ValueError('planted corrupt accepted request')
            value = original(path)
            if damage == 'malformed':
                value['before_intents'] = 'not a native intent baseline'
            else:
                value['binding'] = {'different': True}
            return value
        return original(path)
    monkeypatch.setattr(integrity, 'document', broken)
    observer(monkeypatch, setting, entry=lambda k: pytest.fail('ambiguous accepted work reached observer'))
    for _ in range(2):
        setting['integrity']['max_seconds'] += 1
        with pytest.raises((OSError, ValueError)):
            integrity.run(setting, lease_fds=(fd,))
        current = integrity.status(setting)
        assert current['state'] == 'failed' and current['invocation'] == home.name
        assert current['attempt_id'] != previous['attempt_id']
        assert current['coverage'] == previous['coverage']
        assert (home/'request.json').read_bytes() == prior['request.json']
        assert (home/'binding.json').read_bytes() == prior['binding.json']
    assert files(Path(setting['backend']['repository'])) == native_before


@pytest.mark.parametrize('raw', [b'not json', b'null', b'[]', b'{}', b'{"state":"failed"}',
    b'{"invocation":"integrity-predecessor","state":"unexpected"}'])
def test_malformed_pointer_bytes_preserved_with_attempt_failure(fixture, monkeypatch, capsys, raw):
    _, setting, fd = fixture
    control = Path(setting['backend']['control'])
    pointer = control/'scheduled-integrity.json'
    pointer.write_bytes(raw)
    observer(monkeypatch, setting, entry=lambda k: pytest.fail('unknown state started over'))
    for _ in range(2):
        with pytest.raises((OSError, ValueError)) as caught:
            integrity.run(setting, lease_fds=(fd,))
        assert pointer.read_bytes() == raw
        assert str(caught.value) in capsys.readouterr().err
    failures = list(control.glob('scheduled-integrity-failure-*.json'))
    assert len(failures) == 2
    assert len({document(path)['attempt_id'] for path in failures}) == 2
    for path in failures:
        current = document(path)
        assert current['state'] == 'failed' and current['invocation'] is None
        assert current['error']['message']


@pytest.mark.parametrize('side_unwritable', [False, True])
def test_transient_pointer_read_failure_preserves_original_resume(fixture, monkeypatch, capsys, side_unwritable):
    _, setting, fd = fixture
    home, previous = predecessor(setting, 'failed')
    control = Path(setting['backend']['control'])
    pointer = control/'scheduled-integrity.json'
    previous['native_admission'] = 'possible'
    atomic(pointer, previous)
    pointer_before, home_before = pointer.read_bytes(), files(home)
    native_before = files(Path(setting['backend']['repository']))
    primary = PermissionError('planted transient pointer read failure')
    original_read, original_write = integrity.document, integrity.atomic
    def unreadable(path):
        if Path(path) == pointer:
            raise primary
        return original_read(path)
    def write(path, value):
        if Path(path).name.startswith('scheduled-integrity-failure-') and side_unwritable:
            raise OSError('planted unavailable attempt record')
        original_write(path, value)
    monkeypatch.setattr(integrity, 'document', unreadable)
    monkeypatch.setattr(integrity, 'atomic', write)
    observer(monkeypatch, setting, entry=lambda k: pytest.fail('unreadable pointer reached observer'))
    with pytest.raises(PermissionError) as caught:
        integrity.run(setting, lease_fds=(fd,))
    assert caught.value is primary
    assert pointer.read_bytes() == pointer_before
    assert files(home) == home_before
    assert files(Path(setting['backend']['repository'])) == native_before
    stderr = capsys.readouterr().err
    assert str(primary) in stderr and 'existing pointer preserved' in stderr
    failures = list(control.glob('scheduled-integrity-failure-*.json'))
    if side_unwritable:
        assert not failures
        assert 'publication incomplete' in stderr and 'unavailable attempt record' in stderr
    else:
        assert len(failures) == 1
        failure = document(failures[0])
        assert failure['error'] == {'type': 'PermissionError', 'message': str(primary)}
        assert failure['attempt_id'] != previous['attempt_id']
    monkeypatch.setattr(integrity, 'document', original_read)
    monkeypatch.setattr(integrity, 'atomic', original_write)
    observer(monkeypatch, setting)
    calls = []
    def recover(check, **kwargs):
        calls.append(check)
        return previous['coverage']
    synthetic(monkeypatch, setting, state={'intents': {'completed-intent': {},
        'pending-intent': {'check_id': 'pending-check'}},
        'pending': {'pending-intent': {'check_id': 'pending-check'}}}, recover=recover,
        step=lambda **k: pytest.fail('retry started a new native unit'))
    result = integrity.run(setting, lease_fds=(fd,))
    assert result['state'] == 'complete' and result['resumed']
    assert result['invocation'] == home.name and calls == ['pending-check']
    assert result['coverage'] == previous['coverage']
    for name in ('binding.json', 'request.json'):
        assert (home/name).read_bytes() == home_before[name]
    assert files(Path(setting['backend']['repository'])) == native_before


@pytest.mark.parametrize('boundary', ['request-interruption', 'binding-readfailure'])
def test_legacy_unclassified_failure_then_successful_classification(fixture, monkeypatch, boundary):
    _, setting, fd = fixture
    home, previous = predecessor(setting, 'refused')
    control = Path(setting['backend']['control'])
    request = document(home/'request.json')
    request['before_intents'] = None
    request.pop('pending_at_start')
    atomic(home/'request.json', request)
    before = (home/'request.json').read_bytes()
    native_before = files(Path(setting['backend']['repository']))
    original = integrity.document
    error = (KeyboardInterrupt('planted legacy classification interruption') if boundary == 'request-interruption'
        else PermissionError('planted legacy binding read failure'))
    target = home/('request.json' if boundary == 'request-interruption' else 'binding.json')
    def failed(path):
        if Path(path) == target:
            # The early running observation must already preserve legacy identity.
            running = document(control/'scheduled-integrity.json')
            assert running['state'] == 'running' and running['invocation'] == home.name
            assert 'native_admission' not in running
            raise error
        return original(path)
    monkeypatch.setattr(integrity, 'document', failed)
    observer(monkeypatch, setting, entry=lambda k: pytest.fail('unclassified legacy reached observer'))
    with pytest.raises(type(error)) as caught:
        integrity.run(setting, lease_fds=(fd,))
    assert caught.value is error
    current = document(control/'scheduled-integrity.json')
    assert current['state'] == ('interrupted' if isinstance(error, KeyboardInterrupt) else 'failed')
    assert current['invocation'] == home.name and 'native_admission' not in current
    assert 'native_admission' not in document(home/'status.json')
    assert (home/'request.json').read_bytes() == before
    monkeypatch.setattr(integrity, 'document', original)
    observer(monkeypatch, setting)
    synthetic(monkeypatch, setting)
    result = integrity.run(setting, lease_fds=(fd,))
    assert result['state'] == 'complete' and not result['resumed']
    assert result['invocation'] == home.name and result['native_admission'] == 'not-started'
    assert document(home/'request.json')['before_intents'] == []
    assert files(Path(setting['backend']['repository'])) == native_before


@pytest.mark.parametrize('change', ['config', 'code'])
def test_accepted_request_binding_remains_exact_and_failure_is_current(fixture, monkeypatch, change):
    _, setting, fd = fixture
    home, previous = predecessor(setting, 'failed')
    prior = files(home)
    observer(monkeypatch, setting, entry=lambda k: pytest.fail('changed accepted binding reached observer'))
    if change == 'config':
        setting['integrity']['max_seconds'] += 1
    else:
        old = integrity.worker._code()
        monkeypatch.setattr(integrity.worker, '_code', lambda: {**old, 'new-code': 'b'*64})
    with pytest.raises(OSError, match='binding changed'):
        integrity.run(setting, lease_fds=(fd,))
    result = integrity.status(setting)
    assert result['state'] == 'failed' and result['attempt_id'] != previous['attempt_id']
    assert result['invocation'] == home.name
    assert (home/'request.json').read_bytes() == prior['request.json']
    assert (home/'binding.json').read_bytes() == prior['binding.json']
    assert document(home/('failure-'+result['attempt_id']+'.json'))['error'] == result['error']


@pytest.mark.parametrize('failure_path', ['status.json', 'pointer', 'failure-history', 'all'])
def test_reporting_failure_preserves_primary_and_attempts_independent_pointer(fixture, monkeypatch, capsys, failure_path):
    _, setting, fd = fixture
    predecessor(setting, 'complete')
    observer(monkeypatch, setting)
    primary = SnapshotResourceRefusal('primary resource refusal')
    def check(**kwargs):
        raise primary
    monkeypatch.setattr(backup_pressure, 'PhasePressure', lambda *a, **k: SimpleNamespace(
        observation={'basis': 'synthetic'}, check=check))
    original = integrity.atomic
    attempted = []
    def broken(path, value):
        path = Path(path)
        if value.get('state') == 'refused':
            attempted.append(path.name)
            if (failure_path == 'all' or path.name == failure_path or
                    failure_path == 'pointer' and path.name == 'scheduled-integrity.json' or
                    failure_path == 'failure-history' and path.name.startswith('failure-')):
                raise OSError('secondary publication failure: '+path.name)
        original(path, value)
    monkeypatch.setattr(integrity, 'atomic', broken)
    with pytest.raises(SnapshotResourceRefusal) as caught:
        integrity.run(setting, lease_fds=(fd,))
    assert caught.value is primary
    assert any('publication incomplete' in note for note in primary.__notes__)
    assert 'secondary publication failure' in capsys.readouterr().err
    assert 'scheduled-integrity.json' in attempted and 'status.json' in attempted
    result = integrity.status(setting)
    if failure_path not in {'pointer', 'all'}:
        assert result['state'] == 'refused'
        assert result['error']['message'] == str(primary)
    else:
        assert result['state'] == 'interrupted', 'publication failure must not invent completion'


@pytest.mark.parametrize('outcome', ['complete', 'deferred'])
@pytest.mark.parametrize('exit_failure', [False, True])
def test_terminal_publication_waits_for_exit_and_keeps_independent_coverage(fixture, monkeypatch, outcome, exit_failure):
    _, setting, fd = fixture
    home, old = predecessor(setting, 'complete')
    prior = files(home)
    terminal = {'completed_batches_this_step': 0, 'population_bytes': 8 if outcome == 'deferred' else 0,
        'enrollment_complete': True, 'checked_bytes': 16}
    synthetic(monkeypatch, setting, step=lambda **k: terminal)
    events = []
    def exit():
        current = integrity.status(setting)
        assert current['state'] == 'running', 'terminal status was published before settlement'
        assert current['coverage'] == terminal
        events.append('settled')
        if exit_failure:
            raise OSError('planted settlement failure')
    observer(monkeypatch, setting, exit=exit)
    if exit_failure:
        with pytest.raises(OSError, match='settlement failure'):
            integrity.run(setting, lease_fds=(fd,))
    else:
        assert integrity.run(setting, lease_fds=(fd,))['state'] == outcome
    assert events == ['settled']
    result = integrity.status(setting)
    assert result['state'] == ('failed' if exit_failure else outcome)
    assert result['coverage'] == terminal
    assert files(home) == prior
    if outcome == 'deferred':
        setting['integrity']['max_seconds'] += 1
        observer(monkeypatch, setting, entry=refuse)
        with pytest.raises(SnapshotResourceRefusal):
            integrity.run(setting, lease_fds=(fd,))
        assert integrity.status(setting)['invocation'] != result['invocation']


@pytest.mark.parametrize('after_replace', [False, True])
def test_admission_publication_failure_prevents_scrub_entry(fixture, monkeypatch, after_replace):
    _, setting, fd = fixture
    predecessor(setting, 'complete')
    observer(monkeypatch, setting)
    synthetic(monkeypatch, setting, step=lambda **k: pytest.fail('failed durable gate admitted native work'))
    original = integrity.atomic
    def broken(path, value):
        if Path(path).name == 'scheduled-integrity.json' and value.get('native_admission') == 'possible' and value['state'] == 'running':
            if after_replace:
                original(path, value)
            raise OSError('planted admission fence publication failure')
        original(path, value)
    monkeypatch.setattr(integrity, 'atomic', broken)
    with pytest.raises(OSError, match='admission fence'):
        integrity.run(setting, lease_fds=(fd,))
    assert integrity.status(setting)['native_admission'] == 'not-started'
    monkeypatch.setattr(integrity, 'atomic', original)
    setting['integrity']['max_seconds'] += 1
    observer(monkeypatch, setting, entry=refuse)
    with pytest.raises(SnapshotResourceRefusal):
        integrity.run(setting, lease_fds=(fd,))


def test_accepted_pending_resumes_without_replaying_completed_unit_or_request(fixture, monkeypatch):
    _, setting, fd = fixture
    home, previous = predecessor(setting, 'failed')
    request_before = (home/'request.json').read_bytes()
    (home/'completed-receipt.json').write_bytes(b'independent completed native resolution')
    receipt_before = (home/'completed-receipt.json').read_bytes()
    control = Path(setting['backend']['control'])
    calls = []
    state = {'intents': {'completed-intent': {}, 'completed-new-intent': {},
        'pending-intent': {'check_id': 'pending-check'}},
        'pending': {'pending-intent': {'check_id': 'pending-check'}}}
    coverage = {'checked_bytes': 16, 'oldest_verified_epoch': 1}
    def recover(check, **kwargs):
        assert check == 'pending-check'
        assert document(control/'scheduled-integrity.json')['native_admission'] == 'possible'
        assert document(home/'request.json')['before_intents'] == ['completed-intent']
        calls.append(check)
        return coverage
    observer(monkeypatch, setting)
    synthetic(monkeypatch, setting, state=state, recover=recover,
        step=lambda **k: pytest.fail('resume launched a new check'), status=lambda: coverage)
    result = integrity.run(setting, lease_fds=(fd,))
    assert result['state'] == 'complete' and result['resumed']
    assert calls == ['pending-check']
    # Acknowledgement loss retains the same original request and completed result.
    result['state'] = 'running'
    atomic(control/'scheduled-integrity.json', result)
    state['pending'] = {}
    assert integrity.run(setting, lease_fds=(fd,))['state'] == 'complete'
    assert calls == ['pending-check']
    assert (home/'request.json').read_bytes() == request_before
    assert (home/'completed-receipt.json').read_bytes() == receipt_before


@pytest.mark.parametrize('interruption', [KeyboardInterrupt, SystemExit])
def test_preflight_process_interruption_is_current_and_not_previous_success(fixture, monkeypatch, interruption):
    _, setting, fd = fixture
    _, previous = predecessor(setting, 'complete')
    def entry(kwargs):
        assert integrity.status(setting)['attempt_id'] != previous['attempt_id']
        raise interruption('planted interruption')
    observer(monkeypatch, setting, entry=entry)
    with pytest.raises(interruption):
        integrity.run(setting, lease_fds=(fd,))
    assert integrity.status(setting)['state'] == 'interrupted'


@pytest.mark.parametrize('changed', [False, True])
def test_readable_legacy_pre_native_request_can_recover_without_locking_config(fixture, monkeypatch, changed):
    _, setting, fd = fixture
    home, previous = predecessor(setting, 'refused')
    request = document(home/'request.json')
    request['before_intents'] = None
    request.pop('pending_at_start')
    atomic(home/'request.json', request)
    before = (home/'request.json').read_bytes()
    if changed:
        setting['integrity']['max_seconds'] += 1
    observer(monkeypatch, setting, entry=refuse)
    with pytest.raises(SnapshotResourceRefusal):
        integrity.run(setting, lease_fds=(fd,))
    result = integrity.status(setting)
    assert result['state'] == 'refused' and result['native_admission'] == 'not-started'
    assert (result['invocation'] != home.name) is changed
    assert (home/'request.json').read_bytes() == before


@pytest.mark.parametrize('marker', [None, 'possible', 'unknown', 'invalid'])
def test_damaged_admission_state_cannot_reinterpret_lost_baseline_as_empty(fixture, monkeypatch, marker):
    _, setting, fd = fixture
    home, previous = predecessor(setting, 'failed')
    request = document(home/'request.json')
    request['before_intents'] = None
    atomic(home/'request.json', request)
    if marker is not None:
        previous['native_admission'] = marker
    atomic(Path(setting['backend']['control'])/'scheduled-integrity.json', previous)
    observer(monkeypatch, setting, entry=lambda k: pytest.fail('damaged admission state restarted'))
    with pytest.raises(OSError, match='damaged|admission'):
        integrity.run(setting, lease_fds=(fd,))
    assert integrity.status(setting)['invocation'] == home.name


def test_final_pressure_refusal_keeps_completed_independent_result(fixture, monkeypatch):
    _, setting, fd = fixture
    predecessor(setting, 'complete')
    observer(monkeypatch, setting)
    result = {'completed_batches_this_step': 1, 'population_bytes': 8,
        'enrollment_complete': True, 'checked_bytes': 8, 'oldest_verified_epoch': 2}
    synthetic(monkeypatch, setting, step=lambda **k: result)
    def check(*, force=False):
        if force:
            raise SnapshotResourceRefusal('planted final pressure refusal')
    monkeypatch.setattr(backup_pressure, 'PhasePressure', lambda *a, **k: SimpleNamespace(
        observation={'basis': 'synthetic result pressure'}, check=check))
    with pytest.raises(SnapshotResourceRefusal):
        integrity.run(setting, lease_fds=(fd,))
    current = integrity.status(setting)
    assert current['state'] == 'refused' and current['coverage'] == result
    assert current['native_admission'] == 'possible'


@pytest.mark.parametrize('descriptors', [(), (1,)])
def test_reservation_failure_is_published_before_any_preflight_work(fixture, monkeypatch, descriptors):
    _, setting, _ = fixture
    predecessor(setting, 'complete')
    observer(monkeypatch, setting, entry=lambda k: pytest.fail('reservation failure reached observer'))
    with pytest.raises(ValueError):
        integrity.run(setting, lease_fds=descriptors)
    assert integrity.status(setting)['state'] == 'failed'
    assert integrity.status(setting)['native_admission'] == 'not-started'


def test_unwritable_initial_pointer_prevents_native_and_reports_publication_limit(fixture, monkeypatch, capsys):
    path, setting, fd = fixture
    _, previous = predecessor(setting, 'complete')
    original = integrity.atomic
    def failed(path, value):
        if Path(path).name == 'scheduled-integrity.json':
            raise OSError('planted unwritable status storage')
        return original(path, value)
    monkeypatch.setattr(integrity, 'atomic', failed)
    observer(monkeypatch, setting, entry=lambda k: pytest.fail('unpublished attempt reached observer'))
    assert operator.main(['integrity', '--config', str(path), '--lease-fd', str(fd)]) == 1
    streams = capsys.readouterr()
    assert 'unwritable status storage' in json.loads(streams.out)['message']
    assert 'publication incomplete' in streams.err
    # No mechanism can publish through an unwritable control. The exception and
    # stderr explicitly expose that limit; no native work was allowed to start.
    current = integrity.status(setting)
    assert current['state'] == 'complete' and current['attempt_id'] == previous['attempt_id']
