"""Current preflight failure is visible without native work or binding loss."""
from contextlib import contextmanager
import hashlib
import json
from pathlib import Path
import subprocess
import sys

import pytest

from lattice import backup_allocation, backup_integrity as integrity, backup_operator as operator
from lattice import backup_pressure
from lattice.repository_operation import operation
from lattice.snapshot_index import SnapshotCancelled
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


@pytest.mark.parametrize('previous_state', ['complete', 'failed'])
@pytest.mark.parametrize('failure', ['deadline', 'observer', 'pressure', 'cancel'])
def test_operator_preflight_records_current_attempt_and_preserves_binding(fixture, monkeypatch, capsys, previous_state, failure):
    path, setting, fd = fixture
    if failure == 'deadline':
        setting['integrity']['max_seconds'] = 0.000001
        path.write_text(json.dumps(setting))
    home, previous = predecessor(setting, previous_state)
    prior_files = files(home)
    repo = Path(setting['backend']['repository'])
    native_before = files(repo)
    events = []
    @contextmanager
    def observer(*args, **kwargs):
        events.append('observer')
        if failure == 'observer':
            raise OSError('planted observer unavailable')
        if failure == 'cancel':
            raise SnapshotCancelled('planted preflight cancellation')
        yield
    if failure != 'deadline':
        monkeypatch.setattr(backup_allocation, 'observed_operation', observer)
    if failure == 'pressure':
        def pressure(*args, **kwargs):
            raise OSError('planted pressure unavailable')
        monkeypatch.setattr(backup_pressure, 'PhasePressure', pressure)
    argv = ['integrity', '--config', str(path), '--lease-fd', str(fd)]
    assert operator.main(argv) == 1
    output = json.loads(capsys.readouterr().out)
    expected = 'refused' if failure == 'deadline' else 'cancelled' if failure == 'cancel' else 'failed'
    result = integrity.status(setting)
    assert result['state'] == expected
    assert result['attempt_id'] != previous['attempt_id']
    assert result['error']['type'] == output['cause']
    assert result['error']['message'] == output['message']
    assert result['coverage'] == previous['coverage']
    assert result['observed_epoch'] > previous['observed_epoch']
    assert result['phase_pressure'] is None
    assert result['resumed'] is (previous_state == 'failed')
    assert not result['repository_ownership_held']
    current = Path(setting['backend']['control'])/result['invocation']
    request_bytes = binding_bytes = None
    if previous_state == 'complete':
        assert current != home
        assert files(home) == prior_files, 'earlier success history was overwritten'
        assert result['native_admission'] == 'not-started'
        assert not current.exists(), 'preflight refusal should require only pointer publication'
    else:
        assert current == home
        request_bytes = (current/'request.json').read_bytes()
        binding_bytes = (current/'binding.json').read_bytes()
        assert request_bytes == prior_files['request.json']
        assert binding_bytes == prior_files['binding.json']
    assert files(repo) == native_before
    # Status through the same configured entrypoint must show the new attempt.
    assert operator.main(['integrity-status', '--config', str(path)]) == 0
    assert json.loads(capsys.readouterr().out)['state'] == expected
    # Only possible admitted work stays exactly bound. A proven pre-native
    # refusal can reach preflight with corrected inputs and a new invocation.
    setting['integrity']['max_bytes'] = 9
    path.write_text(json.dumps(setting))
    @contextmanager
    def changed_observer(*args, **kwargs):
        if previous_state == 'failed':
            pytest.fail('changed accepted binding reached observer/native work')
        raise OSError('corrected pre-native binding reached observer')
        yield
    monkeypatch.setattr(backup_allocation, 'observed_operation', changed_observer)
    assert operator.main(argv) == 1
    output = json.loads(capsys.readouterr().out)
    assert output['cause'] == 'OSError'
    changed = integrity.status(setting)
    assert changed['state'] == 'failed'
    if previous_state == 'failed':
        assert 'binding changed' in output['message']
        assert changed['invocation'] == result['invocation']
        assert (current/'request.json').read_bytes() == request_bytes
        assert (current/'binding.json').read_bytes() == binding_bytes
    else:
        assert output['message'] == 'corrected pre-native binding reached observer'
        assert changed['invocation'] != result['invocation']
        assert files(home) == prior_files
    assert files(repo) == native_before


def test_repository_contention_preserves_current_owner_status(fixture):
    _, setting, fd = fixture
    _, _ = predecessor(setting, 'complete')
    pointer = Path(setting['backend']['control'])/'scheduled-integrity.json'
    before = pointer.read_bytes()
    with operation(setting['backend']['repository']):
        with pytest.raises(BlockingIOError):
            integrity.run(setting, lease_fds=(fd,))
    assert pointer.read_bytes() == before


@pytest.mark.parametrize('outcome', ['complete', 'deferred', 'observer-exit'])
def test_observer_lifecycle_preserves_success_deferral_and_exit_failure(fixture, monkeypatch, capsys, outcome):
    from types import SimpleNamespace
    path, setting, fd = fixture
    home, previous = predecessor(setting, 'complete')
    prior_files = files(home)
    events = []
    @contextmanager
    def observer(*args, **kwargs):
        events.append('enter')
        yield
        events.append('exit')
        if outcome == 'observer-exit':
            raise OSError('planted observer settlement failure')
    monkeypatch.setattr(backup_allocation, 'observed_operation', observer)
    # Allocation accounting is outside this lifecycle check. Shared-volume
    # pressure from unrelated writers must not decide the synthetic outcome.
    monkeypatch.setattr(backup_pressure, 'PhasePressure', lambda *a, **k: SimpleNamespace(
        observation={'basis': 'synthetic lifecycle only; no allocation claim'}, check=lambda **k: False))
    class SyntheticRepository:
        def __init__(self, *args, **kwargs):
            events.append('synthetic-repository')
        def operation(self, lease):
            return operation(setting['backend']['repository'], borrow=lease)
    monkeypatch.setattr(integrity, 'Repository', SyntheticRepository)
    monkeypatch.setattr(integrity, 'Checkpoints', lambda *a, **k: SimpleNamespace(close=lambda: None))
    monkeypatch.setattr(integrity, 'scrub_state', lambda *a: {'intents': {}, 'pending': {}})
    def step(**kwargs):
        events.append('synthetic-unit')
        return {'completed_batches_this_step': 0, 'population_bytes': 8 if outcome == 'deferred' else 0,
                'enrollment_complete': True}
    monkeypatch.setattr(integrity, 'Scrubber', lambda *a: SimpleNamespace(step=step))
    assert operator.main(['integrity', '--config', str(path), '--lease-fd', str(fd)]) == (
        1 if outcome == 'observer-exit' else 75 if outcome == 'deferred' else 0)
    result = integrity.status(setting)
    assert result['state'] == ('failed' if outcome == 'observer-exit' else outcome)
    assert events == ['enter', 'synthetic-repository', 'synthetic-unit', 'exit']
    assert result['coverage']['population_bytes'] == (8 if outcome == 'deferred' else 0)
    assert files(home) == prior_files
    if outcome == 'observer-exit':
        assert result['error']['message'] == 'planted observer settlement failure'
