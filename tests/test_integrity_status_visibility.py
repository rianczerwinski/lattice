"""Ordinary status exposes unowned-pointer failures without adopting work.

All native dispatch is forbidden by the shared inert recovery fixture. The
retained pointer and planted error are independent oracles for status identity.
"""
import json
from pathlib import Path

import pytest

from lattice import backup_integrity as integrity, backup_operator as operator
from lattice.snapshot_repository import atomic, document
from test_integrity_recovery import fixture, files, predecessor, observer, synthetic


@pytest.mark.parametrize('previous_state', ['complete', 'failed'])
@pytest.mark.parametrize('legacy', [False, True])
def test_transient_read_failure_is_latest_health_then_healthy_retry_supersedes(
        fixture, monkeypatch, capsys, previous_state, legacy):
    path, setting, fd = fixture
    home, previous = predecessor(setting, previous_state)
    control = Path(setting['backend']['control'])
    pointer = control/'scheduled-integrity.json'
    if not legacy:
        previous['native_admission'] = 'possible'
        atomic(pointer, previous)
    pointer_bytes, retained = pointer.read_bytes(), files(home)
    native_before = files(Path(setting['backend']['repository']))
    original = integrity.document
    primary = PermissionError('planted transient pointer read failure')
    reads = []
    def read(path):
        reads.append(Path(path))
        if Path(path) == pointer and reads.count(pointer) == 1:
            raise primary
        return original(path)
    monkeypatch.setattr(integrity, 'document', read)
    assert operator.main(['integrity', '--config', str(path), '--lease-fd', str(fd)]) == 1
    output = json.loads(capsys.readouterr().out)
    assert output['cause'] == 'PermissionError' and output['message'] == str(primary)
    assert pointer.read_bytes() == pointer_bytes and files(home) == retained
    reads.clear()
    monkeypatch.setattr(integrity, 'document', original)
    # Reading ordinary status has a fixed file set, regardless of retained history.
    with monkeypatch.context() as bounded:
        def no_scan(*args, **kwargs):
            pytest.fail('status must not scan per-attempt history')
        bounded.setattr(Path, 'glob', no_scan)
        bounded.setattr(Path, 'rglob', no_scan)
        assert operator.main(['integrity-status', '--config', str(path)]) == 0
    current = json.loads(capsys.readouterr().out)
    assert current['state'] == 'failed', 'prior complete/failed pointer hid latest read failure'
    assert current['attempt_id'] != previous['attempt_id'] and current['invocation'] is None
    assert current['error'] == {'type': 'PermissionError', 'message': str(primary)}
    assert current['accepted_work'] == previous
    assert current['accepted_work_pointer'] == str(pointer)
    assert ('native_admission' in current['accepted_work']) is (not legacy)
    assert not current['repository_ownership_held']
    latest = control/'scheduled-integrity-latest-failure.json'
    failure_bytes = latest.read_bytes()
    calls = []
    observer(monkeypatch, setting)
    def recover(check, **kwargs):
        calls.append(check)
        return previous['coverage']
    synthetic(monkeypatch, setting, state={'intents': {'completed-intent': {},
        'pending-intent': {'check_id': 'pending-check'}},
        'pending': {'pending-intent': {'check_id': 'pending-check'}}} if previous_state == 'failed' else None,
        recover=recover)
    healthy = integrity.run(setting, lease_fds=(fd,))
    assert healthy['state'] == 'complete'
    assert healthy['resumed'] is (previous_state == 'failed')
    assert calls == (['pending-check'] if previous_state == 'failed' else [])
    assert integrity.status(setting)['attempt_id'] == healthy['attempt_id']
    assert integrity.status(setting)['state'] == 'complete'
    assert 'accepted_work' not in integrity.status(setting)
    assert latest.read_bytes() == failure_bytes, 'supersession must not erase failure evidence'
    if previous_state == 'failed':
        assert healthy['invocation'] == previous['invocation']
    else:
        assert healthy['invocation'] != previous['invocation']
        assert files(home) == retained
    for name in ('binding.json', 'request.json'):
        assert (home/name).read_bytes() == retained[name]
    assert files(Path(setting['backend']['repository'])) == native_before


@pytest.mark.parametrize('raw', [b'not json', b'null', b'[]', b'{}', b'{"state":"failed"}',
    b'{"invocation":"integrity-predecessor","state":"unexpected"}', b'{"state":[]}', b'{"state":{}}'])
def test_malformed_pointer_failure_visible_without_changing_original(fixture, monkeypatch, capsys, raw):
    path, setting, fd = fixture
    pointer = Path(setting['backend']['control'])/'scheduled-integrity.json'
    pointer.write_bytes(raw)
    for _ in range(2):
        with pytest.raises((OSError, ValueError, TypeError)) as caught:
            integrity.run(setting, lease_fds=(fd,))
        assert pointer.read_bytes() == raw
        assert str(caught.value) in capsys.readouterr().err
        assert operator.main(['integrity-status', '--config', str(path)]) == 0
        latest = json.loads(capsys.readouterr().out)
        assert latest['state'] == 'failed' and latest['invocation'] is None
        assert latest['error']['message'] == str(caught.value)
        assert latest['accepted_work_pointer'] == str(pointer)
        assert latest['native_admission'] == 'unknown'
    assert len(list(pointer.parent.glob('scheduled-integrity-failure-*.json'))) == 2


def test_structurally_invalid_pointer_cannot_supersede_failure_by_timestamp(fixture, capsys):
    _, setting, fd = fixture
    pointer = Path(setting['backend']['control'])/'scheduled-integrity.json'
    invalid = {'state': 'complete', 'invocation': '../other-work', 'observed_epoch': 10**12,
        'coverage': None}
    atomic(pointer, invalid)
    before = pointer.read_bytes()
    with pytest.raises(OSError, match='accepted-work state unavailable'):
        integrity.run(setting, lease_fds=(fd,))
    current = integrity.status(setting)
    assert current['state'] == 'failed' and current['accepted_work'] == invalid
    assert pointer.read_bytes() == before


def test_status_reports_failure_while_pointer_still_unreadable(fixture, monkeypatch, capsys):
    _, setting, fd = fixture
    home, previous = predecessor(setting, 'complete')
    pointer = home.parent/'scheduled-integrity.json'
    original = integrity.document
    primary = PermissionError('planted persistent read failure')
    def read(path):
        if Path(path) == pointer:
            raise primary
        return original(path)
    monkeypatch.setattr(integrity, 'document', read)
    with pytest.raises(PermissionError) as caught:
        integrity.run(setting, lease_fds=(fd,))
    assert caught.value is primary
    current = integrity.status(setting)
    assert current['state'] == 'failed' and current['accepted_work'] is None
    assert current['accepted_work_error'] == {'type': 'PermissionError', 'message': str(primary)}
    assert current['accepted_work_pointer'] == str(pointer)
    assert document(pointer) == previous


@pytest.mark.parametrize('failed_publication', ['attempt', 'latest', 'both'])
def test_side_reporting_errors_preserve_primary_error(fixture, monkeypatch, capsys, failed_publication):
    _, setting, fd = fixture
    home, previous = predecessor(setting, 'complete')
    pointer = home.parent/'scheduled-integrity.json'
    before = pointer.read_bytes()
    original_read, original_write = integrity.document, integrity.atomic
    primary = PermissionError('planted primary pointer read failure')
    def read(path):
        if Path(path) == pointer:
            raise primary
        return original_read(path)
    writes = []
    def write(path, value):
        path = Path(path)
        writes.append(path.name)
        if (failed_publication in {'attempt', 'both'} and path.name.startswith('scheduled-integrity-failure-')
                or failed_publication in {'latest', 'both'} and path.name == 'scheduled-integrity-latest-failure.json'):
            raise OSError('planted side publication failure: ' + path.name)
        original_write(path, value)
    monkeypatch.setattr(integrity, 'document', read)
    monkeypatch.setattr(integrity, 'atomic', write)
    with pytest.raises(PermissionError) as caught:
        integrity.run(setting, lease_fds=(fd,))
    assert caught.value is primary
    assert len(writes) == 2 and writes[-1] == 'scheduled-integrity-latest-failure.json'
    stderr = capsys.readouterr().err
    assert str(primary) in stderr and 'publication incomplete' in stderr
    assert 'planted side publication failure' in stderr
    assert pointer.read_bytes() == before
    monkeypatch.setattr(integrity, 'document', original_read)
    if failed_publication == 'attempt':
        assert integrity.status(setting)['state'] == 'failed'
    else:
        # Both durable latest-health publication paths were not available. The
        # primary error and stderr remain authoritative; do not claim status proof.
        assert not (home.parent/'scheduled-integrity-latest-failure.json').exists()
        if failed_publication == 'latest':
            failures = list(home.parent.glob('scheduled-integrity-failure-*.json'))
            assert len(failures) == 1 and document(failures[0])['error']['message'] == str(primary)


def test_normal_disabled_not_started_and_legacy_status_unchanged(fixture):
    _, setting, _ = fixture
    assert integrity.status({**setting, 'integrity': None})['state'] == 'disabled'
    assert integrity.status(setting) == {'state': 'not-started', 'oldest_age_seconds': None}
    _, previous = predecessor(setting, 'complete')
    current = integrity.status(setting)
    assert current['state'] == 'complete' and current['attempt_id'] == previous['attempt_id']
    assert current['invocation'] == previous['invocation']
    assert 'native_admission' not in current and 'accepted_work' not in current


@pytest.mark.parametrize('damage', ['null', 'missing', 'syntax', 'state', 'epoch', 'error', 'coverage', 'coverage_epoch'])
def test_damaged_side_observation_is_visible_without_changing_pointer(fixture, capsys, damage):
    path, setting, _ = fixture
    home, _ = predecessor(setting, 'complete')
    pointer = home.parent/'scheduled-integrity.json'
    before = pointer.read_bytes()
    side = home.parent/'scheduled-integrity-latest-failure.json'
    record = {'state': 'failed', 'attempt_id': 'observed-failure', 'observed_epoch': 1,
              'error': {'type': 'OSError', 'message': 'retained failure'}, 'coverage': None}
    if damage in {'null', 'missing', 'syntax'}:
        side.write_bytes({'null': b'null', 'missing': b'{}', 'syntax': b'not json'}[damage])
    else:
        key, value = {'state': ('state', []), 'epoch': ('observed_epoch', 'invalid'),
                      'error': ('error', None), 'coverage': ('coverage', []),
                      'coverage_epoch': ('coverage', {'oldest_verified_epoch': 'invalid'})}[damage]
        atomic(side, {**record, key: value})
    assert operator.main(['integrity-status', '--config', str(path)]) == 1
    result = json.loads(capsys.readouterr().out)
    assert result['state'] == 'failed' and result['cause'] == 'OSError'
    assert str(side) in result['message']
    assert pointer.read_bytes() == before
