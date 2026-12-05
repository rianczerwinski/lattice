"""Small synthetic admission checks; no native commands, service or credentials."""
import importlib.util
import json
import os
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / 'tests/fixtures/scheduled_storage'))
import storage
spec = importlib.util.spec_from_file_location('admission_wrapper', Path(os.environ.get('WRAPPER_UNDER_TEST', ROOT / 'ops/lattice_backup.py')))
wrapper = importlib.util.module_from_spec(spec)
spec.loader.exec_module(wrapper)
from lattice import backup_operator as operator, backup_worker as worker
from lattice.snapshot_capture import CaptureLimits


def plant(tmp_path, state=None, native=False):
    source = tmp_path / 'data'
    source.mkdir()
    (source / 'lattice.sqlite3').write_bytes(b'database')
    (source / 'model-runs').mkdir()
    (source / 'model-runs/one').write_bytes(b'raw input')
    controller = worker.BackupWorker(tmp_path / 'jobs')
    config = {'contract_version': 'BackupOperator/1.0', 'source': str(source),
        'control_root': str(controller.root), 'reason': 'synthetic',
        'worker_limits': {'wall_seconds': 25}, 'capture_limits': {},
        'volume_reservation_required': True, 'max_age_seconds': 3600}
    if native:
        backend = {'kind': 'restic-online-v1'}
        for key in ('repository', 'kit', 'control'):
            path = tmp_path / key
            path.mkdir()
            backend[key] = str(path)
        config['backend'] = backend
    config_path = tmp_path / 'config.json'
    config_path.write_text(json.dumps(config))
    job = 'a' * 32
    if state is not None:
        home = controller.home(job)
        home.mkdir()
        worker._atomic(home / 'status.json', {'state': state, 'attempt_id': None})
        worker._atomic(home / 'request.json', {'limits': {}, 'reason': 'synthetic',
            'consumer': {'configuration': config}})
        worker._atomic(home / 'generation.json', {'path': None})
        worker._atomic(controller.root / 'active.json', {'job_id': job})
    return source, controller, config_path, job


def main_setup(monkeypatch, tmp_path, source, config_path, job=None):
    monkeypatch.setenv('LATTICE_DATA_DIR', str(source))
    monkeypatch.setattr(storage, 'STATE', tmp_path / 'storage-state')
    monkeypatch.setattr(operator, 'verifier_module', lambda: object())
    argv = ['lattice_backup', '--data-root', str(source), '--operator-config', str(config_path)]
    if job:
        argv += ['--resume-job', job]
    monkeypatch.setattr(sys, 'argv', argv)


@pytest.mark.parametrize('native', [False, True])
@pytest.mark.parametrize('state', ['failed', 'refused', 'cancelled', 'interrupted', 'running'])
def test_main_refuses_predecessor_before_census_reservation_integrity_or_launch(tmp_path, monkeypatch, native, state):
    source, controller, config_path, job = plant(tmp_path, state, native)
    main_setup(monkeypatch, tmp_path, source, config_path)
    for target, name in ((wrapper, 'estimate'), (storage, 'reservation'), (operator, 'start')):
        monkeypatch.setattr(target, name, lambda *a, **k: pytest.fail('expensive work reached'))
    from lattice import backup_integrity
    monkeypatch.setattr(backup_integrity, 'run', lambda *a, **k: pytest.fail('integrity reached'))
    result = {}
    with pytest.raises((worker.BackupJobActive, RuntimeError), match='resume'):
        wrapper.main(result_out=result)
    status = json.loads((storage.STATE / 'lattice-backup.json').read_text())
    assert status['phase'] == 'failed' and job in status['reason']
    assert result['reason'] == status['reason']
    assert not worker._held(controller.root / 'worker.lock')


@pytest.mark.parametrize('state', [None, 'complete', 'abandoned'])
def test_preflight_accepts_supported_successor_and_releases_lock(tmp_path, state):
    _, controller, _, _ = plant(tmp_path, state)
    wrapper.predecessor_preflight(controller)
    lease = worker._control_lock(controller.root / 'worker.lock')
    os.close(lease)


def test_preflight_excludes_live_owner(tmp_path):
    _, controller, _, _ = plant(tmp_path)
    lease = worker._control_lock(controller.root / 'worker.lock')
    try:
        with pytest.raises(worker.BackupJobActive, match='ownership is active'):
            wrapper.predecessor_preflight(controller)
    finally:
        os.close(lease)


def test_raced_predecessor_still_rejected_by_actual_submit(tmp_path):
    source, controller, _, _ = plant(tmp_path)
    wrapper.predecessor_preflight(controller)
    job = 'b' * 32
    home = controller.home(job)
    home.mkdir()
    worker._atomic(home / 'status.json', {'state': 'failed'})
    worker._atomic(home / 'request.json', {'limits': {}})
    worker._atomic(home / 'generation.json', {'path': None})
    worker._atomic(controller.root / 'active.json', {'job_id': job})
    with pytest.raises(worker.BackupJobActive, match='scheduled predecessor'):
        controller.submit(source, limits=worker.WorkerLimits(wall_seconds=25),
            capture_limits=CaptureLimits(), reason='synthetic', consumer={'retained': True})


@pytest.mark.parametrize('native', [False, True])
def test_main_resume_skips_successor_refusal_and_keeps_exact_job(tmp_path, monkeypatch, native):
    source, controller, config_path, job = plant(tmp_path, 'failed', native)
    main_setup(monkeypatch, tmp_path, source, config_path, job)
    def execution(*args, preflight=None, **kwargs):
        assert preflight is None
        # Main must still choose resume; stop at that exact dispatch boundary.
        args[3](123)
    monkeypatch.setattr(wrapper, 'execute', execution)
    monkeypatch.setattr(operator, 'start', lambda *a, **k: pytest.fail('new successor dispatched'))
    class ReachedResume(Exception):
        pass
    def resume(root, retained, *, lease_fds):
        assert root == controller.root and retained == job and lease_fds == (123,)
        raise ReachedResume()
    monkeypatch.setattr(operator, 'resume', resume)
    with pytest.raises(ReachedResume):
        wrapper.main()


def test_estimate_keeps_full_current_bytes_wal_and_optional_inputs(tmp_path):
    source, _, _, _ = plant(tmp_path)
    (source / 'lattice.sqlite3-wal').write_bytes(b'wal')
    (source / 'model-runs/new-after-old-manifest').write_bytes(b'x' * 1000)
    observations = []
    total, _ = wrapper.estimate(source, ('lattice.sqlite3', 'optional'), ('model-runs',), progress=observations.append)
    assert total == 3 * (8 + 3) + 9 + 1000
    assert observations[-1]['estimatedBytesSoFar'] == total
    assert observations[-1]['censusFiles'] == 2
    assert observations[-1]['estimationComplete'] is False


def test_execute_reserves_exact_census_plus_integrity_and_keeps_space_refusal(tmp_path, monkeypatch):
    source, _, _, _ = plant(tmp_path)
    monkeypatch.setattr(storage.shutil, 'disk_usage', lambda _: SimpleNamespace(free=100))
    def reserve(root, planned, **kwargs):
        assert root == source and planned == 3 * 8 + 9 + 222
        return storage.reservation(root, planned, **kwargs, reserve_bytes=0)
    result = {}
    assert wrapper.execute(source, ('lattice.sqlite3',), ('model-runs',),
        lambda fd: pytest.fail('unsafe launch'), state=tmp_path / 'state', reserve=reserve,
        extra_bytes=222, result_out=result) == 0
    assert result['phase'] == 'deferred-space' and result['estimationComplete']


@pytest.mark.parametrize('headroom, scanned', [(30, 0), (39, 1)])
def test_execute_defers_when_partial_census_exceeds_free_space(tmp_path, monkeypatch, headroom, scanned):
    source, _, _, _ = plant(tmp_path)
    (source / 'later').mkdir()
    free = storage.OPERATING_RESERVE + headroom
    monkeypatch.setattr(wrapper.shutil, 'disk_usage', lambda _: SimpleNamespace(free=free))
    monkeypatch.setattr(storage, 'reservation', lambda *a, **k: pytest.fail('reserved an inadmissible backup'))
    lstat = Path.lstat
    visited = []

    def observe(path, *args, **kwargs):
        if path.is_relative_to(source / 'later'):
            pytest.fail('scanned the next root after the earliest conclusive refusal')
        if path == source / 'model-runs/one':
            visited.append(path)
        return lstat(path, *args, **kwargs)

    monkeypatch.setattr(Path, 'lstat', observe)
    result = {}
    assert wrapper.execute(source, ('lattice.sqlite3',), ('model-runs', 'later'),
        lambda fd: pytest.fail('started an inadmissible backup'), state=tmp_path / 'state',
        extra_bytes=9, result_out=result) == 0
    assert len(visited) == scanned
    assert result['phase'] == 'deferred-space' and result['estimationComplete'] is False
    assert result['estimatedBytesSoFar'] == 24 + scanned * 9
    assert result['observedRequiredBytes'] == storage.OPERATING_RESERVE + 33 + scanned * 9
    assert result['observedFreeBytes'] == free
    assert 'plannedBytes' not in result


@pytest.mark.parametrize('native', [False, True])
@pytest.mark.parametrize('state', [None, 'complete', 'abandoned'])
def test_main_supported_successor_uses_start_with_live_lease(tmp_path, monkeypatch, native, state):
    source, controller, config_path, _ = plant(tmp_path, state, native)
    main_setup(monkeypatch, tmp_path, source, config_path)
    class ReachedStart(Exception):
        pass
    def execution(*args, preflight=None, **kwargs):
        assert preflight is not None
        preflight()
        assert not worker._held(controller.root / 'worker.lock')
        args[3](123)
    monkeypatch.setattr(wrapper, 'execute', execution)
    def start(path, *, lease_fds, external_paths, reason):
        assert path == config_path and lease_fds == (123,) and reason is None
        assert Path(wrapper.__file__) in external_paths
        raise ReachedStart()
    monkeypatch.setattr(operator, 'start', start)
    monkeypatch.setattr(operator, 'resume', lambda *a, **k: pytest.fail('unexpected resume'))
    with pytest.raises(ReachedStart):
        wrapper.main()


def test_partial_census_visible_before_deadline_refusal(tmp_path, monkeypatch):
    source, _, _, _ = plant(tmp_path)
    clock = [0.0]
    original_lstat = Path.lstat
    def measured_lstat(path, *args, **kwargs):
        value = original_lstat(path, *args, **kwargs)
        if path.is_relative_to(source / 'model-runs'):
            clock[0] += 0.6
        return value
    monkeypatch.setattr(Path, 'lstat', measured_lstat)
    monkeypatch.setattr(wrapper.time, 'monotonic', lambda: clock[0])
    observations = []
    original = storage.atomic_json
    def observe(path, value):
        observations.append(dict(value))
        original(path, value)
    monkeypatch.setattr(storage, 'atomic_json', observe)
    result = {}
    with pytest.raises(TimeoutError, match='estimate deadline'):
        wrapper.execute(source, ('lattice.sqlite3',), ('model-runs',),
            lambda fd: pytest.fail('launched incomplete census'), state=tmp_path / 'state',
            reserve=lambda *a, **k: pytest.fail('reserved incomplete census'),
            estimate_seconds=1.0, result_out=result)
    live = [s for s in observations if s['phase'] == 'estimating']
    assert len(live) >= 2
    assert live[-1]['estimationElapsedSeconds'] > live[0]['estimationElapsedSeconds']
    assert result['phase'] == 'failed' and result['estimationComplete'] is False
    assert result['estimatedBytesSoFar'] >= 3 * 8
    assert 'plannedBytes' not in result


def test_redirected_input_still_refuses(tmp_path):
    source, _, _, _ = plant(tmp_path)
    (source / 'model-runs/redirect').symlink_to(source / 'lattice.sqlite3')
    with pytest.raises(OSError, match='redirected/unsupported'):
        wrapper.estimate(source, ('lattice.sqlite3',), ('model-runs',))
