"""Small phase admission checks, with planted budgets and real volume leases."""
from contextlib import contextmanager, nullcontext
from dataclasses import asdict
import json
import os
from pathlib import Path
from types import SimpleNamespace
import pytest
from test_wrapper_admission import wrapper, storage, plant, main_setup, operator
from lattice import backup_pressure as pressure, backup_repository as bridge, backup_integrity as integrity
from lattice.snapshot_index import SnapshotResourceRefusal
from lattice.snapshot_capture import CaptureLimits
from lattice.snapshot_repository import RepositoryLimits
G = 1024**3


def native(tmp_path, resume=False):
    source, controller, path, job = plant(tmp_path, 'failed' if resume else None, native=True)
    config = json.loads(path.read_text())
    config['worker_limits']['max_volume_growth_bytes'] = 24*G
    config['capture_limits']['min_free_bytes'] = 10*G
    config['integrity'] = {'max_bytes': 4*G, 'catalog_bytes': G, 'reservation_bytes': 5*G,
        'max_seconds': 300, 'max_enroll_batches': 256, 'metadata_records': 4096}
    path.write_text(json.dumps(config))
    if resume:
        request = controller.home(job)/'request.json'
        value = json.loads(request.read_text()); value['consumer']['configuration'] = config
        request.write_text(json.dumps(value))
    return source, controller, path, job, config


@pytest.mark.parametrize('resume', [False, True])
def test_serial_leases_skip_walk_preserve_dispatch(tmp_path, monkeypatch, resume):
    source, controller, path, job, _ = native(tmp_path, resume)
    main_setup(monkeypatch, tmp_path, source, path, job if resume else None)
    monkeypatch.setattr(wrapper, 'estimate', lambda *a, **k: pytest.fail('redundant source walk'))
    events, active = [], []
    @contextmanager
    def reserve(root, budget, *, owner, state, reserve_bytes):
        assert not active
        assert reserve_bytes == (34*G if owner.endswith('integrity') else 10*G)
        fd = os.open(tmp_path/(owner+'.lease'), os.O_CREAT|os.O_RDWR, 0o600)
        active.append(fd); events.append((owner, budget))
        try: yield fd
        finally: active.pop(); os.close(fd)
    monkeypatch.setattr(storage, 'reservation', reserve)
    def scrub(value, *, lease_fds):
        assert lease_fds == tuple(active)
        assert events == [('lattice-backup-integrity', 5*G)]
        os.fstat(lease_fds[0])
        return {'state': 'complete', 'backlog': True}
    monkeypatch.setattr(integrity, 'run', scrub)
    class Reached(Exception): pass
    def start(*args, lease_fds, **kwargs):
        assert lease_fds == tuple(active)
        assert events == [('lattice-backup-integrity', 5*G), ('lattice-backup', 24*G)]
        if resume: assert args == (controller.root, job)
        os.fstat(lease_fds[0])
        raise Reached()
    monkeypatch.setattr(operator, 'resume' if resume else 'start', start)
    monkeypatch.setattr(operator, 'start' if resume else 'resume', lambda *a, **k: pytest.fail('wrong job route'))
    with pytest.raises(Reached): wrapper.main()
    assert not active


def test_real_readmission_charges_retained_bytes_and_other_holder(tmp_path, monkeypatch):
    source, _, path, _, _ = native(tmp_path)
    main_setup(monkeypatch, tmp_path, source, path)
    free = [40*G]
    monkeypatch.setattr(storage.shutil, 'disk_usage', lambda _: SimpleNamespace(free=free[0]))
    original = storage.reservation
    @contextmanager
    def reserve(root, budget, *, owner, state, reserve_bytes):
        if owner.endswith('integrity'):
            fd = os.open(tmp_path/'integrity.lease', os.O_CREAT|os.O_RDWR, 0o600)
            try: yield fd
            finally: os.close(fd)
        else:
            with original(root, budget, owner=owner, state=state, reserve_bytes=reserve_bytes) as fd: yield fd
    monkeypatch.setattr(storage, 'reservation', reserve)
    def scrub(*a, **k):
        free[0] -= 5*G
        return {'state': 'complete'}
    monkeypatch.setattr(integrity, 'run', scrub)
    monkeypatch.setattr(operator, 'start', lambda *a, **k: pytest.fail('underreserved launch'))
    monkeypatch.setattr(wrapper, 'estimate', lambda *a, **k: pytest.fail('walk'))
    # Only an active holder exists: the helper performs no stale-record deletion.
    with original(source, 2*G, owner='other', state=storage.STATE):
        result = {}; assert wrapper.main(result_out=result) == 0
    assert result['phase'] == 'deferred-space' and result['plannedBytes'] == 24*G
    assert str(36*G) in result['reason'] and str(35*G) in result['reason']


@pytest.mark.parametrize('failure', ['space', 'healthy-budget'])
def test_integrity_deferral_allows_backup(tmp_path, monkeypatch, failure):
    source, _, path, _, _ = native(tmp_path)
    main_setup(monkeypatch, tmp_path, source, path)
    @contextmanager
    def reserve(root, budget, *, owner, **kwargs):
        if owner.endswith('integrity') and failure == 'space': raise storage.InsufficientSpace('contention')
        yield 123
    monkeypatch.setattr(storage, 'reservation', reserve)
    def scrub(*a, **k): raise SnapshotResourceRefusal('healthy budget exhaustion')
    monkeypatch.setattr(integrity, 'run', scrub)
    class Reached(Exception): pass
    def launch(*a, **k): raise Reached()
    monkeypatch.setattr(operator, 'start', launch)
    with pytest.raises(Reached): wrapper.main()


@pytest.mark.parametrize('available,reason', [(75, 'pressure budget'), (9, 'reserve')])
def test_pressure_refuses_growth_and_reserve(tmp_path, monkeypatch, available, reason):
    baseline = 20 if reason == 'reserve' else 100
    free = [baseline]
    monkeypatch.setattr(pressure.shutil, 'disk_usage', lambda _: SimpleNamespace(free=free[0]))
    guard = pressure.PhasePressure(tmp_path, growth_bytes=24, min_free_bytes=10)
    free[0] = available
    with pytest.raises(SnapshotResourceRefusal, match=reason): guard.check(force=True)
    assert guard.observation['net_growth_bytes'] == baseline-available


def test_pressure_resume_and_permitted_boundary(tmp_path, monkeypatch):
    free = [50]
    monkeypatch.setattr(pressure.shutil, 'disk_usage', lambda _: SimpleNamespace(free=free[0]))
    guard = pressure.PhasePressure(tmp_path, growth_bytes=24, min_free_bytes=10)
    free[0] = 26; assert guard.check(force=True) is False
    resumed = pressure.PhasePressure(tmp_path, growth_bytes=24, min_free_bytes=10)
    free[0] = 10; assert resumed.check(force=True) is False
    assert resumed.observation['net_growth_bytes'] == 16


@pytest.mark.parametrize('owned_breach', [False, True])
def test_bridge_checks_final_growth_propagates_native_floor_and_fds(tmp_path, monkeypatch, owned_breach):
    _, _, _, _, config = native(tmp_path)
    request = {'backend': config['backend'], 'capture_limits': asdict(CaptureLimits(**config['capture_limits'])), 'limits': config['worker_limits']}
    request['backend']['limits'] = asdict(RepositoryLimits())
    request['job_id'] = 'a'*32
    request['backend']['repository_id'] = 'b'*64
    attempt = tmp_path/'job/attempts/first'; attempt.mkdir(parents=True)
    request['limits']['max_volume_growth_bytes'] = 4*1024*1024
    free = [40*G]
    monkeypatch.setattr(pressure.shutil, 'disk_usage', lambda _: SimpleNamespace(free=free[0]))
    class Repo:
        def __init__(self, *args, limits, cancel, inherited_fds, native_route_required):
            self.path = Path(args[0]); self.control = Path(args[2]); self.cancel = cancel
            assert native_route_required is False  # This fixture declares the ordinary, unmanaged route.
            assert limits.min_free_bytes == 10*G and len(inherited_fds) == 2
            for fd in inherited_fds: os.fstat(fd)
            assert cancel() is False
        def operation(self, lease): return nullcontext(lease)
    monkeypatch.setattr(bridge, 'Repository', Repo)
    from lattice import repository_checkpoint, payload_scratch
    monkeypatch.setattr(payload_scratch, 'PayloadScratch', lambda *a, **k: SimpleNamespace(close=lambda: None,ready=lambda path: None))
    monkeypatch.setattr(repository_checkpoint, 'Checkpoints', lambda repo: SimpleNamespace(close=lambda: None))
    def capture(*args):
        from lattice.backup_allocation import current
        assert current().baseline
        free[0] -= 25*G  # Above the independent 10 GiB floor.
        if owned_breach:
            (Path(request['backend']['control'])/'owned-output').write_bytes(b'x'*(5*1024*1024))
        return {}
    monkeypatch.setattr(bridge, '_capture_owned', capture)
    monkeypatch.setattr(bridge, 'generation', lambda request: attempt/'generation')
    from lattice.repository_operation import operation
    with operation(request['backend']['repository']) as lease:
        volume = os.open(tmp_path/'volume.lease', os.O_CREAT|os.O_RDWR, 0o600)
        try:
            (attempt/'launch.json').write_text(json.dumps({'operation_fd':lease.fd}))
            if owned_breach:
                with pytest.raises(SnapshotResourceRefusal, match='growth budget'):
                    bridge.capture(request, attempt, inherited_fds=(lease.fd,volume))
            else:
                result=bridge.capture(request, attempt, inherited_fds=(lease.fd,volume))
                assert result['native_phase_pressure']['owned_growth_bytes'] < 4*1024*1024
        finally: os.close(volume)


def test_integrity_guard_reaches_constructor_and_native_callback(tmp_path, monkeypatch):
    _, _, _, _, config = native(tmp_path)
    free = [40*G]
    monkeypatch.setattr(pressure.shutil, 'disk_usage', lambda _: SimpleNamespace(free=free[0]))
    monkeypatch.setattr(integrity, 'bind', lambda value, *a, **k: dict(value, limits=asdict(RepositoryLimits()), baseline=None))
    config['integrity']['reservation_bytes'] = 2*1024*1024
    config['integrity']['max_bytes'] = 1024*1024
    config['integrity']['catalog_bytes'] = 1024*1024
    class Reached(Exception): pass
    def repo(*args, limits, cancel, inherited_fds):
        assert limits.min_free_bytes == 10*G and len(inherited_fds) == 2
        for fd in inherited_fds: os.fstat(fd)
        free[0] -= 6*G
        assert cancel() is False  # Unrelated volume growth is not owned growth.
        from lattice.backup_allocation import current
        ledger=current(); assert ledger.baseline
        (Path(config['backend']['control'])/'owned-output').write_bytes(b'x'*(3*1024*1024))
        ledger.tick(force=True)
        later = pressure.time.monotonic() + 0.6
        monkeypatch.setattr(pressure.time, 'monotonic', lambda: later)
        with pytest.raises(SnapshotResourceRefusal, match='growth budget'): cancel()
        raise Reached()
    monkeypatch.setattr(integrity, 'Repository', repo)
    fd = os.open(tmp_path/'volume.lease', os.O_CREAT|os.O_RDWR, 0o600)
    try:
        with pytest.raises(Reached): integrity.run(config, lease_fds=(fd,))
    finally: os.close(fd)
    status = json.loads((Path(config['backend']['control'])/'scheduled-integrity.json').read_text())
    assert status['state'] == 'failed'
    assert status['phase_pressure']['owned_growth_bytes'] >= 3*1024*1024
    assert (Path(config['backend']['control'])/'owned-output').stat().st_size == 3*1024*1024


def test_optional_integrity_preserves_next_capture_headroom(tmp_path, monkeypatch):
    source, _, path, _, _ = native(tmp_path)
    main_setup(monkeypatch, tmp_path, source, path)
    # Retained trial free-space receipt fits capture alone, not both phases.
    monkeypatch.setattr(storage.shutil, 'disk_usage', lambda _: SimpleNamespace(free=40877559808))
    monkeypatch.setattr(integrity, 'run', lambda *a, **k: pytest.fail('maintenance spent capture headroom'))
    monkeypatch.setattr(wrapper, 'estimate', lambda *a, **k: pytest.fail('walk'))
    class Reached(Exception): pass
    def launch(*a, lease_fds, **k):
        os.fstat(lease_fds[0])
        raise Reached()
    monkeypatch.setattr(operator, 'start', launch)
    with pytest.raises(Reached): wrapper.main()


def test_fast_native_predecessor_refuses_before_integrity(tmp_path, monkeypatch):
    source, _, path, _, _ = native(tmp_path, resume=True)
    main_setup(monkeypatch, tmp_path, source, path)
    monkeypatch.setattr(storage, 'reservation', lambda *a, **k: pytest.fail('admission preceded refusal'))
    with pytest.raises(RuntimeError, match='resume'): wrapper.main()
