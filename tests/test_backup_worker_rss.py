"""Real supervisor loop with synthetic process/clock seams; no backup is run."""
from copy import deepcopy
from dataclasses import asdict
import os
import threading
import time
from types import SimpleNamespace

import pytest

from lattice import backup_worker as worker
from lattice.snapshot_capture import CaptureLimits


def observation(rss=50):
    return {'rss_bytes': rss, 'cpu_seconds': 0.1,
            'errors': {} if rss is not None else {'rss': 'planted RSS loss'},
            'sampled_at': '20261109T000000', 'process_identity': [42, os.getpid(), 123, 4]}


@pytest.fixture
def supervisor(tmp_path, monkeypatch):
    source = tmp_path / 'source'
    source.mkdir()
    home = tmp_path / 'job'
    attempt = home / 'attempts' / 'attempt-a'
    attempt.mkdir(parents=True)
    clock = SimpleNamespace(now=10.0)
    history, signals, gates, calls, filesystem_calls = [], [], [], [], []
    release, entered = threading.Event(), threading.Event()
    real_sleep = time.sleep

    class Stdin:
        def write(self, data):
            assert data == b'G'
            gates.append(clock.now)
        def flush(self):
            pass
        def close(self):
            pass

    class Child:
        pid = 42
        returncode = None
        stdin = Stdin()
        stubborn = False
        def poll(self):
            return self.returncode
        def terminate(self):
            signals.append(('terminate', clock.now))
            if not self.stubborn:
                self.returncode = -15
        def kill(self):
            signals.append(('kill', clock.now))
            self.returncode = -9
        def wait(self):
            assert self.returncode is not None
            return self.returncode

    child = Child()
    settings = SimpleNamespace(cancel_at=None, exit_at=None, sample=lambda n: observation(),
                               filesystem=lambda n: {'free_bytes': 1000, 'wal_bytes': 0, 'errors': {}})

    def sleep(seconds):
        clock.now += seconds
        if settings.cancel_at is not None and clock.now >= settings.cancel_at:
            (attempt / 'cancel.json').touch()
        if settings.exit_at is not None and clock.now >= settings.exit_at:
            child.returncode = 3
        real_sleep(0.002)

    def sample(*args):
        assert args == (42,)
        calls.append(clock.now)
        return settings.sample(len(calls))

    def filesystem(*args):
        assert args == (source, home)
        filesystem_calls.append(clock.now)
        return dict(settings.filesystem(len(filesystem_calls)), filesystem_sampled_at=str(clock.now))

    original_atomic = worker._atomic
    def atomic(path, value, **kwargs):
        if path.name == 'status.json':
            history.append(deepcopy(value))
        return original_atomic(path, value, **kwargs)

    monkeypatch.setattr(worker, 'time', SimpleNamespace(monotonic=lambda: clock.now, sleep=sleep))
    monkeypatch.setattr(worker.signal, 'signal', lambda *args: None)
    monkeypatch.setattr(worker.os, 'nice', lambda *args: None)
    monkeypatch.setattr(worker, '_check_binding', lambda request: None)
    monkeypatch.setattr(worker, '_capture_status', lambda home: (None, None))
    monkeypatch.setattr(worker, '_generation', lambda home: None)
    monkeypatch.setattr(worker, '_observe', sample)
    monkeypatch.setattr(worker, '_observe_filesystem', filesystem)
    monkeypatch.setattr(worker, '_atomic', atomic)
    def popen(args, **kwargs):
        marker = args.index('-m')
        assert args[marker+1:marker+3] == ['lattice.backup_worker', 'capture']
        assert kwargs['stdin'] == worker.subprocess.PIPE
        return child
    monkeypatch.setattr(worker.subprocess, 'Popen', popen)
    def no_pid_signalling(*args):
        pytest.fail('saved PID must never authorize signalling')
    monkeypatch.setattr(worker.os, 'kill', no_pid_signalling)

    def run(*, limits=None, **kwargs):
        config = dict(wall_seconds=2, poll_seconds=0.1, terminate_seconds=0.1,
                      observation_seconds=0.2, max_rss_bytes=100, rss_freshness_seconds=0.6)
        config.update(kwargs)
        original_atomic(home / 'request.json', {'source': str(source), 'limits': asdict(limits or worker.WorkerLimits(**config)),
            'capture_limits': asdict(CaptureLimits(min_free_bytes=10, max_wal_bytes=100))})
        original_atomic(attempt / 'launch.json', {})
        lease = worker._lock(home / 'worker.lock')
        worker._supervise(home, 'attempt-a', lease)
        return worker._read(attempt / 'terminal.json')

    def hang(n):
        entered.set()
        release.wait(5)
        return observation()

    fixture = SimpleNamespace(run=run, settings=settings, history=history, signals=signals,
                              gates=gates, calls=calls, filesystem_calls=filesystem_calls,
                              child=child, clock=clock, hang=hang,
                              entered=entered, release=release)
    try:
        yield fixture
    finally:
        release.set()


def test_transient_rss_loss_is_visible_and_recovers(supervisor):
    s = supervisor
    s.settings.sample = lambda n: observation(None if n == 2 else 50)
    result = s.run()
    assert result['state'] == 'refused' and 'wall-time' in result['failure']
    assert len(s.gates) == 1
    degraded = [v['observations'] for v in s.history if v.get('observations', {}).get('rss_observation', {}).get('state') == 'degraded']
    assert degraded and degraded[0]['rss_bytes'] is None
    assert degraded[0]['errors']['rss'] == 'planted RSS loss'
    assert degraded[0]['rss_observation']['last_good']['rss_bytes'] == 50
    assert result['observations']['rss_observation']['state'] == 'healthy'


def test_persistent_loss_refuses_after_last_good_without_reset(supervisor):
    s = supervisor
    s.settings.sample = lambda n: observation(50 if n == 1 else None)
    result = s.run()
    assert result['state'] == 'refused' and 'freshness budget expired' in result['failure']
    assert result['observations']['rss_bytes'] is None
    last = result['observations']['rss_observation']
    assert last['age_seconds'] >= 0.6 and last['last_good']['sampled_monotonic'] == 10
    assert 10.6 <= s.signals[0][1] < 10.9
    assert len(s.gates) == 1 and len(s.calls) >= 3


def test_excess_after_loss_refuses_on_arrival_without_grace(supervisor):
    s = supervisor
    s.settings.sample = lambda n: observation(50 if n == 1 else None if n == 2 else 101)
    result = s.run(rss_freshness_seconds=1.5)
    assert result['state'] == 'refused' and result['failure'] == 'RSS budget exceeded'
    assert result['observations']['rss_bytes'] == 101
    assert s.signals[0][1] - s.calls[2] <= 0.11
    assert s.signals[0][1] < 11.5


def test_initial_failure_stays_gated_until_valid_sample(supervisor):
    s = supervisor
    s.settings.sample = lambda n: observation(None if n == 1 else 50)
    result = s.run()
    assert len(s.gates) == 1 and s.gates[0] >= s.calls[1]
    awaiting = [v for v in s.history if v['phase'] == 'awaiting-initial-observation' and v.get('observations')]
    assert awaiting and all(v['observations']['rss_bytes'] is None for v in awaiting)
    assert 'wall-time' in result['failure']


def test_initial_persistent_failure_never_opens_gate(supervisor):
    s = supervisor
    s.settings.sample = lambda n: observation(None)
    result = s.run()
    assert result['state'] == 'refused' and 'freshness budget expired' in result['failure']
    assert not s.gates and result['generation'] is None
    assert result['observations']['rss_observation']['last_good'] is None


@pytest.mark.parametrize('when', ['initial', 'after-gate'])
@pytest.mark.parametrize('stop', ['cancel', 'deadline', 'freshness'])
def test_hung_observation_does_not_block_stop_or_escalation(supervisor, when, stop):
    s = supervisor
    s.child.stubborn = True
    s.settings.sample = lambda n: observation() if when == 'after-gate' and n == 1 else s.hang(n)
    s.settings.cancel_at = 10.4 if stop == 'cancel' else None
    started = time.monotonic()
    result = s.run(wall_seconds=0.6 if stop == 'deadline' else 2,
                   rss_freshness_seconds=1.5 if stop == 'deadline' else 0.6)
    elapsed = time.monotonic() - started
    assert elapsed < 2, 'supervisor waited for the deliberately blocked five-second measurement'
    assert not s.release.is_set()
    assert s.entered.is_set()
    assert len(s.calls) == (1 if when == 'initial' else 2)
    assert len(s.gates) == (0 if when == 'initial' else 1)
    expected = {'cancel': 'cancellation requested', 'deadline': 'wall-time', 'freshness': 'freshness budget expired'}[stop]
    assert expected in result['failure']
    assert [sig[0] for sig in s.signals] == ['terminate', 'kill']
    assert result['elapsed_seconds'] < 1.2
    assert result['returncode'] == -9
    print('HUNG_OBSERVATION_STOP', when, stop, elapsed)


def test_child_exit_during_sample_does_not_become_observation_refusal(supervisor):
    s = supervisor
    def exiting(n):
        s.child.returncode = 3
        return observation(None)
    s.settings.sample = exiting
    result = s.run()
    assert result['state'] == 'failed' and 'capture child failed' in result['failure']
    assert not s.gates and not s.signals


@pytest.mark.parametrize('bad', ['free', 'wal'])
def test_rss_grace_cannot_hide_disk_or_wal_failure(supervisor, bad):
    s = supervisor
    s.settings.sample = lambda n: observation(50 if n == 1 else None)
    def failure(n):
        value = {'free_bytes': 1000, 'wal_bytes': 0, 'errors': {}}
        if n > 1:
            value['free_bytes' if bad == 'free' else 'wal_bytes'] = None if bad == 'free' else 101
        return value
    s.settings.filesystem = failure
    result = s.run(rss_freshness_seconds=1.5)
    assert result['state'] == 'refused'
    assert ('disk/WAL observation unavailable' if bad == 'free' else 'WAL budget exceeded') in result['failure']
    assert s.signals[0][1] < 10.6


@pytest.mark.parametrize('when', ['initial', 'after-gate'])
@pytest.mark.parametrize('field,value,reason', [
    ('free_bytes', None, 'required disk/WAL observation unavailable'),
    ('wal_bytes', None, 'required disk/WAL observation unavailable'),
    ('free_bytes', 9, 'free disk budget exceeded'),
    ('wal_bytes', 101, 'WAL budget exceeded'),
    ('free_bytes', 899, 'shared-volume allocation growth budget exceeded'),
])
def test_hung_process_query_cannot_freeze_disk_or_wal(supervisor, when, field, value, reason):
    s = supervisor
    s.settings.sample = lambda n: observation() if when == 'after-gate' and n == 1 else s.hang(n)
    def filesystem(n):
        result = {'free_bytes': 1000, 'wal_bytes': 0, 'errors': {}}
        # Change only after the native query is definitely blocked, using an
        # independent filesystem seam to represent later allocation/WAL growth.
        if s.entered.is_set() and n > 1:
            result[field] = value
            if value is None:
                result['errors']['free' if field == 'free_bytes' else 'wal'] = 'planted filesystem failure'
        return result
    s.settings.filesystem = filesystem
    result = s.run(rss_freshness_seconds=1.5, max_volume_growth_bytes=100)
    assert s.entered.is_set() and not s.release.is_set()
    assert len(s.calls) == (1 if when == 'initial' else 2)
    assert len(s.gates) == (0 if when == 'initial' else 1)
    assert result['state'] == 'refused' and result['failure'] == reason
    assert result['observations'][field] == value
    assert len(s.filesystem_calls) >= 2 and s.signals[0][1] < 10.8
    if value is None:
        assert 'planted filesystem failure' in result['observations']['errors'].values()


def test_filesystem_error_is_not_retained_after_recovery(supervisor):
    s = supervisor
    s.settings.filesystem = lambda n: {'free_bytes': 1000, 'wal_bytes': 0,
        'errors': {'free': 'earlier diagnostic'} if n == 1 else {}}
    result = s.run()
    assert 'free' not in result['observations']['errors']
    assert result['observations']['filesystem_sampled_at'] != '10.0'


def test_no_rss_limit_does_not_gate_on_hung_process_query(supervisor):
    s = supervisor
    s.settings.sample = s.hang
    s.settings.cancel_at = 10.4
    result = s.run(max_rss_bytes=None)
    assert len(s.gates) == 1
    assert result['state'] == 'cancelled'
    assert len(s.filesystem_calls) >= 2


@pytest.fixture
def slow_poll(supervisor, monkeypatch):
    # A quick native query can finish just after take(). Force that ordering so
    # the initial sleep, as well as subsequent scheduling, must honor freshness.
    take = worker.ObservationFlight.take
    first = True
    def delayed_first_take(flight):
        nonlocal first
        if first:
            first = False
            return None
        return take(flight)
    monkeypatch.setattr(worker.ObservationFlight, 'take', delayed_first_take)
    limits = worker.WorkerLimits(wall_seconds=60, poll_seconds=10,
        observation_seconds=10, terminate_seconds=0.1, max_rss_bytes=100)
    assert limits.rss_freshness_seconds == 6  # Exercise the production default.
    return supervisor, limits


@pytest.mark.parametrize('initial_loss', [False, True])
def test_healthy_slow_poll_uses_default_freshness_without_false_refusal(slow_poll, initial_loss):
    s, limits = slow_poll
    s.settings.sample = lambda n: observation(None if initial_loss and n == 1 else 50)
    s.settings.exit_at = 40
    result = s.run(limits=limits)
    # The planted exit ends a run spanning several freshness windows. A resource
    # refusal or a gate held until expiry must not masquerade as this exit.
    assert result['state'] == 'failed' and 'capture child failed' in result['failure']
    assert not s.signals and len(s.gates) == 1 and s.gates[0] < 16
    assert len(s.calls) >= 5 and len(s.filesystem_calls) >= 3
    assert result['observations']['rss_observation']['state'] == 'healthy'
    assert all(v.get('observations', {}).get('rss_observation', {}).get('state') != 'expired'
               for v in s.history)


@pytest.mark.parametrize('when', ['initial', 'after-gate'])
@pytest.mark.parametrize('loss', ['failed', 'hung'])
def test_slow_poll_genuine_loss_still_expires(slow_poll, when, loss):
    s, limits = slow_poll
    s.settings.sample = lambda n: (observation() if when == 'after-gate' and n == 1
        else s.hang(n) if loss == 'hung' else observation(None))
    result = s.run(limits=limits)
    assert result['state'] == 'refused' and 'freshness budget expired' in result['failure']
    assert len(s.gates) == (0 if when == 'initial' else 1)
    assert 16 <= s.signals[0][1] <= 18
    status = result['observations']['rss_observation']
    assert status['max_age_seconds'] == 6
    if when == 'initial':
        assert status['last_good'] is None
    else:
        assert status['last_good']['sampled_monotonic'] == 10
    if loss == 'hung':
        assert s.entered.is_set() and not s.release.is_set()
        assert len(s.calls) == (1 if when == 'initial' else 2)
    else:
        assert len(s.calls) >= 3 and result['observations']['rss_bytes'] is None


def test_slow_poll_excess_after_loss_stops_on_consumption(slow_poll):
    s, limits = slow_poll
    s.settings.sample = lambda n: observation(50 if n == 1 else None if n == 2 else 101)
    result = s.run(limits=limits)
    assert result['state'] == 'refused' and result['failure'] == 'RSS budget exceeded'
    assert result['observations']['rss_bytes'] == 101
    assert s.signals[0][1] - s.calls[2] <= 2
    assert s.signals[0][1] <= 16
