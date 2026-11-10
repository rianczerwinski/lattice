"""Native ABI/result contracts and elapsed-time RSS policy; no live data."""
import ctypes
from dataclasses import asdict
import errno
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import time

import pytest

from lattice import backup_observation as observation
from lattice import backup_worker as worker
from lattice.snapshot_capture import CaptureLimits


def sample(rss=50, *, identity=None):
    return {'rss_bytes': rss, 'cpu_seconds': 0.1, 'free_bytes': 1000, 'wal_bytes': 0,
            'process_identity': identity or [42, 7, 123, 4], 'sampled_at': '20261109T000000',
            'errors': {} if rss is not None else {'rss': 'planted transient failure'}}


def annotated(guard, value, now, sampled=None):
    if sampled is not None:
        guard.accept(value, sampled)
    value['rss_observation'] = guard.status(now, value)
    return value


def refuse(value):
    return worker._refusal(value, 1000, worker.WorkerLimits(wall_seconds=20, max_rss_bytes=100),
                           CaptureLimits(min_free_bytes=10, max_wal_bytes=100))


def test_transient_failure_retains_last_good_without_aliasing_current():
    guard = observation.RSSFreshness(10, 6, 42, 'attempt-a')
    assert refuse(annotated(guard, sample(), 10, sampled=10)) is None
    lost = annotated(guard, sample(None), 12, sampled=12)
    assert lost['rss_bytes'] is None and 'rss' in lost['errors']
    assert lost['rss_observation']['state'] == 'degraded'
    assert lost['rss_observation']['last_good']['rss_bytes'] == 50
    assert lost['rss_observation']['age_seconds'] == 2
    assert refuse(lost) is None
    recovered = annotated(guard, sample(70), 14, sampled=13.9)
    assert refuse(recovered) is None
    assert recovered['rss_observation']['state'] == 'healthy'
    assert recovered['rss_observation']['age_seconds'] == pytest.approx(0.1)
    assert recovered['errors'] == {}


def test_persistent_loss_cannot_refresh_age_or_become_zero():
    guard = observation.RSSFreshness(10, 6, 42, 'attempt-a')
    annotated(guard, sample(), 10, sampled=10)
    for now in (12, 13, 14, 15, 16):
        lost = annotated(guard, sample(None), now, sampled=now)
        assert lost['rss_bytes'] is None
        assert lost['rss_observation']['age_seconds'] == now - 10
        assert guard.last_good['sampled_monotonic'] == 10
    assert 'freshness budget expired' in refuse(lost)


def test_excess_during_degraded_and_expired_observation_refuses_immediately():
    guard = observation.RSSFreshness(10, 6, 42, 'attempt-a')
    annotated(guard, sample(), 10, sampled=10)
    assert refuse(annotated(guard, sample(None), 12, sampled=12)) is None
    excess = annotated(guard, sample(101), 12.5, sampled=12.4)
    assert refuse(excess) == 'RSS budget exceeded'
    excess['rss_observation']['state'] = 'degraded'
    assert refuse(excess) == 'RSS budget exceeded'
    excess['rss_observation']['state'] = 'expired'
    assert refuse(excess) == 'RSS budget exceeded'


def test_initial_loss_and_delayed_success_use_elapsed_start_time():
    guard = observation.RSSFreshness(10, 6, 42, 'attempt-a')
    lost = annotated(guard, sample(None), 15.99, sampled=15.99)
    assert lost['rss_observation']['state'] == 'initializing'
    assert lost['rss_observation']['last_good'] is None
    assert lost['rss_observation']['age_seconds'] is None
    lost = annotated(guard, sample(None), 16, sampled=16)
    assert 'expired' in refuse(lost)
    # A call begun at 10 but returned at 17 must not appear freshly measured.
    delayed = annotated(guard, sample(), 17, sampled=10)
    assert delayed['rss_observation']['age_seconds'] == 7
    assert 'expired' in refuse(delayed)


@pytest.mark.parametrize('identity', [[43, 7, 123, 4], [42, 7, 124, 4], [42, 8, 123, 4]])
def test_identity_change_cannot_refresh_rss(identity):
    guard = observation.RSSFreshness(10, 6, 42, 'attempt-a')
    annotated(guard, sample(), 10, sampled=10)
    changed = annotated(guard, sample(80, identity=identity), 12, sampled=12)
    assert changed['rss_bytes'] is None
    assert 'identity' in changed['errors']['rss']
    assert guard.last_good['sampled_monotonic'] == 10
    resumed = observation.RSSFreshness(12, 6, 42, 'attempt-b')
    assert resumed.last_good is None
    assert resumed.status(12, sample(None))['attempt_id'] == 'attempt-b'


@pytest.mark.parametrize('rss', [0, -1, True, 3.5])
def test_invalid_rss_never_becomes_last_good(rss):
    guard = observation.RSSFreshness(10, 6, 42, 'attempt-a')
    value = annotated(guard, sample(rss), 10, sampled=10)
    assert value['rss_bytes'] is None and guard.last_good is None


def native_info():
    info = observation._TaskAllInfo()
    info.bsd.pid, info.bsd.ppid = 42, 7
    info.bsd.start_sec, info.bsd.start_usec = 123, 4
    info.task.resident_size = 16384
    info.task.total_user, info.task.total_system = 2000000000, 500000000
    return info


def test_native_cpu_failure_does_not_discard_valid_rss(monkeypatch):
    monkeypatch.setattr(observation.sys, 'platform', 'darwin')
    monkeypatch.setattr(observation, '_darwin_info', lambda pid: native_info())
    monkeypatch.setattr(observation, '_darwin_ticks_per_second', lambda: 1000000000)
    result = observation.observe_process(42, 7)
    assert result['rss_bytes'] == 16384 and result['cpu_seconds'] == 2.5
    def fail(*args):
        raise ValueError('planted CPU conversion failure')
    monkeypatch.setattr(observation, '_cpu_seconds', fail)
    result = observation.observe_process(42, 7)
    assert result['rss_bytes'] == 16384 and result['cpu_seconds'] is None
    assert 'cpu' in result['errors'] and 'rss' not in result['errors']


def test_cpu_timebase_failure_is_independent(monkeypatch):
    monkeypatch.setattr(observation.sys, 'platform', 'darwin')
    monkeypatch.setattr(observation, '_darwin_info', lambda pid: native_info())
    def fail():
        raise OSError('planted invalid Mach timebase')
    monkeypatch.setattr(observation, '_darwin_ticks_per_second', fail)
    result = observation.observe_process(42, 7)
    assert result['rss_bytes'] == 16384 and result['cpu_seconds'] is None
    assert 'timebase' in result['errors']['cpu'] and 'rss' not in result['errors']


@pytest.mark.parametrize('bad', ['pid', 'ppid', 'start', 'zero'])
def test_native_rejects_wrong_child_or_absent_rss(monkeypatch, bad):
    info = native_info()
    if bad == 'pid':
        info.bsd.pid = 43
    elif bad == 'ppid':
        info.bsd.ppid = 8
    elif bad == 'start':
        info.bsd.start_sec = 0
    else:
        info.task.resident_size = 0
    monkeypatch.setattr(observation.sys, 'platform', 'darwin')
    monkeypatch.setattr(observation, '_darwin_info', lambda pid: info)
    result = observation.observe_process(42, 7)
    assert result['rss_bytes'] is None and 'rss' in result['errors']


@pytest.mark.parametrize('count', [0, -1, 136, 231, 233, 232])
def test_native_checks_result_size_and_declares_function_abi(monkeypatch, count):
    class Query:
        def __call__(self, pid, flavor, arg, buffer, size):
            assert (pid, flavor, arg, size) == (42, 2, 0, 232)
            ctypes.memmove(buffer, ctypes.byref(native_info()), 232)
            ctypes.set_errno(errno.EPERM if count == 0 else 0)
            return count
    query = Query()
    class Library:
        proc_pidinfo = query
    def library(path, *, use_errno):
        assert path == '/usr/lib/libproc.dylib' and use_errno
        return Library()
    monkeypatch.setattr(observation.ctypes, 'CDLL', library)
    if count == 232:
        assert observation._darwin_info(42).task.resident_size == 16384
    else:
        with pytest.raises(OSError, match=f'{count}/232'):
            observation._darwin_info(42)
    assert query.restype is ctypes.c_int
    assert query.argtypes == [ctypes.c_int, ctypes.c_int, ctypes.c_uint64, ctypes.c_void_p, ctypes.c_int]


def test_permission_error_is_retried_not_cached(monkeypatch):
    monkeypatch.setattr(observation.sys, 'platform', 'darwin')
    attempts = []
    def query(pid):
        attempts.append(pid)
        if len(attempts) == 1:
            raise PermissionError('planted transient denial')
        return native_info()
    monkeypatch.setattr(observation, '_darwin_info', query)
    assert observation.observe_process(42, 7)['rss_bytes'] is None
    assert observation.observe_process(42, 7)['rss_bytes'] == 16384
    assert attempts == [42, 42]


def test_process_and_filesystem_observations_are_independent(tmp_path, monkeypatch):
    def native(pid, parent):
        assert (pid, parent) == (42, os.getpid())
        return dict(sample(), cpu_seconds=None, errors={'cpu': 'planted CPU failure'})
    monkeypatch.setattr(worker, 'observe_process', native)
    (tmp_path / 'lattice.sqlite3-wal').write_bytes(b'x' * 13)
    result = worker._observe(42)
    assert result['rss_bytes'] == 50 and result['cpu_seconds'] is None
    assert result['errors']['cpu'] == 'planted CPU failure'
    assert result['sampled_at']
    def forbidden(*args):
        pytest.fail('filesystem observation must not query a process')
    monkeypatch.setattr(worker, 'observe_process', forbidden)
    filesystem = worker._observe_filesystem(tmp_path, tmp_path)
    assert filesystem['free_bytes'] > 0 and filesystem['wal_bytes'] == 13
    assert filesystem['filesystem_sampled_at'] and filesystem['errors'] == {}


def test_unsupported_abi_refuses_before_query(monkeypatch):
    size = observation.ctypes.sizeof
    monkeypatch.setattr(observation.ctypes, 'sizeof', lambda kind: 233 if kind is observation._TaskAllInfo else size(kind))
    def forbidden(*args, **kwargs):
        pytest.fail('unsupported ABI must not reach the native function')
    monkeypatch.setattr(observation.ctypes, 'CDLL', forbidden)
    with pytest.raises(OSError, match='unsupported libproc'):
        observation._darwin_info(42)


def test_single_flight_hang_close_and_late_result():
    entered, release, returned = threading.Event(), threading.Event(), threading.Event()
    calls = []
    def blocked():
        calls.append(1)
        entered.set()
        assert release.wait(2)
        returned.set()
        return sample()
    flight = observation.ObservationFlight(blocked)
    try:
        flight.start(10)
        assert entered.wait(1)
        for now in range(11, 20):
            flight.start(now)
            assert flight.take() is None
        started = time.monotonic()
        flight.close()
        assert time.monotonic() - started < 0.1
        release.set()
        assert returned.wait(1)
        flight.start(20)
        assert flight.take() is None and calls == [1]
    finally:
        release.set()


def test_worker_limit_legacy_decode_and_request_binding(tmp_path, monkeypatch):
    limits = worker.WorkerLimits(wall_seconds=20)
    old = asdict(limits)
    old.pop('rss_freshness_seconds')
    assert worker.WorkerLimits(**old).rss_freshness_seconds == 6
    assert asdict(limits)['rss_freshness_seconds'] == 6
    for value in (0, -1, True, float('nan'), float('inf')):
        with pytest.raises(ValueError, match='rss_freshness_seconds'):
            worker.WorkerLimits(wall_seconds=20, rss_freshness_seconds=value)
    # Existing code binding includes the new imported observation module.
    code = worker._code()
    assert str(Path(observation.__file__).resolve()) in code
    request = {'code': code, 'python': {'executable': sys.executable, 'version': sys.version,
                                      'sqlite': worker.sqlite3.sqlite_version}}
    monkeypatch.setattr(worker, '_code', lambda: dict(code, changed='0'))
    with pytest.raises(OSError, match='binding changed'):
        worker._check_binding(request)


@pytest.mark.skipif(os.environ.get('LATTICE_QUALIFY_NATIVE_RSS') != '1', reason='explicit native qualification only')
def test_native_owned_child_rss(tmp_path):
    """Only an owned idle synthetic child; no service, database or backup."""
    child_code = '''
import select, sys, time
memory = bytearray(16 * 1024 * 1024)
print(time.process_time(), flush=True)
while select.select([sys.stdin], [], [], 5)[0]:
    command = sys.stdin.readline()
    if not command: break
    memory.extend(bytearray(64 * 1024 * 1024))
    started = time.process_time()
    while time.process_time() - started < 0.1: pass
    print(time.process_time(), flush=True)
'''
    process = subprocess.Popen([sys.executable, '-c', child_code], stdin=subprocess.PIPE,
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    values, durations = [], []
    try:
        cpu_before = float(process.stdout.readline())
        for index in range(20):
            if index == 10:
                process.stdin.write('grow\n')
                process.stdin.flush()
                cpu_after = float(process.stdout.readline())
            started = time.monotonic()
            value = observation.observe_process(process.pid, os.getpid())
            durations.append(time.monotonic() - started)
            values.append(value)
            assert value['rss_bytes'] is not None and value['rss_bytes'] > 0, value
            time.sleep(0.01)
        assert min(v['rss_bytes'] for v in values[10:]) > max(v['rss_bytes'] for v in values[:10]) + 32 * 1024 * 1024
        assert all(v['process_identity'] == values[0]['process_identity'] for v in values)
        # Independent child process_time oracle rejects a wrong Mach timebase.
        assert values[10]['cpu_seconds'] - values[0]['cpu_seconds'] == pytest.approx(cpu_after - cpu_before, abs=0.02)
    finally:
        process.stdin.close()
        process.wait(timeout=6)
        print('NATIVE_RSS_MEASUREMENTS', json.dumps({'samples': values, 'seconds': durations}))
    assert observation.observe_process(process.pid, os.getpid())['rss_bytes'] is None
