"""Production libproc classification with controlled syscall replies.

The separate SDK/owned-child probe establishes native behavior. These checks
preserve denial, truncation and live-process refusals without native signals.
"""
import ctypes
from types import SimpleNamespace

import pytest

from lattice import backup_observation as observation


def adapter(monkeypatch, *, status=5, count=None, error=0, returned_pid=123):
    value = observation.DarwinDescriptors.__new__(observation.DarwinDescriptors)
    calls = []

    def query(pid, flavor, argument, pointer, size):
        assert (pid, flavor, argument, size) == (123, 3, 1, 136)
        calls.append((pid, flavor, argument))
        info = pointer._obj
        info.pid, info.pgid = returned_pid, 120
        info.start_sec, info.start_usec, info.status = 101, 2, status
        ctypes.set_errno(error)
        return size if count is None else count

    def exists(pid, signal):
        assert (pid, signal) == (123, 0)

    value.lib = SimpleNamespace(proc_pidinfo=query)
    monkeypatch.setattr(observation.os, 'kill', exists)
    return value, calls


@pytest.mark.parametrize('status,expected', [(5, True), (1, False), (2, False), (3, False), (4, False), (99, False)])
def test_exit_confirmation_distinguishes_zombie_from_live_states(monkeypatch, status, expected):
    value, calls = adapter(monkeypatch, status=status)
    assert value.exited(123) is expected
    assert calls == [(123, 3, 1)]


@pytest.mark.parametrize('count,error', [(1, 3), (0, 1), (0, 9)])
def test_failed_or_short_inclusive_read_never_confirms_exit(monkeypatch, count, error):
    value, _ = adapter(monkeypatch, count=count, error=error)
    with pytest.raises(OSError):
        value.exited(123)


def test_inclusive_esrch_with_existing_pid_remains_unconfirmed(monkeypatch):
    value, _ = adapter(monkeypatch, count=0, error=3)
    assert value.exited(123) is False


def test_returned_pid_mismatch_is_not_exit_evidence(monkeypatch):
    value, _ = adapter(monkeypatch, returned_pid=999)
    with pytest.raises(OSError, match='identity'):
        value.exited(123)


def test_absence_and_denial_keep_their_distinct_meaning(monkeypatch):
    value, calls = adapter(monkeypatch)

    def missing(pid, signal):
        raise ProcessLookupError(3, 'independent absence')

    monkeypatch.setattr(observation.os, 'kill', missing)
    assert value.exited(123) is True
    assert calls == []

    def denied(pid, signal):
        raise PermissionError(1, 'independent denial')

    monkeypatch.setattr(observation.os, 'kill', denied)
    with pytest.raises(PermissionError):
        value.exited(123)
    assert calls == []


def test_whole_census_accepts_only_independently_confirmed_zombie(monkeypatch):
    value, _ = adapter(monkeypatch)
    inclusive = value.lib.proc_pidinfo

    def query(pid, flavor, argument, pointer, size):
        if argument == 0:
            ctypes.set_errno(3)
            return 0
        return inclusive(pid, flavor, argument, pointer, size)

    value.lib.proc_pidinfo = query
    value.group = lambda group: {123}
    result = observation.observe_group_descriptors(120, query=value)
    assert result['files'] == result['processes'] == []
    assert result['confirmed_departures'][0]['pid'] == 123
    assert result['confirmed_departures'][0]['exit_confirmed'] is True
