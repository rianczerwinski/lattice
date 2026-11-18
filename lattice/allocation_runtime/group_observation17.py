"""Bounded Darwin owned-group observation; never process/signaling authority.

SDK libproc.h proc_listpids(PROC_PGRP_ONLY=2) and proc_pidinfo;
BSD/task layouts come unchanged from the qualified worker adapter.
"""
import ctypes
import os
import sys
import threading
import time
from .backup_observation import _BSDInfo, _darwin_info, ObservationFlight

MAX_MEMBERS = 4096  # 16 KiB fixed PID buffer; saturation refuses, never truncates.
FRESHNESS = 6.0  # Same elapsed-monotonic policy as the canonical backup worker.


def library():
    if sys.platform != 'darwin':
        raise OSError('Darwin group observation required')
    return ctypes.CDLL('/usr/lib/libproc.dylib', use_errno=True)


def group_pids(pgid):
    query = library().proc_listpids
    query.argtypes = [ctypes.c_uint32, ctypes.c_uint32, ctypes.c_void_p, ctypes.c_int]
    query.restype = ctypes.c_int
    buffer = (ctypes.c_int * MAX_MEMBERS)()
    ctypes.set_errno(0)
    count = query(2, pgid, buffer, ctypes.sizeof(buffer))
    error = ctypes.get_errno()
    if count < 0 or (count == 0 and error) or count >= ctypes.sizeof(buffer) or count % ctypes.sizeof(ctypes.c_int):
        raise OSError(error, f'invalid/saturated proc_listpids result: {count}')
    pids = list(buffer[:count // ctypes.sizeof(ctypes.c_int)])
    if any(pid <= 0 for pid in pids) or len(pids) != len(set(pids)):
        raise OSError('invalid/duplicate native group PID')
    return set(pids)


def bsd_info(pid):
    if ctypes.sizeof(_BSDInfo) != 136 or _BSDInfo.start_sec.offset != 120:
        raise OSError('unsupported BSD ABI')
    query = library().proc_pidinfo
    query.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_uint64, ctypes.c_void_p, ctypes.c_int]
    query.restype = ctypes.c_int
    value = _BSDInfo()
    ctypes.set_errno(0)
    count = query(pid, 3, 0, ctypes.byref(value), ctypes.sizeof(value))
    if count != ctypes.sizeof(value):
        raise OSError(ctypes.get_errno(), f'BSD observation returned {count}/136 bytes')
    return value


def identity(info, pid, pgid):
    if (info.pid != pid or info.pgid != pgid or info.start_sec <= 0
            or not 0 <= info.start_usec < 1000000):
        raise OSError('group member identity changed/unavailable')
    return [pid, pgid, info.start_sec, info.start_usec]


def observe_group(pgid):
    """Partial readings retain known excess, but never qualify aggregate freshness.

    Membership is a sampled set, not an atomic kernel aggregate. Rechecking it
    detects births/exits during traversal; PID/start checks reject reuse.
    """
    rows, errors = [], []
    try:
        pids = group_pids(pgid)
        for pid in sorted(pids):
            try:
                bsd = bsd_info(pid)
                before = identity(bsd, pid, pgid)
                if bsd.status == 5:  # SDK sys/proc.h SZOMB: accounted, not live.
                    rss, state = 0, 'Z'
                else:
                    info = _darwin_info(pid)
                    if identity(info.bsd, pid, pgid) != before:
                        raise OSError('group member start identity changed')
                    rss, state = int(info.task.resident_size), str(info.bsd.status)
                    if rss <= 0:
                        raise OSError('live native resident size unavailable')
                rows.append(dict(pid=pid, ppid=int(bsd.ppid), pgid=pgid,
                                 rss_bytes=rss, state=state, identity=before))
            except OSError as error:
                errors.append(f'{pid}: {error}')
        if group_pids(pgid) != pids:
            errors.append('group membership changed during observation')
    except OSError as error:
        errors.append(str(error))
    return dict(processes=rows, errors=errors)


def process_sample(pgid):
    """Fresh bounded final liveness only; a timeout/error never means empty."""
    ready, box = threading.Event(), {}
    def query():
        try:
            # Liveness needs no task/RSS queries. Zombies remain visible.
            rows = []
            for pid in sorted(group_pids(pgid)):
                value = bsd_info(pid)
                identity(value, pid, pgid)
                rows.append(dict(pid=pid, pgid=pgid, state='Z' if value.status == 5 else str(value.status)))
            box['rows'] = rows
        except Exception as error:
            box['error'] = error
        finally:
            ready.set()
    threading.Thread(target=query, daemon=True, name='final-group-liveness').start()
    if not ready.wait(2):
        raise TimeoutError('final native group liveness unavailable after 2 seconds')
    if 'error' in box:
        raise box['error']
    return box['rows']


class GroupMonitor:
    def __init__(self, pgid, started, rss_limit, *, observe=observe_group, cadence=1.0):
        self.pgid, self.started, self.rss_limit = pgid, started, rss_limit
        self.cadence = min(cadence, FRESHNESS / 3)
        self.flight = ObservationFlight(lambda: observe(pgid))
        self.last_good = None
        self.last_attempt = None
        self.current = dict(processes=None, errors=['initial native observation pending'])
        self.identity = None
        self.sequence = 0

    def tick(self, now):
        result = self.flight.take()
        if result is not None:
            began, value = result
            rows = value.get('processes')
            errors = value.get('errors') or []
            self.current = dict(processes=rows, errors=errors, sampled_monotonic=began)
            self.sequence += 1
            if rows is not None:
                if sum(row['rss_bytes'] for row in rows) > self.rss_limit:
                    return 'sampled_process_group_rss'
                guardian = next((row for row in rows if row['pid'] == self.pgid and 'Z' not in row['state']), None)
                if guardian is None:
                    errors = [*errors, 'guardian_identity_lost']
                elif self.identity is not None and guardian['identity'] != self.identity:
                    errors = [*errors, 'guardian_identity_changed']
                elif not errors:
                    self.identity = guardian['identity']
                    self.last_good = dict(sampled_monotonic=began, processes=rows,
                                          group_rss_bytes=sum(row['rss_bytes'] for row in rows))
                self.current['errors'] = errors
        since = self.started if self.last_good is None else self.last_good['sampled_monotonic']
        if now - since >= FRESHNESS:
            return 'process_observation_expired'
        if self.last_attempt is None or now - self.last_attempt >= self.cadence:
            if self.flight.pending is None:
                self.flight.start(now)
                self.last_attempt = now
        return None

    def status(self, now):
        since = self.started if self.last_good is None else self.last_good['sampled_monotonic']
        age = now - since
        pending = self.flight.pending
        return dict(**self.current, last_good=self.last_good, age_seconds=age,
                    max_age_seconds=FRESHNESS, sequence=self.sequence,
                    state=('expired' if age >= FRESHNESS else 'initializing' if self.last_good is None else
                           'degraded' if self.current['errors'] or (pending and now-pending['started'] >= self.cadence) else 'healthy'),
                    pending_seconds=None if pending is None else now-pending['started'])

    def complete_after(self, exited_at):
        return (self.last_good is not None and not self.current['errors']
                and self.last_good['sampled_monotonic'] >= exited_at)

    def close(self):
        self.flight.close()
