"""Direct-child observations, never process ownership or signalling authority.

Darwin ABI: SDK libproc.h proc_pidinfo and sys/proc_info.h
PROC_PIDTASKALLINFO (2), proc_bsdinfo and proc_taskinfo. RSS is bytes;
task CPU totals use Mach absolute time, converted by mach_timebase_info.
No subprocess or process enumeration.
"""
from __future__ import annotations

import ctypes
import os
from pathlib import Path
import sys
import threading


class _BSDInfo(ctypes.Structure):
    _fields_ = [(name, ctypes.c_uint32) for name in (
        'flags', 'status', 'xstatus', 'pid', 'ppid', 'uid', 'gid', 'ruid',
        'rgid', 'svuid', 'svgid', 'reserved')]
    _fields_ += [('comm', ctypes.c_char * 16), ('name', ctypes.c_char * 32)]
    _fields_ += [(name, ctypes.c_uint32) for name in (
        'nfiles', 'pgid', 'pjobc', 'tdev', 'tpgid')]
    _fields_ += [('nice', ctypes.c_int32), ('start_sec', ctypes.c_uint64),
                 ('start_usec', ctypes.c_uint64)]


class _TaskInfo(ctypes.Structure):
    _fields_ = [(name, ctypes.c_uint64) for name in (
        'virtual_size', 'resident_size', 'total_user', 'total_system',
        'threads_user', 'threads_system')]
    _fields_ += [(name, ctypes.c_int32) for name in (
        'policy', 'faults', 'pageins', 'cow_faults', 'messages_sent',
        'messages_received', 'syscalls_mach', 'syscalls_unix', 'csw',
        'threadnum', 'numrunning', 'priority')]


class _TaskAllInfo(ctypes.Structure):
    _fields_ = [('bsd', _BSDInfo), ('task', _TaskInfo)]


def _darwin_info(pid):
    # Fail closed on an unsupported layout; never read a short/failed buffer.
    if (ctypes.sizeof(_BSDInfo), ctypes.sizeof(_TaskInfo), ctypes.sizeof(_TaskAllInfo),
        _BSDInfo.pid.offset, _BSDInfo.start_sec.offset, _TaskAllInfo.task.offset,
        _TaskInfo.resident_size.offset) != (136, 96, 232, 12, 120, 136, 8):
        raise OSError('unsupported libproc task-info ABI')
    libproc = ctypes.CDLL('/usr/lib/libproc.dylib', use_errno=True)
    query = libproc.proc_pidinfo
    query.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_uint64, ctypes.c_void_p, ctypes.c_int]
    query.restype = ctypes.c_int
    info = _TaskAllInfo()
    ctypes.set_errno(0)
    count = query(pid, 2, 0, ctypes.byref(info), ctypes.sizeof(info))
    if count != ctypes.sizeof(info):
        error = ctypes.get_errno()
        raise OSError(error, f'proc_pidinfo returned {count}/{ctypes.sizeof(info)} bytes: {os.strerror(error)}')
    return info


def _cpu_seconds(user, system, ticks):
    return (int(user) + int(system)) / ticks


def _darwin_ticks_per_second():
    # mach/mach_time.h. Apple Silicon's timebase need not be 1ns per tick.
    class Timebase(ctypes.Structure):
        _fields_ = [('numer', ctypes.c_uint32), ('denom', ctypes.c_uint32)]
    query = ctypes.CDLL('/usr/lib/libSystem.B.dylib').mach_timebase_info
    query.argtypes = [ctypes.POINTER(Timebase)]
    query.restype = ctypes.c_int
    value = Timebase()
    status = query(ctypes.byref(value))
    if status != 0 or value.numer == 0 or value.denom == 0:
        raise OSError(f'Mach CPU timebase unavailable: status={status}')
    return 1000000000 * value.denom / value.numer


def observe_process(pid, parent_pid):
    """Observe only the caller's selected child; failures remain current data.

    The supervisor checks its Popen lifetime before consuming this result and
    pins the start identity across samples. This adapter never reaps a child.
    """
    result = {'rss_bytes': None, 'cpu_seconds': None, 'process_identity': None, 'errors': {}}
    try:
        if sys.platform == 'darwin':
            info = _darwin_info(pid)
            if info.bsd.pid != pid or info.bsd.ppid != parent_pid:
                raise OSError('native observation is not the selected direct child')
            if info.bsd.start_sec <= 0 or not 0 <= info.bsd.start_usec < 1000000:
                raise OSError('native child start identity unavailable')
            identity = [pid, parent_pid, info.bsd.start_sec, info.bsd.start_usec]
            rss = info.task.resident_size
            user, system = info.task.total_user, info.task.total_system
        elif sys.platform.startswith('linux'):
            # proc_pid_stat(5): comm may contain spaces and closing parentheses.
            raw = Path(f'/proc/{pid}/stat').read_text()
            fields = raw[raw.rindex(')') + 2:].split()
            if int(raw.split(' ', 1)[0]) != pid or int(fields[1]) != parent_pid:
                raise OSError('procfs observation is not the selected direct child')
            identity = [pid, parent_pid, int(fields[19])]
            rss = int(fields[21]) * os.sysconf('SC_PAGE_SIZE')
            user, system = fields[11], fields[12]
        else:
            raise OSError('native direct-child observation unavailable on this platform')
        if rss <= 0:
            raise OSError('live child resident size unavailable (nonpositive native result)')
        result.update(rss_bytes=rss, process_identity=identity)
    except (OSError, ValueError, IndexError, AttributeError) as error:
        result['errors']['rss'] = f'{type(error).__name__}: {error}'
        result['errors']['cpu'] = 'process observation unavailable'
        return result
    try:
        ticks = _darwin_ticks_per_second() if sys.platform == 'darwin' else os.sysconf('SC_CLK_TCK')
        result['cpu_seconds'] = _cpu_seconds(user, system, ticks)
    except (OSError, AttributeError, ValueError, TypeError, ZeroDivisionError, OverflowError) as error:
        result['errors']['cpu'] = f'{type(error).__name__}: {error}'
    return result


class ObservationFlight:
    """At most one observation in flight; a stuck call cannot block supervision.

    The daemon has no Popen, signalling, or file-writing authority. close never
    joins it. Late results are discarded, and a hung call cannot spawn retries.
    """
    def __init__(self, observe):
        self.observe = observe
        self.pending = None
        self.closed = False

    def start(self, now):
        if self.closed or self.pending is not None:
            return
        ready = threading.Event()
        slot = {'started': now, 'ready': ready, 'result': None}
        self.pending = slot

        def run():
            try:
                slot['result'] = self.observe()
            except Exception as error:
                slot['result'] = {'rss_bytes': None, 'cpu_seconds': None,
                    'free_bytes': None, 'wal_bytes': None,
                    'errors': {'observation': f'{type(error).__name__}: {error}'}}
            finally:
                ready.set()

        threading.Thread(target=run, name='backup-observation', daemon=True).start()

    def take(self):
        slot = self.pending
        if self.closed or slot is None or not slot['ready'].is_set():
            return None
        self.pending = None
        return slot['started'], slot['result']

    def close(self):
        self.closed = True
        self.pending = None


class RSSFreshness:
    """Elapsed time since a successful sample began, scoped to one owned child."""
    def __init__(self, started, max_age, pid, attempt_id):
        self.started = started
        self.max_age = max_age
        self.pid = pid
        self.attempt_id = attempt_id
        self.identity = None
        self.last_good = None

    def accept(self, sample, sampled_monotonic):
        rss = sample['rss_bytes']
        identity = sample.get('process_identity')
        if rss is not None:
            if (type(rss) is not int or rss <= 0 or not identity or identity[0] != self.pid
                    or (self.identity is not None and identity != self.identity)):
                sample['rss_bytes'] = None
                sample['cpu_seconds'] = None
                sample['errors']['rss'] = 'invalid RSS value or changed child start identity'
            else:
                self.identity = identity
                self.last_good = {'rss_bytes': rss, 'sampled_monotonic': sampled_monotonic,
                                  'sampled_at': sample.get('sampled_at'), 'process_identity': identity}

    def status(self, now, sample, pending_since=None):
        age = None if self.last_good is None else max(0, now - self.last_good['sampled_monotonic'])
        expired = now - (self.started if self.last_good is None else self.last_good['sampled_monotonic']) >= self.max_age
        state = ('expired' if expired else 'initializing' if self.last_good is None else
                 'degraded' if sample.get('rss_bytes') is None else 'healthy')
        return {'state': state, 'age_seconds': age, 'max_age_seconds': self.max_age,
                'last_good': self.last_good, 'child_pid': self.pid, 'attempt_id': self.attempt_id,
                'pending_seconds': None if pending_since is None else max(0, now - pending_since),
                'scope': 'sampled direct child only; excludes native restic and other descendants; no hard aggregate RSS cap'}
