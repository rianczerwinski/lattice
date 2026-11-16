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
            except DescriptorTopologyInvalidation as error:
                slot['result'] = {'topology_invalidation': error}
            except Exception as error:
                slot['result'] = {'rss_bytes': None, 'cpu_seconds': None,
                    'free_bytes': None, 'wal_bytes': None,
                    'errors': {'observation': f'{type(error).__name__}: {error}'},
                    'partial_measurement': getattr(error, 'partial_measurement', None),
                    'observation_error': dict(error_type=type(error).__name__,
                        message=str(error), errno=getattr(error, 'errno', None),
                        context=getattr(error, 'observation_context', None))}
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


# SDK sys/proc_info.h: fixed-width vinfo_stat, proc_fdinfo and vnode_fdinfo.
# abi_check.c in the qualification packet checks every consumed offset against
# the installed SDK. This extends the existing libproc observer, not authority.
class _FDInfo(ctypes.Structure):
    _fields_ = [('fd', ctypes.c_int32), ('kind', ctypes.c_uint32)]


class _VinfoStat(ctypes.Structure):
    _fields_ = [('dev', ctypes.c_uint32), ('mode', ctypes.c_uint16),
                ('nlink', ctypes.c_uint16), ('ino', ctypes.c_uint64),
                ('uid', ctypes.c_uint32), ('gid', ctypes.c_uint32)]
    _fields_ += [(name, ctypes.c_int64) for name in (
        'atime', 'atimensec', 'mtime', 'mtimensec', 'ctime', 'ctimensec',
        'birthtime', 'birthtimensec', 'size', 'blocks')]
    _fields_ += [('blksize', ctypes.c_int32), ('flags', ctypes.c_uint32),
                ('generation', ctypes.c_uint32), ('rdev', ctypes.c_uint32),
                ('spare', ctypes.c_int64 * 2)]


class _FileInfo(ctypes.Structure):
    _fields_ = [('openflags', ctypes.c_uint32), ('status', ctypes.c_uint32),
                ('offset', ctypes.c_int64), ('kind', ctypes.c_int32),
                ('guardflags', ctypes.c_uint32)]


class _VnodeInfo(ctypes.Structure):
    _fields_ = [('stat', _VinfoStat), ('kind', ctypes.c_int32),
                ('pad', ctypes.c_int32), ('fsid', ctypes.c_int32 * 2)]


class _VnodeFDInfo(ctypes.Structure):
    _fields_ = [('file', _FileInfo), ('vnode', _VnodeInfo)]


# SDK sys/proc_info.h proc_regioninfo and proc_regionwithpathinfo. All consumed
# offsets are checked before a query. Native fixture qualification is separate.
class _RegionInfo(ctypes.Structure):
    _fields_ = [(name, ctypes.c_uint32) for name in (
        'protection', 'max_protection', 'inheritance', 'flags')]
    _fields_ += [('offset', ctypes.c_uint64)]
    _fields_ += [(name, ctypes.c_uint32) for name in (
        'behavior', 'user_wired_count', 'user_tag', 'pages_resident',
        'pages_shared_now_private', 'pages_swapped_out', 'pages_dirtied',
        'ref_count', 'shadow_depth', 'share_mode', 'private_pages_resident',
        'shared_pages_resident', 'obj_id', 'depth')]
    _fields_ += [('address', ctypes.c_uint64), ('size', ctypes.c_uint64)]


class _VnodePathInfo(ctypes.Structure):
    _fields_ = [('vnode', _VnodeInfo), ('path', ctypes.c_char * 1024)]


class _RegionPathInfo(ctypes.Structure):
    _fields_ = [('region', _RegionInfo), ('vnodepath', _VnodePathInfo)]


def _region_abi():
    if (ctypes.sizeof(_RegionInfo), ctypes.sizeof(_RegionPathInfo),
            _RegionInfo.address.offset, _RegionInfo.size.offset,
            _RegionPathInfo.vnodepath.offset, ctypes.sizeof(_VnodeInfo),
            _VnodeInfo.stat.offset) != (96, 1272, 80, 88, 96, 152, 0):
        raise OSError('unsupported libproc region ABI')


def _vnode_row(info):
    row = {name: int(getattr(info, name)) for name in (
        'dev', 'ino', 'mode', 'nlink', 'birthtime', 'birthtimensec',
        'size', 'blocks', 'generation', 'mtime', 'mtimensec')}
    row['dev'] = ctypes.c_int32(row['dev']).value
    return row


def _merge_unlinked(files, old, row):
    """One backing allocation despite FD aliases or multiple VM regions."""
    import stat
    if old['mode'] != row['mode']:
        raise OSError('native allocation mode changed')
    if not stat.S_ISREG(row['mode']) or (old['nlink'] != 0 and row['nlink'] != 0):
        return False
    if row['nlink'] != 0:
        raise OSError('native unlink state changed')
    if (row['ino'] <= 0 or row['birthtime'] <= 0 or
            not 0 <= row['birthtimensec'] < 1000000000 or
            min(old['size'], row['size'], old['blocks'], row['blocks']) < 0):
        raise OSError('native mapped allocation unavailable')
    observed = dict(row, logical_bytes=max(old['size'], row['size']),
                    allocated_bytes=max(old['blocks'], row['blocks']) * 512)
    key = _descriptor_key(row)
    previous = files.get(key)
    if previous is not None:
        observed['logical_bytes'] = max(previous['logical_bytes'], observed['logical_bytes'])
        observed['allocated_bytes'] = max(previous['allocated_bytes'], observed['allocated_bytes'])
    files[key] = observed
    if len(files) > 8192:
        raise OSError('native allocation aggregate bound exceeded')
    return True


class DarwinDescriptors:
    """Metadata only; fixed buffers, exact return sizes and no path reopening."""
    max_members = 4096
    max_fds = 8192

    def __init__(self):
        if sys.platform != 'darwin':
            raise OSError('Darwin native descriptor observation required')
        if (ctypes.sizeof(_BSDInfo), ctypes.sizeof(_FDInfo),
                ctypes.sizeof(_VinfoStat), ctypes.sizeof(_VnodeFDInfo),
                _VinfoStat.birthtime.offset, _VinfoStat.blocks.offset,
                _VnodeFDInfo.vnode.offset, _BSDInfo.status.offset) != (136, 8, 136, 176, 72, 96, 24, 4):
            raise OSError('unsupported libproc descriptor ABI')
        self.mapping_diagnostics = []
        self.mapping_diagnostics_total = 0
        self.mapping_diagnostics_bytes = 2  # Serialized empty list.
        self.lib = ctypes.CDLL('/usr/lib/libproc.dylib', use_errno=True)
        self.lib.proc_listpids.argtypes = [ctypes.c_uint32, ctypes.c_uint32, ctypes.c_void_p, ctypes.c_int]
        self.lib.proc_listpids.restype = ctypes.c_int
        self.lib.proc_pidinfo.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_uint64, ctypes.c_void_p, ctypes.c_int]
        self.lib.proc_pidinfo.restype = ctypes.c_int
        self.lib.proc_pidfdinfo.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_int, ctypes.c_void_p, ctypes.c_int]
        self.lib.proc_pidfdinfo.restype = ctypes.c_int

    def mappings(self, pid, budget):
        """Bounded backing-vnode walk; paths and region lengths are not charges.

        Exact zero/EINVAL after a nonempty walk is only an enumeration-end
        candidate. The caller still fences the process incarnation and the
        two lsof censuses. No other failed/short query completes a walk.
        """
        import stat
        _region_abi()
        cursor = 0
        for index in range(8192):
            budget()
            value = _RegionPathInfo()
            ctypes.set_errno(0)
            count = self.lib.proc_pidinfo(pid, 8, cursor, ctypes.byref(value), ctypes.sizeof(value))
            error = ctypes.get_errno()
            budget()
            if count == 0 and error == 22 and index:
                return
            if count != ctypes.sizeof(value):
                raise OSError(error, f'native mapped metadata unavailable/short: pid={pid}, address={cursor}, bytes={count}/{ctypes.sizeof(value)}')
            region = value.region
            end = region.address + region.size
            if not region.size or region.address < cursor or end <= cursor or end >= 2**64:
                raise OSError('native mapped region incomplete/nonprogressing')
            if region.flags & 1:  # PROC_REGION_SUBMAP supplies no backing-vnode authority.
                # Diagnostics are a sample, never an accounting admission gate.
                # At most 16 records/4096 serialized bytes across all walks.
                self.mapping_diagnostics_total += 1
                if len(self.mapping_diagnostics) < 16:
                    import json
                    record = dict(pid=pid, address=int(region.address), size=int(region.size),
                                  flags=int(region.flags), state='unmeasured-submap')
                    added = len(json.dumps(record).encode('ascii')) + (2 if self.mapping_diagnostics else 0)
                    if self.mapping_diagnostics_bytes + added <= 4096:
                        self.mapping_diagnostics.append(record)
                        self.mapping_diagnostics_bytes += added
                cursor = end
                continue
            row = _vnode_row(value.vnodepath.vnode.stat)
            # Anonymous/linked regions do not carry unlinked allocation. Every
            # lsof txt/mem row must independently match measured holders below.
            if stat.S_ISREG(row['mode']) and row['nlink'] == 0:
                yield (int(region.address), int(region.size), int(region.offset)), row
            cursor = end
        raise OSError('native mapped region bound exceeded')

    def group(self, pgid):
        values = (ctypes.c_int * self.max_members)()
        ctypes.set_errno(0)
        count = self.lib.proc_listpids(2, pgid, values, ctypes.sizeof(values))  # PROC_PGRP_ONLY
        error = ctypes.get_errno()
        if count < 0 or (count == 0 and error) or count >= ctypes.sizeof(values) or count % 4:
            raise OSError(error, 'native group enumeration failed/short/saturated')
        pids = list(values[:count // 4])
        if any(p <= 0 for p in pids) or len(set(pids)) != len(pids):
            raise OSError('native group PID set invalid')
        if not pids:
            try:
                os.killpg(pgid, 0)
            except ProcessLookupError:
                pass
            else:
                raise OSError('empty native census contradicts live group')
        return set(pids)

    def exited(self, pid):
        # Signal 0 checks PID existence, including unreaped zombies. XNU's
        # PROC_PIDTBSDINFO accepts arg=1 to include zombies (proc_info.c).
        # Confirm SZOMB through that checked ABI; ESRCH/denial alone is not zero
        # resource use. This observes exit without reaping another owner's child.
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return True
        value = _BSDInfo()
        ctypes.set_errno(0)
        count = self.lib.proc_pidinfo(pid, 3, 1, ctypes.byref(value), ctypes.sizeof(value))
        if count != ctypes.sizeof(value):
            error = ctypes.get_errno()
            if count == 0 and error == 3:
                return False  # Still unconfirmed; the enclosing census retries.
            raise OSError(error, f'native exit identity unavailable/short: pid={pid}, bytes={count}')
        if value.pid != pid or value.start_sec <= 0 or value.start_usec >= 1000000:
            raise OSError('native exit identity changed')
        return value.status == 5  # SDK sys/proc.h SZOMB: exited, awaiting collection.

    def process(self, pid, pgid):
        value = _BSDInfo()
        ctypes.set_errno(0)
        count = self.lib.proc_pidinfo(pid, 3, 0, ctypes.byref(value), ctypes.sizeof(value))
        if count != ctypes.sizeof(value):
            error = ctypes.get_errno()
            if count != 0 or error != 3:  # ESRCH only, never denial or short data.
                raise OSError(error, f'native process identity unavailable/short: pid={pid}, bytes={count}')
            raise DescriptorReadUnavailable(error,
                f'native process identity unavailable: pid={pid}, bytes={count}/{ctypes.sizeof(value)}')
        if value.pid != pid or value.pgid != pgid or value.start_sec <= 0 or value.start_usec >= 1000000:
            raise OSError('native process identity changed')
        return [pid, pgid, int(value.start_sec), int(value.start_usec)]

    def descriptors(self, pid):
        values = (_FDInfo * self.max_fds)()
        ctypes.set_errno(0)
        count = self.lib.proc_pidinfo(pid, 1, 0, values, ctypes.sizeof(values))  # PROC_PIDLISTFDS
        # A zero response may mean denial/exit, not an empty list. BSD identity
        # and an exact second enumeration do not disambiguate every API error.
        if count <= 0:
            if count != 0 or ctypes.get_errno() != 3:
                raise OSError(ctypes.get_errno(), f'native FD enumeration denied/invalid: pid={pid}, bytes={count}')
            raise DescriptorReadUnavailable(ctypes.get_errno(),
                f'native FD enumeration unavailable: pid={pid}, bytes={count}')
        if count >= ctypes.sizeof(values) or count % ctypes.sizeof(_FDInfo):
            raise OSError('native FD enumeration unavailable/short/saturated')
        rows = [(int(v.fd), int(v.kind)) for v in values[:count // ctypes.sizeof(_FDInfo)]]
        if any(fd < 0 for fd, _ in rows) or len({fd for fd, _ in rows}) != len(rows):
            raise OSError('native FD set invalid')
        return dict(rows)

    def vnode(self, pid, fd):
        value = _VnodeFDInfo()
        ctypes.set_errno(0)
        count = self.lib.proc_pidfdinfo(pid, fd, 1, ctypes.byref(value), ctypes.sizeof(value))
        if count != ctypes.sizeof(value):
            error = ctypes.get_errno()
            if count != 0 or error not in (3, 9):  # ESRCH / EBADF require confirmation below.
                raise OSError(error, f'native vnode metadata unavailable/short: pid={pid}, fd={fd}, bytes={count}')
            raise DescriptorReadUnavailable(error,
                f'native vnode metadata unavailable/short: pid={pid}, fd={fd}, bytes={count}/{ctypes.sizeof(value)}')
        info = value.vnode.stat
        row = {name: int(getattr(info, name)) for name in (
            'dev', 'ino', 'mode', 'nlink', 'birthtime', 'birthtimensec',
            'size', 'blocks', 'generation', 'mtime', 'mtimensec')}
        row['dev'] = ctypes.c_int32(row['dev']).value
        return row


class DescriptorObserverState:
    """One process's observation history; raw diagnostic files are not authority.

    Attached observers keep independent histories. Persistent allocation/owner
    authority belongs to the existing ledger/catalog, not this sampled cache.
    """
    def __init__(self):
        self.pid = os.getpid()
        self.gate = threading.Lock()
        self.flights = {}
        self.history = {}  # Immutable encoded last-success snapshots only.


def descriptor_birth(row):
    # Match birth(os.stat_result) in the executing ledger. Python versions with
    # st_birthtime_ns use exact integer nanoseconds; older runtimes use seconds.
    # Historical ledger rows are never rewritten. Exact birth/generation are
    # separately fenced even where the legacy float representation collides.
    if hasattr(os.stat_result, 'st_birthtime_ns'):
        return str(row['birthtime'] * 1000000000 + row['birthtimensec'])
    return str(row['birthtime'] + row['birthtimensec'] * 1e-9)


def _descriptor_key(row):
    return (row['dev'], row['ino'], row['birthtime'], row['birthtimensec'], row['generation'])


def observe_group_descriptors(pgid, *, query=None, clock=None, expected_pids=(), mapping_pids=()):
    """A bounded sampled set, not an atomic kernel snapshot or a hard cap.

    Every PID/start, FD set and vnode identity is checked twice. An exit/reuse
    race invalidates this reading; a later stable empty group is explicit data.
    No error, short buffer or missing field is interpreted as zero allocation.
    An unavailable read with independently confirmed group departure invalidates
    the whole round; the wrapper retains metadata and the original retry clock.
    """
    import stat
    import time
    if type(pgid) is not int or pgid <= 1:
        raise OSError('invalid native process group')
    clock = time.monotonic if clock is None else clock
    began = clock()
    query = DarwinDescriptors() if query is None else query
    def budget():
        if clock() - began >= 2.0:
            raise TimeoutError('native descriptor measurement exceeded two seconds')
    pids = query.group(pgid)
    # lsof may have seen a member before our initial group census. Its absence
    # from that census alone cannot convert a live group escape into departure.
    if any(not query.exited(pid) for pid in set(expected_pids)-pids):
        raise OSError('native group departure without confirmed exit')
    processes, files, holders = [], {}, []
    departures = {}
    mapped_holders = set()
    mapping_measurements = set()
    def mapped(row):
        # Historical attribution is independent of current holder coverage.
        if _merge_unlinked(files, row, row):
            mapping_measurements.add((tuple(before), _descriptor_key(row)))
            if len(mapping_measurements) > 8192:
                raise OSError('native mapping measurement bound exceeded')
            return True
        return False
    mapped_first = {}
    mapping_pids = set(mapping_pids)
    if not mapping_pids <= pids:
        raise OSError("mapped reference process absent from native group")
    before, first = None, {}
    def partial_files():
        partial = list(files.values())
        for row in [*first.values(), *mapped_first.values()]:
            if stat.S_ISREG(row['mode']) and row['nlink'] == 0:
                partial.append(dict(row, logical_bytes=row['size'],
                                    allocated_bytes=row['blocks'] * 512))
        return partial
    def read(stage, call, *args):
        budget()
        try:
            return call(*args)
        except DescriptorReadUnavailable as error:
            budget()
            observed = query.group(pgid)
            budget()
            diagnostic = dict(pid=pid, stage=stage, process=before,
                cause=str(error), errno=error.errno, before=sorted(pids),
                after=sorted(observed), census_members=sorted(pids | observed | set(expected_pids)),
                confirmation_stage='group-census', exit_confirmed=None)
            if error.errno not in (3, 9):
                raise
            if pid not in observed or error.errno == 3:
                diagnostic['confirmation_stage'] = 'existence-probe'
                diagnostic['exit_confirmed'] = query.exited(pid)
                budget()
                if pid not in observed and not diagnostic['exit_confirmed']:
                    raise OSError('native group departure without confirmed exit') from error
                if not diagnostic['exit_confirmed']:
                    diagnostic['confirmation_stage'] = 'enumerated-esrch-pending'
            elif call == query.vnode and before is not None:
                # Numeric presence does not establish descriptor continuity.
                # Record the kind and pin the incarnation, then invalidate the
                # entire round even if the same FD number is still present.
                diagnostic['confirmation_stage'] = 'descriptor-confirmation'
                try:
                    confirmation_fds = query.descriptors(pid)
                    present = args[1] in confirmation_fds
                    diagnostic['fd_still_present'] = present
                    diagnostic['fd'] = args[1]
                    diagnostic['confirmed_kind'] = confirmation_fds.get(args[1])
                    diagnostic['confirmation_stage'] = 'process-confirmation'
                    current = query.process(pid, pgid)
                except DescriptorReadUnavailable as confirmation:
                    if confirmation.errno != 3:
                        raise
                    diagnostic.update(confirmation_cause=str(confirmation),
                                      confirmation_errno=confirmation.errno)
                else:
                    if current != before:
                        raise OSError('native process incarnation changed during confirmation') from error
                    diagnostic['confirmation_stage'] = ('same-incarnation-fd-pending' if present
                                                        else 'same-incarnation-fd-closed')
            else:
                raise
            raise DescriptorTopologyInvalidation('native descriptor read pending full census',
                diagnostic=diagnostic, files=partial_files(),
                processes=[*processes, *([] if before is None else [before])]) from error
        except OSError as error:
            # Preserve the denied read's position; denial is never topology retry.
            error.observation_context = dict(stage=stage, pid=pid, pgid=pgid,
                process=before, census_members=sorted(pids))
            raise
    try:
        for pid in sorted(pids):
            budget()
            before, first, mapped_first = None, {}, {}
            try:
                before = read('identity-before', query.process, pid, pgid)
            except DescriptorTopologyInvalidation as error:
                # Only exact identity ESRCH plus independent exit can skip a
                # stale enumerated member. Later-stage failures still invalidate
                # the whole round, retaining every measured lower bound.
                if error.diagnostic.get('errno') != 3 or error.diagnostic.get('exit_confirmed') is not True:
                    raise
                departures[pid] = error.diagnostic
                continue
            descriptors = read('fds-before', query.descriptors, pid)
            for fd, kind in descriptors.items():
                budget()
                if kind == 1:  # SDK PROX_FDTYPE_VNODE, not an executable whitelist.
                    first[fd] = read('vnode-before', query.vnode, pid, fd)
            if pid in mapping_pids:
                for slot, row in query.mappings(pid, budget):
                    mapped_first[slot] = row
                    mapped(row)
            after = read('fds-after', query.descriptors, pid)
            if after != descriptors:
                # Keep all-FD sensitivity, including pipes/sockets. Retrying the
                # entire broader census is safer than filtering only one FD list.
                raise DescriptorTopologyInvalidation('native descriptor set changed',
                    diagnostic=dict(pid=pid, process=before, census_members=sorted(pids),
                        added=[[fd,after[fd]] for fd in sorted(after.keys()-descriptors.keys())],
                        removed=[[fd,descriptors[fd]] for fd in sorted(descriptors.keys()-after.keys())],
                        kind_changed=[[fd,descriptors[fd],after[fd]] for fd in sorted(descriptors.keys() & after.keys())
                                      if descriptors[fd] != after[fd]]),
                    files=partial_files(), processes=[*processes,before])
            for fd, old in first.items():
                budget()
                row = read('vnode-after', query.vnode, pid, fd)
                if _descriptor_key(old) != _descriptor_key(row):
                    # The slot changed allocations. Keep both independently
                    # measured lower bounds; neither proves current coverage.
                    # Birth collisions for one allocation still refuse in the
                    # strict measurement reducer, rather than merging identities.
                    replacement = ([dict(row, logical_bytes=row['size'],
                                         allocated_bytes=row['blocks'] * 512)]
                                   if stat.S_ISREG(row['mode']) and row['nlink'] == 0 else [])
                    raise DescriptorTopologyInvalidation('native descriptor slot replaced',
                        diagnostic=dict(pid=pid, fd=fd, process=before,
                            census_members=sorted(pids), before=list(_descriptor_key(old)),
                            after=list(_descriptor_key(row))),
                        files=[*partial_files(), *replacement], processes=[*processes,before])
                if old['mode'] != row['mode']:
                    raise OSError('native allocation mode changed')
                if not stat.S_ISREG(row['mode']) or (old['nlink'] != 0 and row['nlink'] != 0):
                    continue
                if row['nlink'] != 0:
                    raise OSError('native unlink state changed')
                if (row['ino'] <= 0 or row['birthtime'] <= 0 or not 0 <= row['birthtimensec'] < 1000000000
                        or min(old['size'], row['size'], old['blocks'], row['blocks']) < 0):
                    raise OSError('native descriptor allocation unavailable')
                # sys/stat.h S_BLKSIZE=512; vinfo_stat is a fixed-width stat64 copy.
                observed = dict(row, logical_bytes=max(old['size'], row['size']),
                                allocated_bytes=max(old['blocks'], row['blocks']) * 512)
                key = _descriptor_key(row)
                previous = files.get(key)
                if previous is not None:
                    observed['logical_bytes'] = max(previous['logical_bytes'], observed['logical_bytes'])
                    observed['allocated_bytes'] = max(previous['allocated_bytes'], observed['allocated_bytes'])
                files[key] = observed
                holders.append([pid, fd, row['dev'], row['ino']])
                if len(holders) > 8192:
                    raise OSError('native descriptor aggregate bound exceeded')
            if pid in mapping_pids:
                mapped_after = {}
                for slot, row in query.mappings(pid, budget):
                    mapped_after[slot] = row
                    # Keep individually validated lower bounds even if a later
                    # region/query invalidates the complete coverage claim.
                    if mapped(row):
                        mapped_holders.add((pid, 'mapping', row['dev'], row['ino']))
                if mapped_after.keys() != mapped_first.keys():
                    raise DescriptorTopologyInvalidation('native mapped region set changed',
                        diagnostic=dict(pid=pid, process=before, census_members=sorted(pids)),
                        files=partial_files(), processes=[*processes, before])
                for slot, old in mapped_first.items():
                    row = mapped_after[slot]
                    if _descriptor_key(old) != _descriptor_key(row):
                        raise DescriptorTopologyInvalidation('native mapped backing identity changed',
                            diagnostic=dict(pid=pid, process=before, census_members=sorted(pids),
                                region=list(slot), before=list(_descriptor_key(old)), after=list(_descriptor_key(row))),
                            files=partial_files(), processes=[*processes, before])
                    _merge_unlinked(files, old, row)
                if len(mapped_holders) > 8192:
                    raise OSError('native mapping holder aggregate bound exceeded')
            if read('identity-after', query.process, pid, pgid) != before:
                raise OSError('native process incarnation changed')
            processes.append(before)
        observed = query.group(pgid)
        budget()
        for departed in departures:
            if not query.exited(departed):
                raise OSError('native confirmed departure contradicted at final census')
            budget()
        # A stale final enumeration is harmless only for independently exited
        # members. A live reused PID, escape or uncertain probe still refuses.
        if observed - departures.keys() != pids - departures.keys():
            if any(not query.exited(pid) for pid in pids-observed):
                raise OSError('native group departure without confirmed exit')
            raise DescriptorTopologyInvalidation('native group membership changed',
                diagnostic=dict(before=sorted(pids), after=sorted(observed), census_members=sorted(pids | observed)),
                files=list(files.values()), processes=processes)
        budget()
        return {'state': 'observed-open-unlinked', 'pgid': pgid, 'coverage': 'numeric-fds-and-selected-mappings',
                'mapping_measurements': [dict(process=list(pin), allocation=list(key))
                    for pin, key in sorted(mapping_measurements)],
                'mapping_diagnostics': list(getattr(query, 'mapping_diagnostics', ())),
                'mapping_diagnostics_total': getattr(query, 'mapping_diagnostics_total', 0),
                'mapping_diagnostics_omitted': (getattr(query, 'mapping_diagnostics_total', 0)
                    - len(getattr(query, 'mapping_diagnostics', ()))),
                'mapped_holders': [list(row) for row in sorted(mapped_holders)],
                'holders': holders, 'processes': processes, 'files': list(files.values()),
                'confirmed_departures': list(departures.values()),
                'started_monotonic': began, 'finished_monotonic': clock(),
                'basis': 'reported st_blocks * 512, separate logical bytes; not APFS exclusive'}

    except Exception as error:
        attribution = [dict(process=list(pin), allocation=list(key))
            for pin, key in sorted(mapping_measurements)]
        if isinstance(error, DescriptorTopologyInvalidation):
            error.mapping_measurements = attribution
        error.partial_measurement = dict(files=partial_files(), mapping_measurements=attribution,
            processes=[*processes, *([] if before is None or before in processes else [before])])
        raise


def descriptor_allocations(evidence, pgid, *, now=None):
    """Validate the observation contract before either accounting consumer."""
    import math
    import time
    now = time.monotonic() if now is None else now
    def refuse():
        raise OSError('native descriptor observation incomplete/invalid/stale')
    if (not isinstance(evidence, dict) or evidence.get('state') != 'observed-open-unlinked'
            or evidence.get('pgid') != pgid or evidence.get('coverage') != 'complete'
            or evidence.get('reference_coverage') != 'lsof-unlinked-cross-check'):
        refuse()
    return descriptor_measurements(evidence, pgid, now=now, complete=True)


def unlinked_references(raw):
    """Keep lsof's broader coverage: unsupported reference classes refuse.

    Darwin lsof includes fileports and region/text references. Numeric FDs and txt/mem
    regular zero-link mappings require measured backing-vnode metadata.
    Device D is hexadecimal per lsof's field contract; it is not a byte count.
    """
    if len(raw) > 1024**2:
        raise OSError('native reference census exceeds byte bound')
    try:
        lines = raw.decode('ascii').splitlines()
    except UnicodeError as error:
        raise OSError('native reference census is not field metadata') from error
    pid, row, result = None, None, set()
    def finish():
        if row is None:
            return
        if (set(row) != {'f','t','D','i','k'} or not row['f'].isascii()
                or not (row['f'].isdecimal() or row['f'] in ('txt', 'mem'))
                or row['t'] != 'REG' or row['k'] != '0'):
            raise OSError(f'unsupported/unmeasured native retained reference: pid={pid}, row={row!r}')
        try:
            dev = int(row['D'],16)
            ino = int(row['i'])
        except ValueError as error:
            raise OSError('native reference identity unavailable') from error
        if not 0 <= dev < 2**32 or ino <= 0:
            raise OSError('native reference identity invalid')
        reference = int(row['f']) if row['f'].isdecimal() else 'mapping'
        result.add((pid,reference,ctypes.c_int32(dev).value,ino))
        if len(result) > 8192:
            raise OSError('native reference census exceeds entry bound')
    for line in lines:
        if not line:
            raise OSError('empty native reference field')
        field,value=line[0],line[1:]
        if field == 'p':
            finish(); row=None
            if not value.isascii() or not value.isdecimal() or int(value) <= 0:
                raise OSError('native reference PID unavailable')
            pid=int(value)
        elif field == 'f':
            finish()
            if pid is None:
                raise OSError('native reference lacks process')
            row={'f':value}
        else:
            if row is None or field in row or field not in ('t','D','i','k'):
                raise OSError('native reference field unavailable/duplicate')
            row[field]=value
    finish()
    if lines and not result:
        raise OSError('native reference census incomplete')
    return result


class DescriptorTopologyInvalidation(Exception):
    """A completed sampled round lost topology, never a successful zero read.

    Only this type may retry. Metadata already seen remains a lower bound that
    the wrapper must carry into a complete round or refuse to publish.
    """
    def __init__(self, reason, *, diagnostic, files, processes):
        super().__init__(reason)
        self.diagnostic = diagnostic
        self.files = files
        self.processes = processes
        self.mapping_measurements = []


class DescriptorReadUnavailable(OSError):
    """A syscall supplied no usable metadata, not an incarnation mismatch.

    Exact zero/ESRCH or zero/EBADF is pending uncertainty, never coverage.
    A reused numeric slot can remain present. Only a complete replacement
    round within the original budget can restore coverage; live escape,
    incarnation conflict and every other syscall error remain terminal.
    """


def descriptor_measurements(evidence, pgid, *, now=None, complete=False):
    """Validate byte lower bounds without asserting current reference coverage.

    Original timing and process identities travel with every partial batch.
    Historical charges can be retained after this evidence ceases to be fresh;
    admission of a new batch, unlike reading an established charge, is timed.
    """
    import math
    import time
    now = time.monotonic() if now is None else now
    def refuse():
        raise OSError('native descriptor measurement incomplete/invalid/stale')
    if (not isinstance(evidence, dict) or evidence.get('pgid') != pgid
            or evidence.get('state') != 'observed-open-unlinked'
            or evidence.get('coverage') != ('complete' if complete else 'partial-measurement')):
        refuse()
    began, end = evidence.get('started_monotonic'), evidence.get('finished_monotonic')
    if (any(type(v) not in (int, float) or not math.isfinite(v) for v in (began, end, now))
            or not 0 <= began <= end <= now or now-began >= 6.0):
        refuse()
    processes, files = evidence.get('processes'), evidence.get('files')
    if not isinstance(processes, list) or not isinstance(files, list) or len(processes) > 4096 or len(files) > 8192:
        refuse()
    seen = set()
    for item in processes:
        if (not isinstance(item, list) or len(item) != 4 or any(type(v) is not int for v in item)
                or item[0] <= 0 or item[0] in seen or item[1] != pgid or item[2] <= 0 or not 0 <= item[3] < 1000000):
            refuse()
        seen.add(item[0])
    if files and not processes:
        refuse()
    allocations, identities = {}, {}
    for row in files:
        fields = ('dev','ino','mode','nlink','birthtime','birthtimensec','generation',
                  'logical_bytes','allocated_bytes','size','blocks','mtime','mtimensec')
        if (not isinstance(row, dict) or any(type(row.get(k)) is not int or (row[k] < 0 and k != 'dev') for k in fields)
                or row['ino'] <= 0 or row['birthtime'] <= 0 or row['birthtimensec'] >= 1000000000
                or row['allocated_bytes'] % 512 or row['nlink'] != 0
                or not -(2**31) <= row['dev'] < 2**31 or row['mtimensec'] >= 10**9
                or row['logical_bytes'] < row['size'] or row['allocated_bytes'] < row['blocks'] * 512):
            refuse()
        import stat
        if not stat.S_ISREG(row['mode']):
            refuse()
        key = (row['dev'], row['ino'], descriptor_birth(row))
        exact = _descriptor_key(row)
        if key in identities and identities[key] != exact:
            raise OSError('ambiguous native birth identity')
        identities[key] = exact
        allocations[key] = max(allocations.get(key, 0), row['logical_bytes'], row['allocated_bytes'])
    return allocations
