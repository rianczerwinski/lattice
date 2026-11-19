#!/usr/bin/env python3
"""Shared disk admission and observable storage growth; never deletes sources."""
from __future__ import annotations

import argparse
import fcntl
import json
import logging
from logging.handlers import RotatingFileHandler
import resource
import os
import shutil
import sqlite3
import stat
import subprocess
import sys
import time
import uuid
from contextlib import contextmanager
from pathlib import Path

TOOL = Path(__file__).resolve().parent
ROOT = TOOL.parents[2]
STATE = Path.home() / 'Library/Application Support/AXISVI/storage'
OPERATING_RESERVE = 10 * 1024**3  # Same protected capture reserve as Octopus.


def atomic_json(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temporary = path.with_name(path.name + '.' + uuid.uuid4().hex + '.tmp')
    with temporary.open('x') as handle:
        json.dump(value, handle, indent=2, sort_keys=True)
        handle.write('\n')
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)
    directory = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


class InsufficientSpace(RuntimeError):
    pass


@contextmanager
def reservation(path: Path, planned_bytes: int, *, owner: str, state: Path = STATE,
                reserve_bytes: int = OPERATING_RESERVE):
    """Hold a volume-specific kernel lease through the whole bulk operation.

    Budget is a conservative peak: existing reservation budgets remain charged
    even as they allocate, so a concurrent job cannot silently spend their room.
    Kernel-released leases recover after process failure without age heuristics.
    A subprocess receives the descriptor so parent loss cannot free a live job's
    reservation. The directory census lock closes concurrent admission races.
    """
    if planned_bytes < 0 or reserve_bytes < 0:
        raise ValueError('disk byte budgets must be non-negative')
    path = path.resolve()
    while not path.exists():
        path = path.parent
    volume = path.stat().st_dev
    directory = state / 'reservations' / str(volume)
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    gate_fd = os.open(directory / 'admission.lock', os.O_CREAT | os.O_RDWR, 0o600)
    fd, record = None, None
    try:
        fcntl.flock(gate_fd, fcntl.LOCK_EX)
        outstanding, holders = 0, []
        for candidate in directory.glob('*.json'):
            if candidate.is_symlink():
                raise ValueError('redirected disk reservation record')
            probe = os.open(candidate, os.O_RDWR)
            try:
                try:
                    fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    with os.fdopen(os.dup(probe)) as handle:
                        item = json.load(handle)
                    if item['volume'] != volume or not isinstance(item['plannedBytes'], int) or item['plannedBytes'] < 0:
                        raise ValueError('active disk reservation is malformed')
                    outstanding += item['plannedBytes']
                    holders.append(item['owner'])
                else:
                    candidate.unlink()  # Kernel proves this lease has no holder.
            finally:
                os.close(probe)
        available = shutil.disk_usage(path).free
        required = planned_bytes + outstanding + reserve_bytes
        if available < required:
            raise InsufficientSpace(f'{owner}: {available} bytes free; {required} required including reserve and active jobs {holders}')
        record = directory / f'{uuid.uuid4().hex}.json'
        fd = os.open(record, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
        fcntl.flock(fd, fcntl.LOCK_EX)
        payload = json.dumps({'owner': owner, 'pid': os.getpid(), 'volume': volume,
                              'plannedBytes': planned_bytes, 'reserveBytes': reserve_bytes,
                              'admittedFreeBytes': available, 'started': time.time()}).encode()
        os.write(fd, payload)
        os.fsync(fd)
        fcntl.flock(gate_fd, fcntl.LOCK_UN)
        yield fd
    finally:
        if fd is not None:
            os.close(fd)
        # Do not unlink here: a surviving child may still hold this exact inode.
        # The next admission removes only records whose kernel lease is free.
        os.close(gate_fd)


def measure(path: Path, *, on_progress=None) -> dict:
    """Reported allocation can overlap other APFS clones; no savings claim."""
    logical = allocated = files = 0
    pending = [path]
    reported = 0.0
    while pending:
        item = pending.pop()
        info = item.lstat()
        allocated += info.st_blocks * 512
        if stat.S_ISDIR(info.st_mode):
            with os.scandir(item) as entries:
                pending.extend(Path(entry.path) for entry in entries)
        elif stat.S_ISREG(info.st_mode):
            logical += info.st_size
            files += 1
        if on_progress and time.monotonic() - reported >= 30:
            on_progress({"files": files, "logicalBytes": logical, "pendingEntries": len(pending)})
            reported = time.monotonic()
    return {'logicalBytes': logical, 'reportedAllocatedBytes': allocated, 'files': files,
            'physicalReclaimableBytes': None, 'allocationLimit': 'APFS shared blocks make folder allocations non-additive'}


def _read_macos_swap_bytes() -> dict:
    """Read the SDK's sys/sysctl.h xsw_usage byte counters directly."""
    import ctypes
    class SwapUsage(ctypes.Structure):
        _fields_ = [("total", ctypes.c_uint64), ("available", ctypes.c_uint64),
                    ("used", ctypes.c_uint64), ("page_size", ctypes.c_uint32), ("encrypted", ctypes.c_int)]
    libc = ctypes.CDLL(None, use_errno=True)
    libc.sysctlbyname.argtypes = [ctypes.c_char_p, ctypes.c_void_p, ctypes.POINTER(ctypes.c_size_t), ctypes.c_void_p, ctypes.c_size_t]
    libc.sysctlbyname.restype = ctypes.c_int
    value, size = SwapUsage(), ctypes.c_size_t(ctypes.sizeof(SwapUsage))
    if libc.sysctlbyname(b"vm.swapusage", ctypes.byref(value), ctypes.byref(size), None, 0) != 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error), "vm.swapusage")
    if size.value != ctypes.sizeof(SwapUsage):
        raise ValueError("macOS swap counter ABI differs from xsw_usage")
    return {"totalBytes": value.total, "availableBytes": value.available, "usedBytes": value.used}


def system_swap_usage() -> dict:
    observation = {"observedAt": time.time(), "kind": "system-managed virtual memory"}
    if sys.platform != "darwin":
        return {**observation, "state": "unsupported", "reason": "macOS swap counter is not available on this platform"}
    try:
        values = _read_macos_swap_bytes()
        if (any(not isinstance(value, int) or isinstance(value, bool) or value < 0 for value in values.values())
                or values["usedBytes"] > values["totalBytes"] or values["availableBytes"] > values["totalBytes"]):
            raise ValueError("macOS swap counters are inconsistent")
        return {**observation, "state": "measured", **values}
    except (OSError, ValueError, KeyError) as error:
        return {**observation, "state": "unavailable", "reason": str(error)}


def sample(registry: Path = TOOL / 'stores.json', *, state: Path = STATE) -> dict:
    stores = json.loads(registry.read_text())['stores']
    state.mkdir(parents=True, exist_ok=True, mode=0o700)
    result = {'observedAt': time.time(), 'checked_at': time.time(), 'freeBytes': shutil.disk_usage(ROOT).free, 'stores': [], 'issues': []}
    database = sqlite3.connect(state / 'observations.sqlite')
    database.execute('CREATE TABLE IF NOT EXISTS observations(store TEXT, at REAL, bytes INTEGER, observation TEXT, PRIMARY KEY(store,at))')
    database.execute('CREATE TABLE IF NOT EXISTS volume_observations(volume INTEGER, at REAL, free INTEGER, PRIMARY KEY(volume,at))')
    for store in stores:
        path = Path(store['path']).expanduser()
        item = {**store, 'observedAt': time.time()}
        def progress(values):
            atomic_json(state / 'status.json', {**result, 'active': store['name'],
                        'remaining': [s['name'] for s in stores[len(result['stores']):]],
                        'scan': values, 'checked_at': time.time(), 'severity': 'warn',
                        'headline': f"measuring {store['name']}",
                        'elapsedSeconds': time.time() - result['observedAt'],
                        'cpuSeconds': sum(resource.getrusage(resource.RUSAGE_SELF)[:2]),
                        'memoryBytes': resource.getrusage(resource.RUSAGE_SELF).ru_maxrss})
        progress({'files': 0})
        try:
            item.update(measure(path, on_progress=progress))
            prior = database.execute('SELECT at,bytes FROM observations WHERE store=? AND bytes IS NOT NULL ORDER BY at DESC LIMIT 1', (store['name'],)).fetchone()
            if prior:
                elapsed = item['observedAt'] - prior[0]
                item['changeBytes'] = item['logicalBytes'] - prior[1]
                item['growthBytesPerDay'] = item['changeBytes'] * 86400 / elapsed if elapsed >= 3600 else None
            if store.get('sqliteFreelist'):
                with sqlite3.connect(path.as_uri() + '?mode=ro', uri=True) as connection:
                    item['unusedDatabaseBytes'] = connection.execute('PRAGMA freelist_count').fetchone()[0] * connection.execute('PRAGMA page_size').fetchone()[0]
                if item['unusedDatabaseBytes'] > max(1024**3, item['logicalBytes'] // 4):
                    result['issues'].append({'store': store['name'], 'reason': 'validated compaction needed', 'unusedBytes': item['unusedDatabaseBytes']})
        except (OSError, sqlite3.Error) as error:
            item['error'] = str(error)
            result['issues'].append({'store': store['name'], 'reason': 'inventory unavailable', 'error': str(error)})
        database.execute('INSERT INTO observations VALUES(?,?,?,?)', (store['name'], item['observedAt'], item.get('logicalBytes'), json.dumps(item)))
        database.commit()  # Each store is an independently inspectable checkpoint.
        result['stores'].append(item)
        atomic_json(state / 'status.json', {**result, 'active': store['name'], 'remaining': [s['name'] for s in stores[len(result['stores']):]], 'checked_at': time.time(), 'severity': 'warn', 'headline': 'storage census in progress'})
    swap = system_swap_usage()
    if swap['state'] == 'measured':
        previous = database.execute("SELECT at,bytes FROM observations WHERE store='system-swap' AND bytes IS NOT NULL ORDER BY at DESC LIMIT 1").fetchone()
        if previous and swap['observedAt'] > previous[0]:
            swap['changeBytes'] = swap['usedBytes'] - previous[1]
        database.execute('INSERT INTO observations VALUES(?,?,?,?)', ('system-swap', swap['observedAt'], swap['usedBytes'], json.dumps(swap)))
    elif swap['state'] == 'unavailable':
        database.execute('INSERT INTO observations VALUES(?,?,?,?)', ('system-swap', swap['observedAt'], None, json.dumps(swap)))
    result['systemSwap'] = swap
    result['freeBytes'] = shutil.disk_usage(ROOT).free
    now, volume = time.time(), ROOT.stat().st_dev
    prior = database.execute('SELECT at,free FROM volume_observations WHERE volume=? AND at<=? ORDER BY at DESC LIMIT 1', (volume, now - 3600)).fetchone()
    if prior:
        elapsed = now - prior[0]
        consumed = prior[1] - result['freeBytes']
        result['netDiskConsumptionBytesPerDay'] = consumed * 86400 / elapsed
        if consumed > 0:
            hours = max(0, result['freeBytes'] - OPERATING_RESERVE) * elapsed / consumed / 3600
            result['hoursUntilCaptureReserveAtRecentRate'] = hours
            result['forecastLimit'] = 'Extrapolates observed net volume consumption; temporary bulk work and cleanup can change the rate.'
            if hours < 24:
                result['issues'].append({'reason': 'recent disk consumption would reach capture reserve within 24 hours if sustained', 'projectedHours': hours})
    database.execute('INSERT INTO volume_observations VALUES(?,?,?)', (volume, now, result['freeBytes']))
    database.commit()
    database.close()
    if result['freeBytes'] < OPERATING_RESERVE:
        result['issues'].append({'reason': 'protected capture reserve breached', 'freeBytes': result['freeBytes'], 'reserveBytes': OPERATING_RESERVE})
    if swap['state'] == 'unavailable':
        result['issues'].append({'reason': 'system swap observation unavailable', 'error': swap['reason']})
    unavailable = any(issue['reason'] == 'inventory unavailable' for issue in result['issues'])
    reserve_breached = result['freeBytes'] < OPERATING_RESERVE
    result.update(active=None, remaining=[], checked_at=time.time(), elapsedSeconds=time.time() - result['observedAt'],
                  severity='alert' if unavailable or reserve_breached else 'warn' if result['issues'] else 'ok',
                  headline='; '.join(issue['reason'] for issue in result['issues']) or 'storage measured; capture reserve available')
    if swap['state'] == 'measured':
        result['headline'] += f"; macOS swap {swap['usedBytes'] / 10**9:.1f} GB"
    atomic_json(state / 'status.json', result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='command', required=True)
    sub.add_parser('sample')
    sub.add_parser('monitor')
    sub.add_parser('status')
    run = sub.add_parser('run')
    run.add_argument('--bytes', type=int, required=True, help='upper bound on additional disk allocation')
    run.add_argument('--path', type=Path, default=ROOT)
    run.add_argument('--owner', required=True)
    run.add_argument('argv', nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if args.command == 'monitor':
        STATE.mkdir(parents=True, exist_ok=True, mode=0o700)
        logger = logging.getLogger('storage-monitor')
        logger.addHandler(RotatingFileHandler(STATE / 'monitor.log', maxBytes=1024**2, backupCount=3))
        logger.setLevel(logging.INFO)
        try:
            result = sample()
            logger.info(json.dumps({key: result[key] for key in ('checked_at', 'severity', 'headline', 'freeBytes')}))
            return 1 if result['severity'] == 'alert' else 0
        except Exception as error:
            logger.exception('storage observation failed')
            try:
                atomic_json(STATE / 'status.json', {'checked_at': time.time(), 'severity': 'alert', 'headline': f'storage observation failed: {error}', 'issues': [{'reason': 'inventory unavailable', 'error': str(error)}]})
            except OSError:
                logger.exception('storage failure status could not be persisted')
            return 1
    if args.command == 'sample':
        result = sample()
        print(json.dumps(result, indent=2))
        return 1 if any(issue['reason'] == 'inventory unavailable' for issue in result['issues']) else 0
    if args.command == 'status':
        print((STATE / 'status.json').read_text())
        return 0
    command = args.argv[1:] if args.argv[:1] == ['--'] else args.argv
    if not command:
        parser.error('run requires a command')
    try:
        with reservation(args.path, args.bytes, owner=args.owner) as fd:
            return subprocess.run(command, pass_fds=(fd,)).returncode
    except InsufficientSpace as error:
        result = {'deferred': str(error), 'owner': args.owner, 'observedAt': time.time()}
        atomic_json(STATE / 'deferrals' / (str(uuid.uuid4()) + '.json'), result)
        print(json.dumps(result))
        return 0


if __name__ == '__main__':
    raise SystemExit(main())
