"""Private attribution accounting using the existing JobResources sampler.

Named outputs are a small, bounded tree; the immutable input is never traversed.
The child samples its own open-unlinked descriptors. The outer supervisor checks
freshness independently, including when SQL or Python cannot cooperate.
"""
from contextlib import contextmanager
import math
import os
from pathlib import Path
import sqlite3
import stat
import threading
import time
from .common26 import read, require

FRESHNESS = 6.0
MAX_ENTRIES = 10000


def named_paths(roots):
    paths = []
    pending = [Path(p) for p in roots]
    count = 0
    while pending:
        path = pending.pop()
        count += 1
        require(count <= MAX_ENTRIES, 'owned storage inventory exceeds 10000 entries')
        try:
            info = path.lstat()
        except FileNotFoundError:
            continue  # Atomic publication can replace a temporary name mid-sample.
        require(not stat.S_ISLNK(info.st_mode), 'owned storage symlink: '+str(path))
        if stat.S_ISDIR(info.st_mode):
            with os.scandir(path) as entries:
                for entry in entries:
                    require(len(pending)+count < MAX_ENTRIES, 'owned storage inventory exceeds 10000 entries')
                    pending.append(Path(entry.path))
        else:
            require(stat.S_ISREG(info.st_mode), 'unsupported owned storage member: '+str(path))
            paths.append(path)
    return paths


def named_charge(roots):
    total = 0
    seen = set()
    for path in named_paths(roots):
        try:
            info = path.stat()
        except FileNotFoundError:
            continue
        key = info.st_dev, info.st_ino
        if key not in seen:
            seen.add(key)
            total += max(info.st_size, info.st_blocks*512)
    return total


def valid_sample(path, identity, now):
    require(path.exists(), 'owned accounting missing')
    item = read(path)
    now = time.monotonic()  # A concurrent publisher can replace the record during read.
    require(item.get('identity') == identity, 'owned accounting identity differs')
    require(item.get('error') is None, 'owned accounting unavailable: '+str(item.get('error')))
    at = item.get('sample_started_monotonic')
    require(type(at) in (int, float) and math.isfinite(at) and 0 <= now-at <= FRESHNESS,
            'owned accounting stale or invalid')
    require(type(item.get('charged_bytes')) is int and item['charged_bytes'] >= 0,
            'owned accounting charge invalid')
    require(type(item.get('anonymous_charged_bytes')) is int and 0 <= item['anonymous_charged_bytes'] <= item['charged_bytes'],
            'owned anonymous accounting charge invalid')
    return item


def enforce_fresh(args, state):
    if 'launched_at' not in state:
        return
    now = time.monotonic()
    if not args.accounting.exists() and now-state['launched_at'] <= FRESHNESS:
        return  # Startup grace, never completion authority.
    item = valid_sample(args.accounting, args.accounting_identity, time.monotonic())
    require(item['charged_bytes'] <= args.bytes, 'owned_storage_budget')


def enforce_owned(args, state, now, *, final=False):
    # Includes ALL retained attempts and the predecessor output: no retry reset.
    charge = named_charge(args.owned_roots)
    if 'launched_at' in state:
        if args.accounting.exists() or final or now-state['launched_at'] > FRESHNESS:
            item = valid_sample(args.accounting, args.accounting_identity, time.monotonic())
            charge = max(charge + item['anonymous_charged_bytes'], item['charged_bytes'])
    require(charge <= args.bytes, 'owned_storage_budget')
    return charge


class AllocationMonitor:
    def __init__(self, job, roots, path, identity, save):
        self.job, self.roots, self.path, self.identity, self.save = job, roots, path, identity, save
        self.error = None
        self.started = None
        self.stop = threading.Event()
        self.thread = None
        self.paths = []
        self.charge = None

    def sample(self):
        started = time.monotonic()
        try:
            for paths in self.paths:
                self.job.unregister(paths)
            self.paths = [self.job.register(path) for path in named_paths(self.roots)]
            charge = self.job.sample()
            require(self.job.anonymous_error is None,
                    'anonymous allocation unavailable: '+str(self.job.anonymous_error))
            require(charge <= self.job.max_spool_bytes, 'owned_storage_budget')
            self.charge = charge
            self.save(self.path, dict(identity=self.identity, pid=os.getpid(),
                sample_started_monotonic=started, charged_bytes=charge,
                anonymous_charged_bytes=max(self.job.anonymous_bytes, self.job.anonymous_allocated_bytes),
                metrics=self.job.metrics(), error=None))
            self.started = started  # Failed observations never refresh freshness.
        except Exception as error:
            self.error = error
            self.save(self.path, dict(identity=self.identity, pid=os.getpid(),
                sample_started_monotonic=started, charged_bytes=self.charge,
                error=dict(type=type(error).__name__, message=str(error))))
            raise

    def check(self, *, force=False):
        if self.error is not None:
            raise self.error
        now = time.monotonic()
        require(self.started is not None and now-self.started <= FRESHNESS, 'owned accounting stale or missing')
        require(self.job.deadline is None or now < self.job.deadline, 'online capture deadline exceeded')
        if self.job.cancel is not None and self.job.cancel():
            raise InterruptedError('online capture cancelled')

    def loop(self):
        while not self.stop.wait(1):
            try:
                self.sample()
            except Exception:
                # sample retained the exact cause; check and the parent surface it.
                return

    @contextmanager
    def active(self):
        self.sample()
        original_poll = self.job.poll
        self.job.poll = self.check
        self.thread = threading.Thread(target=self.loop, daemon=True)
        self.thread.start()
        try:
            yield self
            self.check()
        finally:
            self.stop.set()
            self.thread.join(timeout=2)
            self.job.poll = original_poll
            require(not self.thread.is_alive(), 'owned accounting sampler did not finish')
            if self.error is None:
                self.sample()


@contextmanager
def bounded_reads(local, monitor, *connections):
    """Retain candidate23 reader policy; add allocation checks without changing SQL."""
    pending = []
    with local._bounded_reads(*connections) as deadline_check:
        def check():
            monitor.check()
            deadline_check()
        def progress():
            try:
                check()
                return 0
            except Exception as error:
                pending.append(error)
                return 1
        for db in connections:
            db.set_progress_handler(progress, 1000)
        try:
            check()
            yield check
            check()
        except sqlite3.Error as error:
            if pending:
                raise pending[0] from error
            raise
        finally:
            for db in connections:
                db.set_progress_handler(None, 0)


def storage_policy(args, state, *, growth, volumes, first, final):
    """Net volume growth is observational; free floor and owned charge enforce."""
    threshold = max(args.free_floor, args.admit_free) if first else args.free_floor
    require(all(v['free_bytes'] >= threshold for v in volumes),
            'admission_free_floor' if first else 'free_floor')
    return enforce_owned(args, state, time.monotonic(), final=final)
