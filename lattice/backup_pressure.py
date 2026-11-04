"""Sampled shared-volume budgets for one bounded native operator phase.

Existing retained bytes are charged by free-space admission, not charged again
as fresh growth. This is net volume pressure, never a hard allocation quota.
"""
import shutil
import time

from .snapshot_index import SnapshotResourceRefusal


class PhasePressure:
    def __init__(self, path, *, growth_bytes, min_free_bytes):
        if growth_bytes is not None and (type(growth_bytes) is not int or growth_bytes <= 0):
            raise ValueError('positive finite phase growth budget required')
        if type(min_free_bytes) is not int or min_free_bytes < 0:
            raise ValueError('nonnegative phase free-space floor required')
        self.path, self.growth_bytes, self.min_free_bytes = path, growth_bytes, min_free_bytes
        self.baseline = shutil.disk_usage(path).free
        self.last_sample = None
        self.observation = {}
        self.check(force=True)

    def check(self, *, force=False):
        now = time.monotonic()
        if not force and self.last_sample is not None and now - self.last_sample < 0.5:
            return False
        free = shutil.disk_usage(self.path).free
        growth = max(0, self.baseline - free)
        self.last_sample = now
        self.observation = {'baseline_free_bytes': self.baseline, 'free_bytes': free,
            'net_growth_bytes': growth, 'growth_budget_bytes': self.growth_bytes,
            'min_free_bytes': self.min_free_bytes,
            'basis': 'sampled net shared-volume pressure; concurrent deletion can mask growth; no hard allocation cap'}
        if free < self.min_free_bytes:
            raise SnapshotResourceRefusal('native phase operating reserve breached: ' + str(self.observation))
        if self.growth_bytes is not None and growth > self.growth_bytes:
            raise SnapshotResourceRefusal('native phase shared-volume growth budget exceeded: ' + str(self.observation))
        return False
