"""Sampled pressure and explicit attributable growth for a native phase.

Existing retained bytes are charged by free-space admission, not charged again
as fresh growth. Unconverted callers retain legacy net-volume policy. Neither mode is a hard quota.
"""
import shutil

from .backup_attribution import owned_growth
import time

from .snapshot_index import SnapshotResourceRefusal


class PhasePressure:
    def __init__(self, path, *, growth_bytes, min_free_bytes, owned_observer=None,
                 execution=None, allocation_baseline=None, freshness_seconds=6.0):
        if growth_bytes is not None and (type(growth_bytes) is not int or growth_bytes <= 0):
            raise ValueError('positive finite phase growth budget required')
        if type(min_free_bytes) is not int or min_free_bytes < 0:
            raise ValueError('nonnegative phase free-space floor required')
        self.ledger = None
        if owned_observer is None:
            from .backup_allocation import current
            ledger = current()
            if ledger is not None:
                self.ledger = ledger
                def owned_observer():
                    ledger.tick()
                    return ledger.last
                execution, allocation_baseline = ledger.execution, ledger.baseline
        self.owned_observer = owned_observer
        self.execution, self.allocation_baseline = execution, allocation_baseline
        self.freshness_seconds = freshness_seconds
        if owned_observer is not None and (not execution or not allocation_baseline):
            raise ValueError("owned observer requires explicit execution and retained baseline")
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
        shared_growth = max(0, self.baseline - free)
        # Retain the old default for unconverted callers; never claim that its
        # volume delta is attributable. Only the explicit successor uses owned
        # accounting, and an unavailable observation refuses without fallback.
        try:
            if force and self.ledger is not None:
                self.ledger.tick(force=True)
            growth = shared_growth if self.owned_observer is None else owned_growth(
                self.owned_observer(), execution=self.execution, baseline=self.allocation_baseline,
                now=time.monotonic(), freshness_seconds=self.freshness_seconds)
        except (OSError, ValueError, TypeError) as error:
            self.last_sample = None
            self.observation = {'state': 'unavailable', 'free_bytes': free,
                                'accounting_error': {'type': type(error).__name__, 'message': str(error)}}
            raise
        self.last_sample = now
        self.observation = {'baseline_free_bytes': self.baseline, 'free_bytes': free,
            'net_growth_bytes': shared_growth, 'owned_growth_bytes': growth if self.owned_observer is not None else None,
            'growth_budget_bytes': self.growth_bytes,
            'min_free_bytes': self.min_free_bytes,
            'basis': ('fresh owned positive growth; shared volume is pressure only; no hard allocation cap'
                      if self.owned_observer is not None else
                      'legacy net shared-volume pressure; attribution unavailable; concurrent deletion can mask growth; no hard allocation cap')}
        if free < self.min_free_bytes:
            raise SnapshotResourceRefusal('native phase operating reserve breached: ' + str(self.observation))
        if self.growth_bytes is not None and growth > self.growth_bytes:
            raise SnapshotResourceRefusal(('native phase owned growth budget exceeded: ' if self.owned_observer is not None
                                           else 'native phase shared-volume pressure budget exceeded: ') + str(self.observation))
        return False
