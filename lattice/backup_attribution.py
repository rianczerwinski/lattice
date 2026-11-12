"""Validate fresh, explicitly owned allocation observations.

Shared-volume usage is pressure evidence only. Each mutable allocation keeps
its own retained baseline: disposal of one file cannot fund growth of another.
This consumer does not establish coverage; its caller must bind the observer
and its complete set of writable domains before it can launch work.
"""
import math

from .snapshot_index import SnapshotResourceRefusal


CONTRACT = 'LatticeOwnedAllocation/1.0'
DOMAINS = frozenset(('metadata', 'payload', 'native-repository', 'native-temporary', 'control'))


def owned_growth(observation, *, execution, baseline, now, freshness_seconds):
    """Consume per-allocation positive growth, never a net-volume residual.

    A sample spans all owned writers, including open-unlinked native files.
    Unknown native allocation is unavailable, not zero. Baseline identities
    belong to a retained pre-write observation, not the first sample on retry.
    The writer may aggregate already settled immutable increments by domain;
    it must not subtract retired bytes or rebase when an attempt changes.
    """
    def refuse(message):
        raise SnapshotResourceRefusal('owned allocation accounting: ' + message)

    if not isinstance(observation, dict) or observation.get('contract_version') != CONTRACT:
        refuse('missing or unsupported observation')
    if (observation.get('execution') != execution or observation.get('baseline') != baseline
            or observation.get('state') != 'complete'):
        refuse('execution/baseline differs or observation incomplete')
    started, finished = observation.get('started_monotonic'), observation.get('finished_monotonic')
    if (type(freshness_seconds) not in (int, float) or not math.isfinite(freshness_seconds)
            or freshness_seconds <= 0 or type(now) not in (int, float) or not math.isfinite(now)
            or any(type(v) not in (int, float) or not math.isfinite(v) for v in (started, finished))
            or not 0 <= started <= finished <= now or now - started >= freshness_seconds):
        refuse('stale, future or unavailable observation')
    if observation.get('native_open_unlinked') not in ('observed-none', 'fully-charged'):
        refuse('native open-unlinked allocation unavailable')
    domains = observation.get('domains')
    if not isinstance(domains, dict) or set(domains) != DOMAINS:
        refuse('required writable domains missing')
    total = 0
    for name, row in domains.items():
        if not isinstance(row, dict) or row.get('coverage') != 'complete':
            refuse(name + ' coverage unavailable')
        for field in ('retained_baseline_bytes', 'positive_growth_bytes'):
            if type(row.get(field)) is not int or row[field] < 0:
                refuse(name + ' invalid ' + field)
        total += row['positive_growth_bytes']
    return total


def positive_growth(allocations):
    """Reference reduction for registered inode observations.

    Values are max(logical, reported blocks) per inode, not APFS-exclusive
    allocation. Replacement/new inodes have zero baseline. Deleted retained
    inodes contribute zero, never a credit. Do not aggregate before subtracting.
    """
    total = 0
    for before, current in allocations:
        if any(type(value) is not int or value < 0 for value in (before, current)):
            raise SnapshotResourceRefusal('invalid per-inode allocation observation')
        total += max(0, current - before)
    return total
