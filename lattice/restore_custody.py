"""Borrow the enclosing restore reservation; never acquire repository exclusion.

Descriptor numbers describe a live launch, not immutable restore intent. The
supervisor owns admission, competitors, floors, accounting and the pinned group.
"""
import fcntl
import json
import os
from pathlib import Path
import stat

KEY = 'LATTICE_FINAL21_VOLUME_LEASE'  # gitleaks:allow -- environment variable name, not a credential


def inherited(*, required=False):
    raw = os.environ.get(KEY)
    if raw is None:
        if required or 'LATTICE_GUARDIAN_PID' in os.environ:
            raise OSError('restore requires live inherited volume reservation')
        return None
    item = json.loads(raw)
    fd = item['fd']
    if type(fd) is not int or fd < 3:
        raise OSError('invalid restore reservation descriptor')
    info = os.fstat(fd)
    if not stat.S_ISREG(info.st_mode) or (info.st_dev, info.st_ino) != (item['device'], item['inode']):
        raise OSError('restore reservation identity differs')
    path = Path(item['path'])
    if not path.is_absolute() or path.resolve(strict=True) != path:
        raise OSError('unredirected absolute reservation path required')
    probe = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        other = os.fstat(probe)
        if (other.st_dev, other.st_ino) != (info.st_dev, info.st_ino):
            raise OSError('restore reservation path identity differs')
        try:
            fcntl.flock(probe, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            pass
        else:
            raise OSError('restore reservation has no live exclusive holder')
        # The independent SH probe establishes a pre-existing EX lock. Reassert EX on
        # the supplied description: a reopened same-inode fd conflicts with the
        # actual holder. Never unlock either description to perform this test.
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if info.st_size > 64 * 1024:
            raise OSError('restore reservation record exceeds read budget')
        record = json.loads(os.pread(fd, 64 * 1024, 0))
    finally:
        os.close(probe)
    if (record.get('volume') != info.st_dev or not record.get('owner')
            or any(type(record.get(key)) is not int or record[key] < 0
                   for key in ('plannedBytes', 'reserveBytes', 'admittedFreeBytes'))):
        raise OSError('restore reservation admission record differs')
    guardian = int(os.environ.get('LATTICE_GUARDIAN_PID', '0'))
    if guardian <= 1 or guardian != os.getpgrp():
        raise OSError('restore outside enclosing supervised foreground group')
    return item


def descriptors(*, required=False):
    item = inherited(required=required)
    return (item['fd'],) if item is not None else ()


def validate_paths(paths):
    """A borrowed reservation covers only allocations on its admitted volume."""
    item = inherited(required=True)
    for value in paths:
        path = Path(value)
        if not path.is_absolute() or path.resolve() != path:
            raise OSError('unredirected absolute restore allocation path required')
        ancestor = path
        while not ancestor.exists():
            ancestor = ancestor.parent
        if ancestor.stat().st_dev != item['device']:
            raise OSError('restore allocation lies outside reserved volume: '+str(path))
    return item
