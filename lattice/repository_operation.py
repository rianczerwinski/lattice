"""Local repository operation exclusion, independent of rebuildable controls.

The native directory's inode is the lock identity. Close descriptions; never
LOCK_UN: a surviving native child must retain the same lock after owner loss.
Order: worker ownership, repository operation, source holds, catalog lock.
Restic's own locks remain authoritative for native storage operations.
"""
from contextlib import contextmanager
import fcntl
import os
from pathlib import Path
import stat
import uuid


class OperationLease:
    def __init__(self, repository, fd):
        self.path = Path(repository)
        self.fd = fd
        # Only operation() after a NEW description acquires EX can mint this.
        # inherited() validates ownership but cannot attest predecessor release.
        self.takeover = None
        info = os.fstat(fd)
        self.identity = (info.st_dev, info.st_ino)
        self.validate(repository)

    def validate(self, repository):
        info = os.fstat(self.fd)
        current = Path(repository).stat()
        if (not stat.S_ISDIR(info.st_mode) or
                (info.st_dev, info.st_ino) != self.identity or
                (current.st_dev, current.st_ino) != self.identity):
            raise OSError('operation lease does not name this local repository')
        fcntl.flock(self.fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return self.fd

    @classmethod
    def inherited(cls, repository, fd):
        """Explicitly adopt a live inherited description, never a saved PID.

        Reassert EX on that description: an unrelated/unlocked descriptor cannot
        bypass another owner. This does not unlock an already exclusive lease.
        The caller retains descriptor ownership.
        """
        return cls(repository, fd)


@contextmanager
def operation(repository, *, borrow=None):
    """Acquire nonblocking exclusion or explicitly borrow the caller's lease."""
    if borrow is not None:
        borrow.validate(repository)
        yield borrow
        return
    fd = os.open(repository, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        lease = OperationLease(repository, fd)
        lease.takeover = uuid.uuid4().hex
        yield lease
    finally:
        os.close(fd)
