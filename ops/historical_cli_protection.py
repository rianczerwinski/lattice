"""Keep an older restore implementation outside the protected writer domains."""

from contextlib import contextmanager
import fcntl
import os
from pathlib import Path
import stat


MARKER = '.lattice-supported-writers.json'


def require_unprotected_restore_paths(paths):
    """Treat a marker as exclusion even if its qualification cannot be read."""
    for value in paths:
        if value is None:
            continue
        path = Path(value).expanduser().absolute()
        for address in {path, path.resolve()}:
            for ancestor in (address, *address.parents):
                marker = ancestor / MARKER
                try:
                    marker.lstat()
                except (FileNotFoundError, NotADirectoryError):
                    continue
                raise OSError('protected repository recovery requires its admitted restore owner: ' + str(ancestor))


@contextmanager
def restore_exclusion(path):
    """Borrow the installer's existing lock so marker publication cannot race a check."""
    path = Path(path).absolute()
    if path.resolve(strict=True) != path:
        raise OSError('historical restore maintenance lock is redirected')
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid():
            raise OSError('historical restore requires the managed maintenance lock')
        try:
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise OSError('Lattice maintenance is active; retry the historical restore after it settles') from error
        if not os.path.samestat(info, path.lstat()):
            raise OSError('historical restore maintenance lock changed')
        yield fd
    finally:
        os.close(fd)
