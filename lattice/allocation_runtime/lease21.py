"""Exact inherited volume lease at owned Python and native launch boundaries."""
import fcntl
import json
import os
from pathlib import Path
import stat
import subprocess

KEY = 'LATTICE_FINAL21_VOLUME_LEASE'  # gitleaks:allow -- environment variable name, not a credential


def identity(fd, path):
    info = os.fstat(fd)
    return dict(fd=fd, path=str(Path(path).resolve(strict=True)), device=info.st_dev, inode=info.st_ino)


def inherited(required=False):
    raw = os.environ.get(KEY)
    if raw is None:
        if required:
            raise RuntimeError('owned allocating stage requires inherited volume lease')
        return None
    item = json.loads(raw)
    fd = item['fd']
    if type(fd) is not int or fd < 3:
        raise RuntimeError('invalid inherited lease descriptor')
    info = os.fstat(fd)
    if not stat.S_ISREG(info.st_mode) or (info.st_dev, info.st_ino) != (item['device'], item['inode']):
        raise RuntimeError('inherited volume lease identity differs')
    probe = os.open(item['path'], os.O_RDONLY | os.O_NOFOLLOW)
    try:
        other = os.fstat(probe)
        if (other.st_dev, other.st_ino) != (info.st_dev, info.st_ino):
            raise RuntimeError('reservation path no longer names inherited lease')
        try:
            fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            pass
        else:
            raise RuntimeError('inherited volume reservation is not locked')
    finally:
        os.close(probe)
    # Same inode is insufficient: the supplied open description must itself
    # carry the already-held exclusive lock. A separately reopened fd refuses.
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    return item


class InheritedSubprocess:
    """Module-local proxy; preserve every native permit/lock/socket descriptor."""
    def __init__(self, item, delegate=subprocess):
        self.item, self.delegate = item, delegate

    def __getattr__(self, name):
        return getattr(self.delegate, name)

    def _kwargs(self, kwargs):
        # Verify at dispatch; descriptor numbers alone are not identity.
        if inherited(required=True) != self.item:
            raise RuntimeError('inherited lease changed before native dispatch')
        kwargs['pass_fds'] = tuple(dict.fromkeys((*kwargs.get('pass_fds', ()), self.item['fd'])))
        env = dict(os.environ if kwargs.get('env') is None else kwargs['env'])
        env[KEY] = json.dumps(self.item, sort_keys=True)
        kwargs['env'] = env
        return kwargs

    def run(self, *args, **kwargs):
        return self.delegate.run(*args, **self._kwargs(kwargs))

    def Popen(self, *args, **kwargs):
        return self.delegate.Popen(*args, **self._kwargs(kwargs))


def attach_installer(installer):
    item = inherited()
    if item is not None:
        installer.subprocess = InheritedSubprocess(item)
    return installer
