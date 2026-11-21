"""Bounded same-volume initialization; completed names never expose partial bytes."""
from __future__ import annotations
import ctypes
import errno
import json
import os
from pathlib import Path
import stat
import sys
import uuid

MARKER = '.history-owner.json'


def sync_directory(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def publish_exclusive(source, destination):
    """Publish files/directories without ever replacing a foreign winner.

    Linux renameat2 RENAME_NOREPLACE and Darwin RENAME_EXCL provide the same
    needed exclusion. Missing native support refuses, never check-then-rename.
    https://man7.org/linux/man-pages/man2/rename.2.html
    """
    library = ctypes.CDLL(None, use_errno=True)
    if sys.platform == 'darwin':
        symbol = 'renamex_np'
        types = (ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint)
        arguments = (os.fsencode(source), os.fsencode(destination), 4)
    elif sys.platform == 'linux':
        symbol = 'renameat2'
        types = (ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint)
        arguments = (-100, os.fsencode(source), -100, os.fsencode(destination), 1)
    else:
        raise OSError(errno.ENOTSUP, 'exclusive historical publication is unsupported on this platform')
    try:
        rename = getattr(library, symbol)
    except AttributeError as error:
        raise OSError(errno.ENOTSUP, f'exclusive historical publication requires {symbol}') from error
    rename.argtypes = types
    rename.restype = ctypes.c_int
    if rename(*arguments):
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error), str(destination))
    sync_directory(destination.parent)


def private_file(path, content):
    path = Path(path)
    if path.is_symlink():
        raise ValueError('redirected credential')
    if path.exists():
        info = path.stat()
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or stat.S_IMODE(info.st_mode) != 0o600 or path.read_bytes() != content:
            raise ValueError('existing credential differs')
        return
    temporary = path.with_name('.' + path.name + '.' + uuid.uuid4().hex + '.tmp')
    with temporary.open('xb') as stream:
        os.chmod(temporary, 0o600)
        stream.write(content)
        stream.flush()
        os.fsync(stream.fileno())
    publish_exclusive(temporary, path)


def owned_directory(path, intent, *, files=None):
    """Publish identity with the directory, eliminating mkdir/owner death gaps.

    At most three retained initialization remnants are allowed before explicit
    inspection. They are never mistaken for the published target or removed.
    """
    path = Path(path)
    if path.is_symlink():
        raise ValueError('redirected initialization destination')
    if path.exists():
        marker = path / MARKER
        if not path.is_dir() or marker.is_symlink() or not marker.is_file():
            raise ValueError('foreign initialization destination')
        saved = json.loads(marker.read_bytes())
        if saved.get('intent') != intent or saved.get('root') != [path.stat().st_dev, path.stat().st_ino]:
            raise ValueError('initialization ownership differs')
        return saved
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    prefix = '.' + path.name + '.history-init.'
    if len(list(path.parent.glob(prefix + '*.tmp'))) >= 3:
        raise ValueError('three retained initialization attempts require inspection')
    staged = path.with_name(prefix + uuid.uuid4().hex + '.tmp')
    staged.mkdir(mode=0o700)
    record = {'intent': intent, 'root': [staged.stat().st_dev, staged.stat().st_ino]}
    for name, content in {**(files or {}), MARKER: json.dumps(record, sort_keys=True).encode()}.items():
        private_file(staged / name, content)
    sync_directory(staged)
    publish_exclusive(staged, path)
    return record
