"""Capture allocation generations before a path can be renamed or retired.

Inode numbers can be recycled. Linux Python stat lacks creation time, and even
creation timestamps do not promise uniqueness. Linux's opaque file handle is
its native filesystem-object identity; query it through a pinned descriptor.
This never opens an object by handle or requires extra capabilities.

ABI and scope: https://man7.org/linux/man-pages/man2/name_to_handle_at.2.html
Mac keeps the existing native birth-time representation. Unsupported Linux
filesystems refuse identity observation rather than aliasing it to 'unknown'.
"""
import ctypes
from dataclasses import dataclass
from functools import lru_cache
import os
from pathlib import Path
import sys


class _FileHandle(ctypes.Structure):
    # MAX_HANDLE_SZ is 128 in Linux's current public ABI. A larger future
    # filesystem result returns EOVERFLOW; it cannot overrun this finite buffer.
    _fields_ = [('size', ctypes.c_uint), ('kind', ctypes.c_int),
                ('data', ctypes.c_ubyte * 128)]


@lru_cache(maxsize=1)
def _query():
    library = ctypes.CDLL(None, use_errno=True)
    try:
        query = library.name_to_handle_at
    except AttributeError as error:
        raise OSError('Linux file-handle identity unavailable') from error
    query.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.POINTER(_FileHandle),
                      ctypes.POINTER(ctypes.c_int), ctypes.c_int]
    query.restype = ctypes.c_int
    return query


def _handle(descriptor):
    result, mount = _FileHandle(), ctypes.c_int()
    result.size = len(result.data)
    # AT_EMPTY_PATH names the already-open object, even after unlink. No
    # open_by_handle_at call is made; these bytes only distinguish allocations.
    if _query()(descriptor, b'', ctypes.byref(result), ctypes.byref(mount), 0x1000):
        error = ctypes.get_errno()
        raise OSError(error, 'allocation file-handle identity: ' + os.strerror(error))
    if not 0 < result.size <= len(result.data):
        raise OSError('allocation file-handle size invalid')
    return 'linux-handle:' + str(result.kind) + ':' + bytes(result.data[:result.size]).hex()


@dataclass(frozen=True)
class _Metadata:
    info: object
    st_allocation_birth: str

    def __getattr__(self, name):
        return getattr(self.info, name)


def _capture(descriptor):
    return _Metadata(os.fstat(descriptor), _handle(descriptor))


def lstat(path):
    """Unfollowed allocation metadata pinned to one filesystem object."""
    if sys.platform != 'linux':
        return Path(path).lstat()
    descriptor = os.open(path, os.O_PATH | os.O_NOFOLLOW | os.O_CLOEXEC)
    try:
        return _capture(descriptor)
    finally:
        os.close(descriptor)


def fstat(descriptor):
    """Duplicate the open description so concurrent close/reuse cannot mix it."""
    if sys.platform != 'linux':
        return os.fstat(descriptor)
    pinned = os.dup(descriptor)
    try:
        return _capture(pinned)
    finally:
        os.close(pinned)


def birth(info):
    value = getattr(info, 'st_allocation_birth', None)
    if value is None:
        value = getattr(info, 'st_birthtime_ns', None)
    if value is None:
        value = getattr(info, 'st_birthtime', None)
    if value is None:
        raise OSError('allocation birth identity unavailable; capture native metadata')
    return str(value)


def identity_policy():
    return 'linux-native-handle-v1' if sys.platform == 'linux' else 'native-stat-birth-v1'
