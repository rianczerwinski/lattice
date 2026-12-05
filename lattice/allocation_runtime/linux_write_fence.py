"""Pre-exec Linux backup write boundary for an already admitted native launch.

The caller supplies directory identities and the exact paths of inherited
descriptions. Apply in a fresh, single-threaded launcher whose only communication
handles are its standard streams. Repository/worker exclusion, mount
containment, and quota admission remain the enclosing launcher's obligations.
"""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from contextlib import ExitStack
import ctypes
import errno
import os
from pathlib import Path
import stat
import sys


# Linux x86-64 UAPI, arch/x86/entry/syscalls/syscall_64.tbl.
_CREATE_RULESET = 444
_ADD_RULE = 445
_RESTRICT_SELF = 446
_VERSION = 1
_PATH_BENEATH = 1
_SET_NO_NEW_PRIVS = 38
_MIN_ABI = 5  # Require truncation and device ioctl controls.

_WRITE_FILE = 1 << 1
_REMOVE_DIR = 1 << 4
_REMOVE_FILE = 1 << 5
_MAKE_CHAR = 1 << 6
_MAKE_DIR = 1 << 7
_MAKE_REG = 1 << 8
_MAKE_SOCK = 1 << 9
_MAKE_FIFO = 1 << 10
_MAKE_BLOCK = 1 << 11
_MAKE_SYM = 1 << 12
_REFER = 1 << 13
_TRUNCATE = 1 << 14
_IOCTL_DEV = 1 << 15
_ALLOWED = (
    _WRITE_FILE | _REMOVE_DIR | _REMOVE_FILE | _MAKE_DIR | _MAKE_REG
    | _MAKE_SOCK | _MAKE_FIFO | _MAKE_SYM | _REFER | _TRUNCATE
)
_HANDLED = _ALLOWED | _MAKE_CHAR | _MAKE_BLOCK | _IOCTL_DEV


class _PathBeneath(ctypes.Structure):
    _pack_ = 1
    _fields_ = [("allowed_access", ctypes.c_uint64), ("parent_fd", ctypes.c_int32)]


def _key(info: os.stat_result) -> tuple[int, int]:
    return info.st_dev, info.st_ino


def _check_descriptors(roots: Mapping[Path, tuple[int, int]], inherited: Mapping[int, Path]) -> None:
    null = os.stat("/dev/null")
    for fd, path in inherited.items():
        if path.resolve(strict=True) != path or not any(path.is_relative_to(root) for root in roots):
            raise OSError(f"backup descriptor {fd} names a path outside its approved roots")
        if not os.get_inheritable(fd):
            raise OSError(f"bound backup descriptor {fd} would close on exec")
        expected = path.lstat()
        actual = os.fstat(fd)
        ordinary_file = stat.S_ISREG(expected.st_mode) and expected.st_nlink == 1
        if (not (stat.S_ISDIR(expected.st_mode) or ordinary_file)
                or _key(actual) != _key(expected)):
            raise OSError(f"backup descriptor {fd} differs from its bound path")
    for entry in os.listdir("/proc/self/fd"):
        fd = int(entry)
        if fd in inherited:
            continue
        try:
            if not os.get_inheritable(fd):
                continue  # Loader-owned, close-on-exec handles cannot reach the worker.
            actual = os.fstat(fd)
        except OSError as error:
            if error.errno != errno.EBADF:
                raise
            continue  # listdir's own temporary directory descriptor is closed.
        if fd in (0, 1, 2) and (
            stat.S_ISFIFO(actual.st_mode)
            or (stat.S_ISCHR(actual.st_mode) and _key(actual) == _key(null))
        ):
            continue
        raise OSError(f"unbound descriptor {fd} before backup write confinement")


def _checked(result: int, operation: str) -> int:
    if result < 0:
        error = ctypes.get_errno()
        raise OSError(error, f"{operation}: {os.strerror(error)}")
    return result


def exec_backup_with_write_fence(
    argv: Sequence[str],
    *,
    environment: Mapping[str, str],
    roots: Mapping[Path, tuple[int, int]],
    inherited: Mapping[int, Path],
) -> None:
    """Enter the write scope and execute the exact prepared worker command.

    Inherited stdio may be a pipe or /dev/null. Every other description that
    survives exec must be bound. A failure prevents the requested execution.
    """
    if not argv or not Path(argv[0]).is_absolute():
        raise OSError("backup write confinement requires an absolute executable")
    if sys.platform != "linux" or os.uname().machine != "x86_64":
        raise OSError("backup write confinement requires Linux x86-64")
    if not roots or len(os.listdir("/proc/self/task")) != 1:
        raise OSError("backup write confinement requires approved roots in a fresh launcher")
    _check_descriptors(roots, inherited)

    libc = ctypes.CDLL(None, use_errno=True)
    syscall = libc.syscall
    syscall.restype = ctypes.c_long
    abi = _checked(syscall(_CREATE_RULESET, None, 0, _VERSION), "read Landlock ABI")
    if abi < _MIN_ABI:
        raise OSError(f"backup write confinement needs Landlock ABI {_MIN_ABI}, found {abi}")

    with ExitStack() as resources:
        directory_fds = []
        for path, identity in roots.items():
            if path.resolve(strict=True) != path or path == Path("/"):
                raise OSError("backup write root must be an exact scoped directory")
            fd = os.open(path, os.O_PATH | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
            resources.callback(os.close, fd)
            if _key(os.fstat(fd)) != identity:
                raise OSError(f"backup write root identity changed: {path}")
            directory_fds.append(fd)

        rules = ctypes.c_uint64(_HANDLED)
        ruleset = _checked(syscall(_CREATE_RULESET, ctypes.byref(rules), ctypes.sizeof(rules), 0),
                           "create backup write rules")
        resources.callback(os.close, ruleset)
        for fd in directory_fds:
            rule = _PathBeneath(_ALLOWED, fd)
            _checked(syscall(_ADD_RULE, ruleset, _PATH_BENEATH, ctypes.byref(rule), 0),
                     "bind backup write root")
        _checked(libc.prctl(_SET_NO_NEW_PRIVS, 1, 0, 0, 0), "set no-new-privileges")
        _checked(syscall(_RESTRICT_SELF, ruleset, 0), "apply backup write rules")
    os.execve(argv[0], argv, environment)
