"""Verify the native quota domain before entering the Linux backup write fence."""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from contextlib import ExitStack
from dataclasses import dataclass
import os
from pathlib import Path
import re
import subprocess
import sys

from .linux_write_fence import exec_backup_with_write_fence


_PROPERTIES = ("guid", "mounted", "mountpoint", "quota", "available", "readonly")
_MOUNT_ESCAPE = re.compile(r"\\(040|011|012|134)")


@dataclass(frozen=True)
class ZfsBackupVolume:
    dataset: str
    guid: str
    mountpoint: Path
    quota_bytes: int


def _number(value: str) -> int:
    if not re.fullmatch(r"0|[1-9][0-9]{0,19}", value):
        raise OSError("invalid native ZFS numeric property")
    return int(value)


def _check_properties(
    output: str, volume: ZfsBackupVolume, required_free_bytes: int,
) -> None:
    properties = {}
    for row in output.splitlines():
        fields = row.split("\t")
        if len(fields) != 4:
            raise OSError("invalid native ZFS property row")
        name, prop, value, _ = fields
        if name != volume.dataset or prop not in _PROPERTIES or prop in properties:
            raise OSError("native ZFS properties do not identify the declared dataset")
        properties[prop] = value
    if properties.keys() != set(_PROPERTIES):
        raise OSError("native ZFS property evidence is incomplete")
    if (
        properties["guid"] != volume.guid
        or properties["mounted"] != "yes"
        or properties["mountpoint"] != str(volume.mountpoint)
        or properties["readonly"] != "off"
    ):
        raise OSError("native ZFS dataset identity or writable state differs")
    if _number(properties["quota"]) != volume.quota_bytes:
        raise OSError("backup volume lacks the exact declared ZFS quota")
    if _number(properties["available"]) < required_free_bytes:
        raise OSError("backup volume has insufficient native ZFS headroom")


def _mount_name(value: str) -> str:
    return _MOUNT_ESCAPE.sub(lambda match: chr(int(match[1], 8)), value)


def _check_mounts(output: str, volume: ZfsBackupVolume, mount_id: str, dev: int) -> None:
    expected_device = f"{os.major(dev)}:{os.minor(dev)}"
    found = False
    for row in output.splitlines():
        mount, sep, filesystem = row.partition(" - ")
        fields = mount.split()
        fs_fields = filesystem.split()
        if not sep or len(fields) < 6 or len(fs_fields) != 3:
            raise OSError("invalid Linux mount table row")
        row_id, _, device, root, target, flags = fields[:6]
        target_path = Path(_mount_name(target))
        if row_id == mount_id:
            if (
                found
                or device != expected_device
                or root != "/"
                or target_path != volume.mountpoint
                or fs_fields[:2] != ["zfs", volume.dataset]
                or "rw" not in flags.split(",")
                or "rw" not in fs_fields[2].split(",")
            ):
                raise OSError("opened backup root does not identify the declared writable ZFS mount")
            found = True
        elif device == expected_device or target_path.is_relative_to(volume.mountpoint):
            raise OSError("backup ZFS mount has an alias or a nested mount")
    if not found:
        raise OSError("opened backup mount is missing from the Linux mount table")


def _mount_id(fd: int) -> str:
    info = Path(f"/proc/self/fdinfo/{fd}").read_text(encoding="ascii")
    values = [row.split()[1:] for row in info.splitlines() if row.startswith("mnt_id:")]
    if len(values) != 1 or len(values[0]) != 1 or not values[0][0].isascii() or not values[0][0].isdigit():
        raise OSError("opened backup directory has no exact Linux mount identity")
    return values[0][0]


def exec_zfs_backup(
    argv: Sequence[str],
    *,
    environment: Mapping[str, str],
    volume: ZfsBackupVolume,
    required_free_bytes: int,
    roots: Mapping[Path, tuple[int, int]],
    inherited: Mapping[int, Path],
) -> None:
    """Start a prepared worker only on the approved capped dataset.

    The launcher already holds the native ownership and capacity leases and
    keeps the mount topology under its administrative lifecycle for the run.
    Sampled headroom is a refusal check, not a reservation.
    """
    if sys.platform != "linux" or os.uname().machine != "x86_64":
        raise OSError("ZFS backup admission requires Linux x86-64")
    if (
        not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]*(?:/[A-Za-z0-9_.:-]+)+", volume.dataset)
        or _number(volume.guid) <= 0
        or volume.quota_bytes <= 0
        or not 0 < required_free_bytes <= volume.quota_bytes
        or not roots
    ):
        raise OSError("backup requires an approved capped ZFS child and a positive byte lease")
    mountpoint = volume.mountpoint
    if not mountpoint.is_absolute() or mountpoint == Path("/") or mountpoint.resolve(strict=True) != mountpoint:
        raise OSError("backup requires a canonical ZFS mountpoint")

    dir_flags = os.O_PATH | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
    with ExitStack() as resources:
        mount_fd = os.open(mountpoint, dir_flags)
        resources.callback(os.close, mount_fd)
        mount_id = _mount_id(mount_fd)
        dev = os.fstat(mount_fd).st_dev
        for root, identity in roots.items():
            if not root.is_relative_to(mountpoint) or root.resolve(strict=True) != root:
                raise OSError("backup write root is outside the approved ZFS mount")
            fd = os.open(root, dir_flags)
            resources.callback(os.close, fd)
            info = os.fstat(fd)
            if (info.st_dev, info.st_ino) != identity or info.st_dev != dev or _mount_id(fd) != mount_id:
                raise OSError("backup write root identity differs from the approved ZFS mount")
        try:
            result = subprocess.run(
                ["/usr/sbin/zfs", "get", "-H", "-p", "-o", "name,property,value,source",
                 ",".join(_PROPERTIES), volume.dataset],
                check=True, capture_output=True, encoding="utf-8", errors="surrogateescape",
                timeout=5, env={"LC_ALL": "C"}, stdin=subprocess.DEVNULL,
            )
        except (subprocess.SubprocessError, OSError) as error:
            raise OSError("cannot read the native ZFS backup quota") from error
        _check_properties(result.stdout, volume, required_free_bytes)
        mounts = Path("/proc/self/mountinfo").read_text(encoding="utf-8", errors="surrogateescape")
        _check_mounts(mounts, volume, mount_id, dev)
        usage = os.fstatvfs(mount_fd)
        if usage.f_bavail * usage.f_frsize < required_free_bytes:
            raise OSError("backup volume has insufficient filesystem headroom")
        exec_backup_with_write_fence(argv, environment=environment, roots=roots, inherited=inherited)
