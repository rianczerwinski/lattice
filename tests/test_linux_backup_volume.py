"""Backup launch admits the exact quota, mount, and leased write roots."""
from pathlib import Path
import os
from types import SimpleNamespace

import pytest

from lattice.allocation_runtime import linux_backup_volume as gate


@pytest.fixture
def launch(tmp_path, monkeypatch):
    mount = tmp_path.resolve() / "backup volume"
    root = mount / "jobs"
    root.mkdir(parents=True)
    identity = root.stat()
    volume = gate.ZfsBackupVolume("tank/backup-tests", "7060715173763706636", mount, 4096)
    props = {
        "guid": (volume.guid, "-"),
        "mounted": ("yes", "-"),
        "mountpoint": (str(mount), "local"),
        "quota": ("4096", "local"),
        "available": ("2048", "-"),
        "readonly": ("off", "default"),
    }
    dev = f"{os.major(identity.st_dev)}:{os.minor(identity.st_dev)}"
    escaped = str(mount).replace(" ", r"\040")
    mounts = [f"41 12 {dev} / {escaped} rw,relatime - zfs {volume.dataset} rw"]
    namespace = {"volume": volume, "required_free_bytes": 1024,
                 "roots": {root: (identity.st_dev, identity.st_ino)}, "inherited": {}}
    executed = []
    monkeypatch.setattr(gate.sys, "platform", "linux")
    monkeypatch.setattr(gate.os, "uname", lambda: SimpleNamespace(machine="x86_64"))
    monkeypatch.setattr(gate.os, "O_PATH", os.O_RDONLY, raising=False)
    monkeypatch.setattr(gate, "_mount_id", lambda fd: "41")
    monkeypatch.setattr(gate.os, "fstatvfs", lambda fd: SimpleNamespace(f_bavail=8, f_frsize=512))

    def run_query(command, **kwargs):
        assert command == [
            "/usr/sbin/zfs", "get", "-H", "-p", "-o", "name,property,value,source",
            "guid,mounted,mountpoint,quota,available,readonly", "tank/backup-tests",
        ]
        assert kwargs["check"] and kwargs["timeout"] == 5
        return SimpleNamespace(stdout="\n".join(
            "\t".join((volume.dataset, key, *value)) for key, value in props.items()
        ))

    def read_mounts(path, **kwargs):
        assert path == Path("/proc/self/mountinfo")
        return "\n".join(mounts)

    monkeypatch.setattr(gate.subprocess, "run", run_query)
    monkeypatch.setattr(Path, "read_text", read_mounts)
    monkeypatch.setattr(gate, "exec_backup_with_write_fence", lambda *args, **kw: executed.append((args, kw)))

    def invoke():
        gate.exec_zfs_backup(["/usr/bin/worker", "backup"], environment={"LANG": "C"}, **namespace)

    return SimpleNamespace(
        invoke=invoke, executed=executed, props=props, mounts=mounts,
        dev=dev, namespace=namespace, root=root,
    )


@pytest.mark.parametrize("quota_origin", ["local", "received"])
def test_only_exact_capped_volume_reaches_native_fence(launch, quota_origin):
    launch.props["quota"] = ("4096", quota_origin)
    launch.invoke()
    assert launch.executed == [
        ((["/usr/bin/worker", "backup"],), {
            "environment": {"LANG": "C"}, "roots": launch.namespace["roots"], "inherited": {},
        }),
    ]


@pytest.mark.parametrize(("prop", "value", "reason"), [
    ("quota", ("0", "default"), "declared ZFS quota"),
    ("quota", ("8192", "local"), "declared ZFS quota"),
    ("guid", ("7060715173763706637", "-"), "dataset identity"),
    ("available", ("1023", "-"), "native ZFS headroom"),
    ("readonly", ("on", "local"), "writable state"),
])
def test_disagreeing_native_property_refuses_before_exec(launch, prop, value, reason):
    launch.props[prop] = value
    with pytest.raises(OSError, match=reason):
        launch.invoke()
    assert not launch.executed


@pytest.mark.parametrize(("row", "reason"), [
    ("42 41 0:99 / {root}/scratch rw - tmpfs tmpfs rw", "alias or a nested mount"),
    ("42 12 {dev} / /another-target ro - zfs tank/backup-tests ro", "alias or a nested mount"),
])
def test_mount_alias_or_nested_device_refuses_before_exec(launch, row, reason):
    launch.mounts.append(row.format(dev=launch.dev, root=str(launch.root).replace(" ", r"\040")))
    with pytest.raises(OSError, match=reason):
        launch.invoke()
    assert not launch.executed


def test_bind_mounted_subdirectory_refuses_before_exec(launch):
    launch.mounts[0] = launch.mounts[0].replace(" / ", " /subdirectory ")
    with pytest.raises(OSError, match="does not identify"):
        launch.invoke()
    assert not launch.executed


def test_wrong_write_root_mount_refuses_before_exec(launch, monkeypatch):
    ids = iter(("41", "42"))
    monkeypatch.setattr(gate, "_mount_id", lambda fd: next(ids))
    with pytest.raises(OSError, match="write root identity"):
        launch.invoke()
    assert not launch.executed


def test_filesystem_headroom_refuses_before_exec(launch, monkeypatch):
    monkeypatch.setattr(gate.os, "fstatvfs", lambda fd: SimpleNamespace(f_bavail=1, f_frsize=512))
    with pytest.raises(OSError, match="filesystem headroom"):
        launch.invoke()
    assert not launch.executed
