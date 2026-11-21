"""Systemd lifecycle boundary for the native Linux installer.

This does not migrate data, publish a runtime, persist a transaction, or assert
application health. The native upgrade coordinator must retain its history and
recovery gates, serialize changes, and save the prior definition before use.
In particular, a source/venv service is not relabeled as a managed runtime.
"""
from dataclasses import dataclass, field
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import subprocess


PROPERTIES = (
    "Id", "LoadState", "ActiveState", "SubState", "FragmentPath", "DropInPaths",
    "UnitFileState", "NeedDaemonReload", "MainPID", "InvocationID", "KillMode",
    "Transient", "ControlGroup", "Type",
)


class Refused(RuntimeError):
    """An observed installation cannot safely use this bounded adapter."""


@dataclass(frozen=True)
class UnitState:
    unit: str
    path: str
    definition: bytes = field(repr=False)
    mode: int
    enabled: str
    active: str
    substate: str
    pid: int
    invocation: str
    cgroup: str

    def definition_key(self):
        return self.unit, self.path, self.definition, self.mode, self.enabled

    def summary(self):
        return dict(unit=self.unit, path=self.path,
                    definition_sha256=hashlib.sha256(self.definition).hexdigest(),
                    mode=oct(self.mode), enabled=self.enabled, active=self.active,
                    substate=self.substate, pid=self.pid, invocation=self.invocation,
                    cgroup=self.cgroup)


def systemctl(arguments):
    # systemctl(1) documents show, not status, as the machine-readable interface.
    result = subprocess.run(
        ["systemctl", "--user", "--no-pager", *arguments], check=True,
        stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        timeout=110, text=True,
    )
    return result.stdout


def cgroup_empty(group):
    if not group:
        return True
    if not group.startswith("/") or ".." in Path(group).parts:
        raise Refused("invalid native control-group path")
    events = Path("/sys/fs/cgroup") / group.lstrip("/") / "cgroup.events"
    try:
        content = events.read_text()
    except FileNotFoundError:
        return True  # systemd has already removed the group.
    values = dict(line.split() for line in content.splitlines())
    if values.get("populated") not in {"0", "1"}:
        raise Refused("control-group population is unavailable")
    return values["populated"] == "0"


class UserService:
    """Operate one regular, no-drop-in, control-group-killed user service.

    These restrictions match the actual axis-lattice predecessor. Other shapes
    require a separately supported transition; they are not silently flattened.
    The caller owns serialization and data-safety authorization. None of these
    methods changes the unit file, enablement, runtime selectors, or database.
    """

    def __init__(self, unit="axis-lattice.service", *, unit_root=None,
                 command=systemctl, group_empty=cgroup_empty):
        if not re.fullmatch(r"[A-Za-z0-9_-]+\.service", unit):
            raise ValueError("one literal service name is required")
        self.unit = unit
        self.root = Path(unit_root or Path.home() / ".config/systemd/user")
        if not self.root.is_absolute():
            raise ValueError("unit root must be absolute")
        self.path = self.root / unit
        self.command = command
        self.group_empty = group_empty

    def _properties(self, *, allow_pending_reload=False):
        output = self.command(["show", "--all", "--property=" + ",".join(PROPERTIES),
                               "--", self.unit])
        values = {}
        for line in output.splitlines():
            key, separator, value = line.partition("=")
            if not separator or key in values:
                raise Refused("ambiguous systemd property response")
            values[key] = value
        if set(values) != set(PROPERTIES):
            raise Refused("incomplete systemd property response")
        required = dict(Id=self.unit, LoadState="loaded", FragmentPath=str(self.path),
                        DropInPaths="", KillMode="control-group",
                        Transient="no", Type="simple")
        if any(values[key] != value for key, value in required.items()):
            raise Refused("unsupported or unreloaded service definition")
        if values['NeedDaemonReload'] not in ({'no', 'yes'} if allow_pending_reload else {'no'}):
            raise Refused('unsupported or unreloaded service definition')
        if values["UnitFileState"] not in {"enabled", "disabled"}:
            raise Refused("unsupported service enablement")
        return values

    def capture(self, *, allow_pending_reload=False):
        before = self._properties(allow_pending_reload=allow_pending_reload)
        descriptor = os.open(self.path, os.O_RDONLY | os.O_NOFOLLOW)
        try:
            info = os.fstat(descriptor)
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                    or info.st_nlink != 1 or info.st_size > 65536):
                raise Refused("unit is not a bounded, singly-owned regular file")
            with os.fdopen(descriptor, "rb", closefd=False) as stream:
                content = stream.read(65537)
            after = os.fstat(descriptor)
            if (len(content) != info.st_size or
                    (info.st_size, info.st_mtime_ns, info.st_ctime_ns) !=
                    (after.st_size, after.st_mtime_ns, after.st_ctime_ns)):
                raise Refused("unit changed during capture")
        finally:
            os.close(descriptor)
        current = self.path.lstat()
        if (current.st_dev, current.st_ino) != (info.st_dev, info.st_ino):
            raise Refused("unit was replaced during capture")
        if self._properties(allow_pending_reload=allow_pending_reload) != before:
            raise Refused("service changed during capture")
        try:
            pid = int(before["MainPID"])
        except ValueError as error:
            raise Refused("invalid service PID") from error
        return UnitState(self.unit, str(self.path), content, stat.S_IMODE(info.st_mode),
                         before["UnitFileState"], before["ActiveState"], before["SubState"],
                         pid, before["InvocationID"], before["ControlGroup"])

    def stop(self, expected):
        if self.capture() != expected:
            raise Refused("service or definition changed before stop")
        if (expected.active, expected.substate) != ("active", "running") or expected.pid <= 0:
            raise Refused("stop requires the observed running service")
        return self.quiesce(expected)

    def quiesce(self, expected):
        """Settle a retained service, including failed and auto-restarting units."""
        if self.capture() != expected:
            raise Refused('service or definition changed before stop')
        if expected.active not in {'active', 'inactive', 'failed', 'activating', 'deactivating'} or expected.pid < 0:
            raise Refused('unknown service lifecycle state')
        self.command(["stop", "--", self.unit])
        stopped = self.capture()
        # systemctl(1): reset-failed also resets start/restart counters. Apply
        # it only to this retained definition after both groups are empty;
        # never use its no-unit (global) form or erase a live failure boundary.
        if (stopped.active, stopped.substate, stopped.pid) == ('failed', 'failed', 0):
            if (stopped.definition_key() != expected.definition_key()
                    or not self.group_empty(expected.cgroup)
                    or not self.group_empty(stopped.cgroup)):
                raise Refused('failed service still has changed controls or descendants')
            self.command(['reset-failed', '--', self.unit])
            stopped = self.capture()
        if (stopped.definition_key() != expected.definition_key()
                or (stopped.active, stopped.substate, stopped.pid) != ("inactive", "dead", 0)
                or not self.group_empty(expected.cgroup)
                or not self.group_empty(stopped.cgroup)):
            raise Refused("service stop did not establish an unchanged, empty boundary")
        return stopped

    def start(self, expected):
        if self.capture() != expected:
            raise Refused("service or definition changed before start")
        if (expected.active, expected.substate, expected.pid) != ("inactive", "dead", 0):
            raise Refused("start requires the observed stopped service")
        if not self.group_empty(expected.cgroup):
            raise Refused("stopped service retains descendants")
        self.command(["start", "--", self.unit])
        started = self.capture()
        if (started.definition_key() != expected.definition_key()
                or (started.active, started.substate) != ("active", "running")
                or started.pid <= 0 or not started.invocation
                or started.invocation == expected.invocation):
            raise Refused("service start did not establish a new running invocation")
        return started

    def reconcile_definition(self, definitions, *, enabled):
        """Reload only exact retained prior/candidate bytes, including after death.

        The installer persists both possibilities before replacing the file.
        Unknown bytes or enablement refuse before daemon-reload or a signal.
        Reload is needed even if systemd reports no pending change: after a
        same-timestamp replacement the manager may still cache the old file.
        """
        observed = self.capture(allow_pending_reload=True)
        if (observed.definition, observed.mode) not in definitions or observed.enabled != enabled:
            raise Refused('unowned service definition or enablement; no reload attempted')
        self.command(['daemon-reload'])
        loaded = self.capture()
        if loaded.definition_key() != observed.definition_key():
            raise Refused('service definition changed during reload')
        return loaded


if __name__ == "__main__":
    # Deliberately read-only: mutation requires the native coordinator's guards.
    print(json.dumps(UserService().capture().summary(), indent=2))
