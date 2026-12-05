#!/usr/bin/env python3
"""Install a verified Lattice runtime with native publication and recovery."""

from __future__ import annotations

import argparse
import base64
import fcntl
import hashlib
import json
import math
import os
import plistlib
import re
import select
import shlex
import shutil
import signal
import socket
import urllib.error
import sqlite3
import stat
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
import uuid
from dataclasses import dataclass
from contextlib import ExitStack, closing, contextmanager, nullcontext
from pathlib import Path
from typing import Callable

SOURCE_ROOT = Path(__file__).resolve().parents[1]


def selected_workspace_root(source_root: Path, environment, *, service_plist: Path | None = None) -> Path:
    """Preserve deployment configuration when verified source is exported.

    Source ancestry is only a first-install fallback. Existing service settings
    remain authoritative unless the operator explicitly selects another root.
    """
    explicit = environment.get('AXISVI_ROOT')
    if explicit is not None:
        if not isinstance(explicit, str) or not explicit.strip():
            raise ValueError('AXISVI_ROOT must name a workspace directory')
        return Path(explicit).expanduser().resolve()
    path = service_plist or Path.home() / 'Library/LaunchAgents/com.axisvi.lattice.plist'
    try:
        raw = path.read_bytes()
    except FileNotFoundError:
        return source_root.parents[2]
    try:
        configured = plistlib.loads(raw).get('EnvironmentVariables', {}).get('AXISVI_ROOT')
    except (plistlib.InvalidFileException, AttributeError, ValueError) as error:
        raise ValueError(f'Cannot resolve the installed workspace from {path}') from error
    if configured is None:
        return source_root.parents[2]
    if not isinstance(configured, str) or not configured.strip() or not Path(configured).is_absolute():
        raise ValueError(f'Installed AXISVI_ROOT is not an absolute workspace path: {path}')
    return Path(configured).expanduser().resolve()


AXISVI_ROOT = selected_workspace_root(SOURCE_ROOT, os.environ)
DEFAULT_DATA_ROOT = Path.home() / "Library" / "Application Support" / "Lattice"
DEFAULT_LEGACY_ROOT = AXISVI_ROOT / "axis" / "psyche" / "recollection" / "lattice" / "data"
RUNTIME_ROOT = DEFAULT_DATA_ROOT / "runtime"
VERSIONS_ROOT = RUNTIME_ROOT / "versions"
CURRENT_LINK = RUNTIME_ROOT / "current"
PREVIOUS_LINK = RUNTIME_ROOT / "previous"
SHIM = Path.home() / ".local" / "bin" / "lattice"
LAUNCH_AGENTS = Path.home() / "Library" / "LaunchAgents"
LOG_ROOT = Path.home() / "Library" / "Logs" / "Lattice"
SERVICE_LABEL = "com.axisvi.lattice"
BACKUP_LABEL = "com.axisvi.lattice.backup"
LAUNCHD_TRANSITION_TIMEOUT_SECONDS = 30
# Maintenance ownership and durable recovery state live in the data root. The
# flock on MAINTENANCE_LOCK is the only authority; pids inside are informational.
MAINTENANCE_LOCK = "maintenance.lock"
MAINTENANCE_WRITER_LOCK = "maintenance-writer.lock"
SNAPSHOT_MAINTENANCE_LOCK = "snapshot-maintenance.lock"
MAINTENANCE_RECORD = "maintenance.json"
MAINTENANCE_RECORD_CONTRACT = "LatticeMaintenanceRecord/1.0"
SERVICE_ONLY_MAINTENANCE_CONTRACT = "LatticeMaintenanceRecord/2.0"
LINUX_DEPLOYMENT = None
LINUX_DEPLOYMENT_PATH = None
MAINTENANCE_WRITER_WAIT_SECONDS = 600
# Admission (`upgrade_quiescence`) tolerates lock contention from a booting
# service for a bounded time; active durable work is refused immediately.
SERVICE_STARTUP_SECONDS = 300
QUIESCENCE_WAIT_SECONDS = 60
QUIESCENCE_POLL_SECONDS = 0.25
QUIESCENCE_REPORT_SECONDS = 10
GRACEFUL_SIGNALS = (signal.SIGTERM, signal.SIGINT, signal.SIGHUP)
VERSION_PATTERN = re.compile(rb'^__version__ = "([0-9]+\.[0-9]+\.[0-9]+)"$', re.MULTILINE)
RELEASE_INPUTS = (
    "lattice", "workflow_packs", "web", "ops", "tests",
    "pyproject.toml", "uv.lock", ".gitignore", ".gitleaksignore",
)


@dataclass(frozen=True)
class FileState:
    content: bytes
    mode: int


@dataclass(frozen=True)
class PublicationState:
    current_target: Path | None
    previous_target: Path | None
    shim: FileState | None
    service_plist: FileState | None
    backup_plist: FileState | None
    service_loaded: bool
    backup_loaded: bool
    publication_mode: str = 'paired'
    preserved_backup: dict | None = None
    linux: dict | None = None


def run(arguments: list[str], *, cwd: Path = SOURCE_ROOT, env: dict[str, str] | None = None, capture: bool = False, pass_fds: tuple[int, ...] = (), timeout: float | None = None) -> subprocess.CompletedProcess[bytes]:
    result = subprocess.run(arguments, cwd=cwd, env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE if capture else None, stderr=subprocess.PIPE if capture else None, check=False, pass_fds=pass_fds, timeout=timeout)
    if result.returncode != 0:
        detail = ""
        if capture:
            detail = (result.stderr or result.stdout).decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"command failed ({result.returncode}): {' '.join(arguments)}{': ' + detail if detail else ''}")
    return result


def candidate_python(target: Path, *arguments: str) -> list[str]:
    """Keep the installed venv's site packages; ignore cwd, user site and PYTHON*.

    Python's -I implies -E, -P and -s, but deliberately does not imply -S:
    installed dependencies and the venv's own package must remain importable.
    """
    return [str(target / '.venv/bin/python'), '-I', '-B', *arguments]


def preflight_candidate_imports(target: Path) -> dict:
    """Prove native module origins without opening a Store or copying state."""
    from lattice.migration_permit import preparation_deadline, remaining_seconds
    from ops.installer_rehearsal import IMPORT_PROBE
    manifest = json.loads((target/'runtime.json').read_bytes())
    package = Path(manifest['module_locations']['lattice']).resolve(strict=True).parent
    if not package.is_relative_to(target.resolve(strict=True)):
        raise RollbackSnapshotStale('candidate package is outside its pinned runtime')
    result = run(candidate_python(target, '-c', IMPORT_PROBE), cwd=target, capture=True,
                 timeout=remaining_seconds(preparation_deadline()))
    observed = json.loads(result.stdout)
    expected = {name: str(package / filename) for name, filename in
                (('lattice', '__init__.py'), ('store', 'store.py'), ('config', 'config.py'),
                 ('migration_permit', 'migration_permit.py'), ('snapshot', 'snapshot.py'))}
    from lattice.store import SCHEMA_VERSION
    if observed != dict(modules=expected, schema_version=SCHEMA_VERSION):
        raise RollbackSnapshotStale(f'candidate import binding differs: expected={expected}, observed={observed}')
    return observed


def exact_sha256(path: Path) -> str:
    from lattice.snapshot_index import check_resources
    check_resources()
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(1024 * 1024):
            check_resources()
            digest.update(chunk)
    check_resources()
    return digest.hexdigest()


def release_version() -> str:
    """Read the same static package version consumed by Hatch without importing source code."""

    raw = (SOURCE_ROOT / "lattice" / "__about__.py").read_bytes()
    match = VERSION_PATTERN.search(raw)
    if match is None:
        raise RuntimeError("Lattice package version is missing or not a stable semantic version")
    return match.group(1).decode("ascii")


def installed_runtime_version(target: Path) -> str:
    """Read the exact Lattice package version attested by an installed runtime."""

    raw = target.joinpath("runtime.json").read_bytes()
    manifest = json.loads(raw)
    if canonical_runtime_manifest(manifest, target / ".venv" / "bin" / "python") != raw or manifest.get("contract_version") != "LatticeInstalledRuntime/4.0" or manifest.get("runtime_id") != target.name:
        raise RuntimeError(f"installed runtime manifest is not exact for {target}")
    match = re.fullmatch(r"([0-9]+\.[0-9]+\.[0-9]+)-[0-9a-f]{12}(?:-[0-9a-f]{12})?", target.name)
    if match is None:
        raise RuntimeError(f"installed runtime identity has no stable package version: {target}")
    expected = match.group(1)
    observed = run([*candidate_python(target, "-c"), "import lattice; print(lattice.__version__)"], cwd=target, capture=True).stdout.decode("utf-8", errors="strict").strip()
    if observed != expected:
        raise RuntimeError(f"installed runtime package version disagrees with its identity: expected {expected}, observed {observed}")
    return expected


def source_tree_inventories() -> dict[str, list[dict[str, str | int]]]:
    from lattice.runtime_attestation import mapped_inventory

    return {
        "lattice": mapped_inventory(((SOURCE_ROOT / "lattice", ""), (SOURCE_ROOT / "web" / "dist", "web_dist"), (SOURCE_ROOT / "workflow_packs", "workflow_packs"))),
    }


def installed_tree_inventories(locations: dict[str, str]) -> dict[str, list[dict[str, str | int]]]:
    from lattice.runtime_attestation import tree_inventory

    return {
        "lattice": tree_inventory(Path(locations["lattice"]).resolve(strict=True).parent),
    }


def runtime_sync_arguments() -> list[str]:
    """Force local packages to rebuild even when their public version is unchanged."""

    return ["uv", "sync", "--project", str(SOURCE_ROOT), "--active", "--frozen", "--no-dev", "--no-editable", "--reinstall-package", "lattice"]


def git_revision(root: Path, *, pathspec: str | None = None) -> str:
    # Installation consumes these paths, not assurance journals, Surface
    # history, or unrelated documentation in the same checkout.
    status_command = ["git", "status", "--porcelain=v1", "--untracked-files=all", "--", *(RELEASE_INPUTS if pathspec is None else (pathspec,))]
    status = run(status_command, cwd=root, capture=True).stdout.decode().strip()
    if status:
        raise RuntimeError(f"refusing to install dirty release inputs at {root}:\n{status}")
    return run(["git", "rev-parse", "HEAD"], cwd=root, capture=True).stdout.decode().strip()


def sync_file(descriptor: int) -> None:
    os.fsync(descriptor)
    if sys.platform == "darwin":
        fcntl.fcntl(descriptor, fcntl.F_FULLFSYNC)


def sync_directory(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _sync_runtime_tree(root: Path) -> None:
    """Sync owned runtime bytes; persist links through their containing directory.

    Virtualenv interpreter and library links may name external targets. Never
    open those targets. Keep directory growth on the existing disk-backed queue
    and reopen each component relative to the pinned root without following links.
    """
    from lattice.snapshot_index import SnapshotIndex, check_resources, checked_path

    directory_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    check_resources()
    root_descriptor = os.open(root, directory_flags)

    @contextmanager
    def directory(relative: str):
        descriptor = os.dup(root_descriptor)
        try:
            for component in relative.split('/') if relative else ():
                check_resources()
                child_descriptor = os.open(component, directory_flags, dir_fd=descriptor)
                os.close(descriptor)
                descriptor = child_descriptor
            yield descriptor
        finally:
            os.close(descriptor)

    try:
        with SnapshotIndex() as index:
            index.connection.execute("INSERT INTO queue(path) VALUES ('')")
            cursor = 0
            while row := index.connection.execute("SELECT id,path FROM queue WHERE id>? ORDER BY id LIMIT 1", (cursor,)).fetchone():
                cursor, parent = row
                check_resources()
                with directory(parent) as parent_descriptor, os.scandir(parent_descriptor) as children:
                    for child in children:
                        check_resources()
                        relative = checked_path(f"{parent}/{child.name}" if parent else child.name, index.limits)
                        info = child.stat(follow_symlinks=False)
                        if stat.S_ISDIR(info.st_mode):
                            index.connection.execute("INSERT INTO queue(path) VALUES (?)", (relative,))
                        elif stat.S_ISREG(info.st_mode):
                            # NONBLOCK avoids hanging on a file replaced by a FIFO;
                            # fstat also rejects a replacement regular file/device.
                            descriptor = os.open(child.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent_descriptor)
                            try:
                                opened = os.fstat(descriptor)
                                if not stat.S_ISREG(opened.st_mode) or not os.path.samestat(info, opened):
                                    raise OSError(f"runtime file changed while syncing: {relative}")
                                sync_file(descriptor)
                            finally:
                                os.close(descriptor)
                        elif not stat.S_ISLNK(info.st_mode):
                            raise OSError(f"runtime contains an unsupported filesystem object: {relative}")
            # Breadth-first insertion puts every parent before its children.
            # Reverse it to persist every owned directory, including link entries.
            for relative, in index.connection.execute("SELECT path FROM queue ORDER BY id DESC"):
                check_resources()
                with directory(relative) as descriptor:
                    os.fsync(descriptor)
            check_resources()
    finally:
        os.close(root_descriptor)


def sync_tree(root: Path, *, runtime: bool = False) -> None:
    if runtime:
        _sync_runtime_tree(root)
        return
    from lattice.snapshot_index import SnapshotIndex, check_resources
    with SnapshotIndex() as index:
        for relative, kind in index.walk(root):
            check_resources()
            if kind == 'file':
                with (root/relative).open('rb') as handle:
                    sync_file(handle.fileno())
        # Queue insertion order is parent-before-child; reverse it for fsync.
        for relative, kind in index.walk(root, ordered=True):
            pass
        for relative, in index.connection.execute("SELECT path FROM entries WHERE kind='directory' ORDER BY sort_key DESC"):
            check_resources()
            sync_directory(root/relative)
    sync_directory(root)


def write_atomic(path: Path, content: bytes, *, mode: int) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".pending", dir=path.parent)
    temporary = Path(temporary_name)
    try:
        os.fchmod(descriptor, mode)
        view = memoryview(content)
        while view:
            written = os.write(descriptor, view)
            if written <= 0:
                raise OSError(f"write made no progress: {path}")
            view = view[written:]
        sync_file(descriptor)
        os.close(descriptor)
        descriptor = -1
        os.replace(temporary, path)
        sync_directory(path.parent)
    finally:
        if descriptor >= 0:
            os.close(descriptor)
        temporary.unlink(missing_ok=True)


def canonical_runtime_manifest(value: dict, runtime_python: Path) -> bytes:
    """Canonicalize with the candidate's pinned RFC 8785 implementation."""

    encoded = json.dumps(value, ensure_ascii=False, allow_nan=False).encode("utf-8")
    result = subprocess.run(
        [str(runtime_python), "-I", "-B", "-c", "import json,rfc8785,sys; sys.stdout.buffer.write(rfc8785.dumps(json.load(sys.stdin)))"],
        input=encoded,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )
    if result.returncode != 0:
        detail = result.stderr.decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"candidate runtime could not canonicalize its manifest: {detail or f'exit {result.returncode}'}")
    return result.stdout


def replace_symlink(link: Path, target: Path) -> None:
    link.parent.mkdir(parents=True, exist_ok=True)
    temporary = link.parent / f".{link.name}.{uuid.uuid4().hex}.pending"
    os.symlink(target, temporary)
    os.replace(temporary, link)
    sync_directory(link.parent)


def source_python() -> Path:
    candidate = SOURCE_ROOT / ".venv" / "bin" / "python"
    if not candidate.is_file():
        raise RuntimeError(f"source verification environment is missing: {candidate}")
    return candidate


def reexec_in_source_environment() -> None:
    """Enter the verified source environment before importing application code."""

    target = source_python().resolve()
    source_environment = SOURCE_ROOT / ".venv"
    if Path(sys.prefix).resolve() == source_environment.resolve():
        return
    os.execv(str(target), [str(target), str(Path(__file__).resolve()), *sys.argv[1:]])


def required_binary(name: str) -> Path:
    candidate = shutil.which(name)
    if candidate is None:
        raise RuntimeError(f"required deployment executable is unavailable: {name}")
    entrypoint = Path(candidate).absolute()
    resolved = entrypoint.resolve(strict=True)
    if not resolved.is_file() or not os.access(resolved, os.X_OK):
        raise RuntimeError(f"required deployment executable is not runnable: {entrypoint}")
    return entrypoint


def runtime_path() -> str:
    entrypoints: dict[str, Path] = {"outport": required_binary("outport")}
    for name in ("claude", "codex", "agy", "grok"):
        candidate = shutil.which(name)
        if candidate is not None:
            entrypoints[name] = Path(candidate).absolute()

    directories: list[str] = []
    for binary in entrypoints.values():
        parent = str(binary.parent)
        if parent not in directories:
            directories.append(parent)
    for directory in ("/usr/bin", "/bin", "/usr/sbin", "/sbin"):
        if directory not in directories:
            directories.append(directory)

    # PATH is itself part of the provider attestation.  When two directories
    # contain the same command (for example ~/.grok/bin/grok and a stale
    # ~/.local/bin/grok), every attested directory must precede directories
    # that would shadow its selected entrypoint.  A stable topological order
    # preserves the discovery order where no constraint exists.
    precedence: dict[str, set[str]] = {directory: set() for directory in directories}
    for name, selected in entrypoints.items():
        selected_directory = str(selected.parent)
        for directory in directories:
            candidate = Path(directory) / name
            if directory != selected_directory and candidate.is_file() and os.access(candidate, os.X_OK):
                precedence[selected_directory].add(directory)
    ordered: list[str] = []
    remaining = set(directories)
    while remaining:
        ready = next((directory for directory in directories if directory in remaining and not any(directory in targets for source, targets in precedence.items() if source in remaining)), None)
        if ready is None:
            raise RuntimeError("provider entrypoints impose incompatible PATH precedence")
        ordered.append(ready)
        remaining.remove(ready)

    value = os.pathsep.join(ordered)
    for name, selected in entrypoints.items():
        resolved = shutil.which(name, path=value)
        if resolved is None or Path(resolved).absolute() != selected:
            raise RuntimeError(f"launchd PATH resolves a different {name} entrypoint: expected {selected}, observed {resolved}")
    return value


def verify_source() -> str:
    from ops.source_verification import run_pytest, verification_binding
    revision = git_revision(SOURCE_ROOT)
    binding = verification_binding(SOURCE_ROOT, RELEASE_INPUTS)

    def require_unchanged_inputs():
        if git_revision(SOURCE_ROOT) != revision:
            raise RuntimeError("source revision changed during verification; restart from one immutable release input set")
        if verification_binding(SOURCE_ROOT, RELEASE_INPUTS) != binding:
            raise RuntimeError("source verification inputs changed during assurance")

    # The build may expose stale committed assets. Refuse that drift before
    # spending hours on Python assurance, while retaining the final guard.
    run(["npm", "run", "check"], cwd=SOURCE_ROOT / "web")
    run(["npm", "run", "build"], cwd=SOURCE_ROOT / "web")
    require_unchanged_inputs()
    run_pytest(SOURCE_ROOT, source_python(), binding)
    run(["npm", "test", "--", "--run"], cwd=SOURCE_ROOT / "web")
    require_unchanged_inputs()
    return revision


def import_source_modules() -> None:
    source = str(SOURCE_ROOT)
    sys.path[:] = [source, *(entry for entry in sys.path if entry != source)]


def bootstrap_source_imports() -> None:
    """Select release bytes before main imports any editable Lattice package."""
    import_source_modules()
    import lattice
    expected = (SOURCE_ROOT / 'lattice' / '__init__.py').resolve()
    if lattice.__file__ is None or Path(lattice.__file__).resolve() != expected:
        raise RuntimeError('installer imported Lattice outside its selected source checkout')


def migrate_legacy_data(legacy_root: Path) -> None:
    if DEFAULT_DATA_ROOT.exists():
        if not (DEFAULT_DATA_ROOT / "lattice.sqlite3").exists():
            raise RuntimeError(f"canonical Lattice root exists without a database: {DEFAULT_DATA_ROOT}")
        return
    if not (legacy_root / "lattice.sqlite3").is_file():
        DEFAULT_DATA_ROOT.mkdir(parents=True, exist_ok=False, mode=0o700)
        return
    import_source_modules()
    from lattice.diagnostics import assess_data_root
    from lattice.snapshot import create_snapshot, restore_snapshot
    from lattice.config import LatticeConfig
    from lattice.store import LatticeStore, SCHEMA_VERSION

    from lattice.migration_permit import Preservation, current_preparation_limits
    from lattice.snapshot_index import current_resources
    limits = current_preparation_limits()
    source_report = assess_data_root(legacy_root, limits=preparation_inventory_limits())
    job = current_resources()
    if job is None:
        raise RuntimeError('legacy import requires a preparation resource scope')
    baseline = Preservation(job.directory / 'legacy-originals.sqlite3', limits=limits).capture(legacy_root)
    temporary_backup = Path(tempfile.mkdtemp(prefix=".lattice-legacy-snapshot-", dir=legacy_root.parent))
    DEFAULT_DATA_ROOT.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    migration_wrapper = Path(tempfile.mkdtemp(prefix=".lattice-migration-", dir=DEFAULT_DATA_ROOT.parent))
    staged_root = migration_wrapper / "data"
    try:
        snapshot = create_snapshot(
            legacy_root,
            backup_root=temporary_backup,
            reason="legacy-repository-state-cutover",
            source_revision=source_report["state_digest"],
            schema_version=source_report["schema_version"],
            state_digest=source_report["state_digest"],
            limits=preparation_inventory_limits(),
        )
        restore_snapshot(snapshot, staged_root, limits=preparation_inventory_limits(), materialize_inventory=False)
        restored_report = assess_data_root(staged_root, limits=preparation_inventory_limits())
        if restored_report["state_digest"] != source_report["state_digest"]:
            raise OSError("legacy Lattice copy changed logical state before migration")
        LatticeStore(LatticeConfig(data_root=staged_root, axisvi_root=AXISVI_ROOT))
        target_report = assess_data_root(staged_root, limits=preparation_inventory_limits())
        if target_report["schema_version"] != SCHEMA_VERSION:
            raise OSError(f"staged Lattice migration ended at schema {target_report['schema_version']}, expected {SCHEMA_VERSION}")
        baseline.verify(staged_root, catalog={})
        sync_tree(staged_root)
        from lattice.snapshot_index import check_resources
        check_resources()
        os.replace(staged_root, DEFAULT_DATA_ROOT)
        sync_directory(DEFAULT_DATA_ROOT.parent)
    finally:
        shutil.rmtree(temporary_backup)
        shutil.rmtree(migration_wrapper)


@contextmanager
def upgrade_quiescence():
    """Refuse active work and block new dispatch until the old writers stop.

    Durable work (leased/running attempts, runs, commands, imports, leases)
    refuses immediately: the installer never stops or restarts it. Lock
    contention is different. Every service boot holds the shared startup lock
    on `durable-runs.lock`, and a KeepAlive crash loop re-takes it every few
    seconds, so one non-blocking attempt fails for no durable reason exactly
    when recovery is needed most. That case is polled for a bounded time and
    the original refusal is raised once the budget is spent. Signals keep
    their existing semantics: cancellable phases raise at once, rollback
    sections honour the recorded signal after this bounded wait.
    """
    database = DEFAULT_DATA_ROOT / "lattice.sqlite3"
    if not database.exists():
        yield False
        return
    import_source_modules()
    from lattice.run_journal import DURABLE_RUNS_LOCK
    from lattice.snapshot import _snapshot_guard

    lock = DEFAULT_DATA_ROOT / DURABLE_RUNS_LOCK
    deadline = time.monotonic() + QUIESCENCE_WAIT_SECONDS
    report_at = time.monotonic() + QUIESCENCE_REPORT_SECONDS
    with ExitStack() as stack:
        while True:
            try:
                stack.enter_context(_snapshot_guard(DEFAULT_DATA_ROOT, database, require_idle=True))
                break
            except RuntimeError as error:
                if not isinstance(error.__cause__, BlockingIOError):
                    raise  # active durable work, or any refusal that is not lock contention
                if time.monotonic() >= deadline:
                    raise RuntimeError(f"{error} (waited {QUIESCENCE_WAIT_SECONDS:g}s for {lock})") from error
                if time.monotonic() >= report_at:
                    print(f"Waiting for a service startup, snapshot or journal writer to release {lock}", flush=True)
                    report_at = time.monotonic() + QUIESCENCE_REPORT_SECONDS
                time.sleep(QUIESCENCE_POLL_SECONDS)
        yield True


class MaintenanceOwned(RuntimeError):
    """Another installer, recovery, or driver currently owns maintenance."""


class MaintenanceInterrupted(BaseException):
    """A graceful stop signal arrived; the existing rollback paths handle it."""


class MaintenanceRecoveryRefused(RuntimeError):
    """Interrupted state exists but automatic restoration would discard admitted work."""


class RollbackSnapshotStale(RuntimeError):
    """The live database moved after the rollback snapshot was captured."""


class SnapshotLease(int):
    """Process-local ownership, minted only after the context acquires flock."""
    active = True


@contextmanager
def snapshot_maintenance_exclusion():
    """Reserve the capture boundary after rollback preparation, never before it.

    The yielded descriptor may be passed explicitly to a cooperating child.
    A migration that still captures its own rollback cannot run under this
    reservation: its source-bound reuse consumer must be qualified first.
    No pathname is removed on release; the kernel lock is the authority.
    """
    path = DEFAULT_DATA_ROOT / SNAPSHOT_MAINTENANCE_LOCK
    descriptor = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise MaintenanceOwned("snapshot maintenance is active; cutover was not started") from error
        lease = SnapshotLease(descriptor)
        lease.owner = os.getpid()
        try:
            yield lease
        finally:
            lease.active = False
    finally:
        os.close(descriptor)


@contextmanager
def maintenance_lock():
    """Single maintenance owner per data root.

    `flock(LOCK_EX|LOCK_NB)` on a file that is never unlinked. The kernel drops
    the lock when its last inherited descriptor closes. Workers may inherit the
    yielded descriptor so parent loss cannot release live maintenance work.
    The pid written inside is a diagnostic only.
    """
    DEFAULT_DATA_ROOT.mkdir(parents=True, exist_ok=True, mode=0o700)
    path = DEFAULT_DATA_ROOT / MAINTENANCE_LOCK
    descriptor = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            holder = os.read(descriptor, 256).decode("utf-8", errors="replace").strip()
            raise MaintenanceOwned(f"maintenance already owned ({holder or 'holder unknown'}); the flock on {path} is the authority, wait for or stop that process") from error
        os.ftruncate(descriptor, 0)
        os.write(descriptor, f"pid={os.getpid()} started={time.strftime('%Y%m%dT%H%M%S')} argv={shlex.join(sys.argv)}\n".encode())
        yield descriptor
    finally:
        os.close(descriptor)


class _Cancellation:
    armed = False
    cancellable = False
    received: list[int] = []


_cancellation = _Cancellation()


def _graceful_signal(signum: int, _frame) -> None:
    _cancellation.received.append(signum)
    if _cancellation.cancellable:
        # Raise once; rollback code below runs with cancellable=False so a second
        # `runjob stop` or Ctrl-C cannot interrupt restoration mid-operation.
        _cancellation.cancellable = False
        raise MaintenanceInterrupted(f"maintenance interrupted by signal {signal.Signals(signum).name}")
    print(f"signal {signal.Signals(signum).name} received during rollback; finishing restoration first", file=sys.stderr, flush=True)


@contextmanager
def cancellation_scope():
    """Turn SIGTERM/SIGINT/SIGHUP into one MaintenanceInterrupted in the main thread.

    Python delivers handlers between bytecodes of the main thread, so the
    exception can surface inside any operation. `subprocess.run` kills and reaps
    its direct child on that exception; grandchildren are not covered. SIGKILL
    never invokes handlers; the durable maintenance record covers that case.
    """
    if threading.current_thread() is not threading.main_thread() or _cancellation.armed:
        yield
        return
    previous = {signum: signal.signal(signum, _graceful_signal) for signum in GRACEFUL_SIGNALS}
    _cancellation.received = []
    _cancellation.armed = True
    _cancellation.cancellable = True
    try:
        yield
    finally:
        _cancellation.cancellable = False
        _cancellation.armed = False
        for signum, handler in previous.items():
            signal.signal(signum, handler)


@contextmanager
def rollback_section():
    """While actually restoring, graceful signals are recorded, not raised.

    The prior cancellable state is restored on every exit, so a later phase in
    the same scope (for example a new upgrade after automatic recovery) remains
    cancellable. A signal received during restoration is honoured as soon as the
    restoration completes instead of being swallowed.
    """
    previous = _cancellation.cancellable
    seen = len(_cancellation.received)
    _cancellation.cancellable = False
    try:
        yield
    except BaseException:
        _cancellation.cancellable = previous
        raise
    _cancellation.cancellable = previous
    if previous and len(_cancellation.received) > seen:
        names = ",".join(signal.Signals(number).name for number in _cancellation.received[seen:])
        raise MaintenanceInterrupted(f"maintenance interrupted by signal {names} received during restoration; restoration completed")


def live_database_generation() -> tuple[str, int]:
    """Current (state_digest, schema_version) from one pinned read; no blob hashing."""
    return database_generation_at(DEFAULT_DATA_ROOT / "lattice.sqlite3")


def database_generation_at(database: Path) -> tuple[str, int]:
    """Derive logical identity from actual SQLite rows, including v5 captures.

    Online snapshots deliberately carry no producer-supplied state digest.
    This comparison is separate from their independent integrity verification.
    """
    import_source_modules()
    from lattice.diagnostics import _begin_read_snapshot, _connect_read_only, _state_digest, _tracked_tables

    connection = _connect_read_only(database)
    try:
        _begin_read_snapshot(connection)
        schema_version = int(connection.execute("SELECT COALESCE(MAX(version),0) FROM schema_migrations").fetchone()[0])
        digest = _state_digest(connection, _tracked_tables(connection))
    finally:
        if connection.in_transaction:
            connection.rollback()
        connection.close()
    return digest, schema_version


def independent_database_report(root: Path, *, database: Path | None = None) -> dict:
    """Check canonical SQL/CAS without treating raw diagnostic tails as history."""
    from lattice.diagnostics import _state_digest, _tracked_tables
    from lattice.migration_permit import current_preparation_limits, preparation_deadline
    from lattice.snapshot_verification import schema_and_ledger, required_objects, validation_spool, ValidationLimits
    from lattice.store import SCHEMA_VERSION

    budget = current_preparation_limits()
    limits = ValidationLimits(spool_bytes=budget.spool_bytes, document_bytes=budget.row_bytes)
    with tempfile.TemporaryDirectory(prefix='lattice-installer-check-') as temporary:
        from lattice.snapshot_index import job_connect
        with closing(job_connect((database or root/'lattice.sqlite3').as_uri()+'?mode=ro',uri=True)) as db, closing(validation_spool(Path(temporary)/'spool.sqlite3',limits)) as spool:
            db.row_factory = sqlite3.Row
            db.execute('BEGIN')
            version = db.execute('SELECT max(version) FROM schema_migrations').fetchone()[0]
            _,counts = schema_and_ledger(db,spool,dict(schema_version=version),limits)
            required_objects(db,spool,root,limits,membership=False)
            digest = _state_digest(db,_tracked_tables(db))
            return dict(state_digest=digest,schema_version=version,expected_schema_version=SCHEMA_VERSION,counts=counts)


def verify_rollback_snapshot_current(snapshot: Path | None) -> None:
    """Online semantic binding for current and legacy rollback snapshots.

    This growing-history comparison runs before admission exclusion. The
    retained CutoverIdentity detects changes through the final bounded check.
    Snapshot integrity and required blob bytes are independently verified by
    the candidate or reuse path; a token alone cannot establish them.
    """
    if snapshot is None:
        return
    manifest = json.loads((snapshot / "snapshot.json").read_bytes())
    if manifest.get('contract_version') == 'LatticeBackup/5.0':
        from lattice.snapshot import materialized_snapshot_database
        with materialized_snapshot_database(snapshot, manifest) as database:
            saved = database_generation_at(database)
    else:
        saved = (manifest["state_digest"], int(manifest["schema_version"]))
    current = live_database_generation()
    if current != saved:
        raise RollbackSnapshotStale(f"rollback snapshot {snapshot.name} is stale at cutover: saved {saved} live {current}; the service was not stopped, re-run to capture the current generation")



def _compatible_database_schema(connection: sqlite3.Connection) -> list[tuple]:
    """Check supported trigger templates using schema only; grant no authority."""
    from lattice.store import CHANGE_TABLES, DDL, LatticeStore

    schema = [tuple(row) for row in connection.execute("SELECT type,name,tbl_name,sql FROM sqlite_master ORDER BY type,name")]
    tables = {row[1] for row in schema if row[0] == "table"}
    streams = {"events", "ledger_changes", "append_integrity", "schema_migrations"}
    # ANALYZE/PRAGMA optimize create planner metadata outside the application
    # ledger. Recognize only SQLite's documented definitions, not a prefix.
    # https://sqlite.org/fileformat.html#the_sqlite_stat1_table
    statistics = {
        'sqlite_stat1': 'CREATE TABLE sqlite_stat1(tbl,idx,stat)',
        'sqlite_stat4': 'CREATE TABLE sqlite_stat4(tbl,idx,neq,nlt,ndlt,sample)',
    }
    if not streams <= tables or tables - set(CHANGE_TABLES) - streams - {"sqlite_sequence"} - statistics.keys():
        raise RollbackSnapshotStale("database has missing streams or unclassified tables")
    # No live-store initialization: build only schema in a private memory DB.
    reference = sqlite3.connect(":memory:")
    reference.row_factory = sqlite3.Row
    try:
        for kind, name, _table, sql in schema:
            if kind == "table" and name in CHANGE_TABLES:
                reference.execute(sql)
        reference.executescript(DDL)
        LatticeStore._install_change_triggers(reference)
        expected = {row[0]: row[1] for row in reference.execute("SELECT name,sql FROM sqlite_master WHERE type='trigger' AND tbl_name IN (" + ",".join("?" for _ in tables) + ")", tuple(tables))}
    finally:
        reference.close()
    actual = {row[1]: row[3] for row in schema if row[0] == "trigger"}

    def normalized(sql: str) -> tuple[str, ...]:
        # Compare only the shipped trigger templates' lexical grammar. This
        # is not SQL semantic equivalence: comments and unknown punctuation
        # refuse; quoted contents remain exact (including whitespace).
        # The only identifier aliases are the three registered by _open_connection.
        grammar = r'''\s+|'(?:[^']|'')*'|"(?:[^"]|"")*"|[A-Za-z_][A-Za-z_0-9]*|[0-9]+|<>|[(),.;=]'''
        aliases = {"loom_replaying": "lattice_replaying", "loom_integrity_hash": "lattice_integrity_hash", "loom_stamp": "lattice_stamp"}
        tokens = []
        offset = 0
        for match in re.finditer(grammar, sql):
            if match.start() != offset:
                raise RollbackSnapshotStale("database trigger contains unsupported SQL spelling")
            offset = match.end()
            token = match.group()
            if not token.isspace():
                tokens.append(aliases.get(token, token))
        if offset != len(sql):
            raise RollbackSnapshotStale("database trigger contains unsupported SQL spelling")
        return tuple(tokens)

    for kind, name, _table, sql in schema:
        if kind == 'table' and name in statistics and normalized(sql) != normalized(statistics[name]):
            raise RollbackSnapshotStale('database optimizer statistics definition changed: ' + name)

    # Only these four fixed immutability templates classify their one
    # RAISE(ABORT, <literal>) argument as diagnostic. Every other token remains
    # exact, including all predicates, event tags, hashes and other literals.
    diagnostic_templates = {
        "events_no_update", "events_no_delete",
        "ledger_changes_no_update", "ledger_changes_no_delete",
    }

    def supported(name: str, sql: str) -> bool:
        observed = normalized(actual[name])
        current = normalized(sql)
        if name in diagnostic_templates:
            arguments = [index + 4 for index in range(len(current) - 5)
                         if current[index:index + 4] == ("RAISE", "(", "ABORT", ",")
                         and current[index + 5] == ")"]
            if len(arguments) != 1 or len(observed) != len(current):
                return False
            argument = arguments[0]
            if any(re.fullmatch(r"'(?:[^']|'')*'", tokens[argument]) is None
                   for tokens in (observed, current)):
                return False
            # Mask precisely the expected argument position on both sides.
            # Expressions, concatenation and additional arguments cannot match.
            observed = observed[:argument] + ("<immutability-diagnostic>",) + observed[argument + 1:]
            current = current[:argument] + ("<immutability-diagnostic>",) + current[argument + 1:]
        return observed == current

    if actual.keys() != expected.keys() or any(not supported(name, sql) for name, sql in expected.items()):
        raise RollbackSnapshotStale("database trigger coverage or definitions changed")
    return schema


def database_change_token(connection: sqlite3.Connection, *, schema_cookie: bool = True) -> dict:
    """Schema-sized coverage checks and indexed heads; never an integrity proof.

    Actual table columns generate the expected tracking triggers, including old
    schemas. Fixed stream/immutability triggers come from the shipped DDL. The
    full semantic verifier remains the independent baseline authority.
    """
    if connection.in_transaction:
        raise RuntimeError("change token requires its own short read transaction")
    connection.execute("BEGIN")
    try:
        schema = _compatible_database_schema(connection)
        heads = {}
        for table, columns in (("events", "seq"), ("ledger_changes", "seq"), ("append_integrity", "seq,entry_sha256")):
            row = connection.execute(f'SELECT {columns} FROM "{table}" ORDER BY seq DESC LIMIT 1').fetchone()
            heads[table] = None if row is None else list(row)
        token = {
            "heads": heads,
            "migrations": [list(row) for row in connection.execute("SELECT * FROM schema_migrations ORDER BY version")],
            "schema_sha256": hashlib.sha256(json.dumps(schema, separators=(",", ":")).encode()).hexdigest(),
        }
        if schema_cookie:
            token["schema_cookie"] = connection.execute("PRAGMA schema_version").fetchone()[0]
        return token
    finally:
        connection.rollback()


def preflight_upgrade_schema(rollback_snapshot: Path | None = None, *, preparation_limits=None) -> None:
    """Refuse incompatible schemas before expensive preparation, then close.

    This reads no history or payload rows and retains no identity/qualification.
    A supplied published standalone image is opened immutable so a WAL header
    needs no writable sidecars. Legacy compressed or sidecar-bearing images
    require the existing private materializer; that cost is database-sized.
    Full snapshot verification and all later drift/baseline checks still run.
    """
    from lattice.migration_permit import current_preparation_limits, preparation_deadline, remaining_seconds
    from lattice.snapshot_index import InventoryLimits, read_bounded_document

    limits = preparation_limits if preparation_limits is not None else current_preparation_limits()
    deadline = preparation_deadline(limits.seconds)
    live = DEFAULT_DATA_ROOT / 'lattice.sqlite3'

    def check(database: Path, *, sealed: bool = False) -> None:
        if sealed:
            if database.is_symlink() or not database.is_file():
                raise RollbackSnapshotStale('snapshot preflight database is not a regular standalone image')
            if live.exists() and database.samefile(live):
                raise RollbackSnapshotStale('snapshot preflight cannot treat the live database as immutable')
        uri = database.resolve(strict=True).as_uri() + '?mode=ro' + ('&immutable=1' if sealed else '')
        with closing(sqlite3.connect(uri, uri=True, timeout=min(5, remaining_seconds(deadline)))) as connection:
            connection.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
            connection.execute('BEGIN')
            _compatible_database_schema(connection)
            remaining_seconds(deadline)

    if live.exists():
        check(live)
    if rollback_snapshot is None:
        return
    snapshot = rollback_snapshot.expanduser().resolve(strict=True)
    manifest = json.loads(read_bounded_document(snapshot / 'snapshot.json', InventoryLimits(document_bytes=limits.row_bytes)))
    sidecars = any((snapshot / ('lattice.sqlite3' + suffix)).exists()
                   or (snapshot / ('lattice.sqlite3' + suffix)).is_symlink()
                   for suffix in ('-wal', '-shm', '-journal'))
    if manifest.get('contract_version') == 'LatticeBackup/5.0' and sidecars:
        raise RollbackSnapshotStale('sealed Backup/5 preflight image must be standalone')
    if manifest.get('contract_version') in {'LatticeBackup/3.0', 'LatticeBackup/4.0'} or sidecars:
        from dataclasses import replace
        from lattice.migration_permit import preparation_scope
        from lattice.snapshot import materialized_snapshot_database
        # Main's early check has no surrounding preparation scope yet. Legacy
        # materialization must inherit the selected spool cap and remaining time.
        with preparation_scope(replace(limits, seconds=remaining_seconds(deadline))):
            with materialized_snapshot_database(snapshot, manifest) as database:
                check(database)
    else:
        check(snapshot / 'lattice.sqlite3', sealed=True)


class WatchedControl:
    """Online content binding plus a retained macOS kernel mutation detector.

    kqueue(2), EVFILT_VNODE: NOTE_WRITE observes writes, not timestamps. Watch
    before hashing and never clear events: mutate-and-restore also invalidates.
    The file watch covers manifest replacement; the containing directory watch
    covers its own rename/removal, not unrelated sibling entries.
    This covers normal local filesystem syscalls, not raw-device corruption,
    writable mmap stores or transient replacement of higher path ancestors.
    Other platforms retain exact hashing; only the macOS path has the byte bound.
    """

    def __init__(self, path: Path) -> None:
        self.path = path
        self.queue = None
        self.descriptors: list[int] = []
        self.identities = []
        self.invalid = False
        self.closed = False
        try:
            if hasattr(select, "kqueue"):
                self.queue = select.kqueue()
                flags = (select.KQ_NOTE_WRITE | select.KQ_NOTE_EXTEND | select.KQ_NOTE_ATTRIB |
                         select.KQ_NOTE_LINK | select.KQ_NOTE_RENAME | select.KQ_NOTE_DELETE | select.KQ_NOTE_REVOKE)
                directory_flags = select.KQ_NOTE_ATTRIB | select.KQ_NOTE_RENAME | select.KQ_NOTE_DELETE | select.KQ_NOTE_REVOKE
                for watched, watched_flags in ((path, flags), (path.parent, directory_flags)):
                    descriptor = os.open(watched, os.O_RDONLY)
                    self.descriptors.append(descriptor)
                    info = os.fstat(descriptor)
                    self.identities.append((info.st_dev, info.st_ino))
                    self.queue.control([select.kevent(descriptor, filter=select.KQ_FILTER_VNODE,
                                       flags=select.KQ_EV_ADD | select.KQ_EV_ENABLE, fflags=watched_flags)], 0, 0)
            self.digest = exact_sha256(path)
            self.verify()
        except BaseException:
            self.close()
            raise

    def verify(self) -> None:
        if self.closed:
            raise RollbackSnapshotStale(f"qualified publication input watch lost: {self.path}")
        from lattice.snapshot_index import SnapshotCancelled, SnapshotResourceRefusal
        try:
            if self.queue is None:
                changed = exact_sha256(self.path) != self.digest
            else:
                changed = bool(self.queue.control(None, 1, 0))
                for path, identity in zip((self.path, self.path.parent), self.identities, strict=True):
                    info = path.stat()
                    changed |= (info.st_dev, info.st_ino) != identity
            self.invalid |= changed
            if self.invalid:
                raise RollbackSnapshotStale(f"qualified publication input changed: {self.path}")
        except (SnapshotCancelled, SnapshotResourceRefusal):
            raise
        except (OSError, ValueError) as error:
            raise RollbackSnapshotStale(f"qualified publication input watch invalidated: {self.path}") from error

    def close(self) -> None:
        self.closed = True
        if self.queue is not None:
            self.queue.close()
            self.queue = None
        for descriptor in self.descriptors:
            os.close(descriptor)
        self.descriptors.clear()


class CutoverIdentity:
    """Process-local sentinel, bound by an online full comparison to recovery bytes.

    data_version is meaningful only on this same read-only connection. No long
    transaction is held; a lost connection invalidates qualification. File
    replacement is checked separately because a connection follows its inode.
    """

    def __init__(self, database: Path) -> None:
        self.database = database
        self.connection: sqlite3.Connection | None = None
        self.identity = None
        self.token = None
        self.version = None
        self.controls: list[tuple[Path, str]] = []
        self.watched_controls: list[WatchedControl] = []
        self.qualified = False
        try:
            self.identity = self.file_identity()
            self.connection = sqlite3.connect(database.resolve(strict=True).as_uri() + "?mode=ro", uri=True)
            self.version = self.data_version()
            self.token = database_change_token(self.connection)
            self.assert_unchanged()
        except BaseException:
            self.close()
            raise

    def file_identity(self) -> tuple[int, int]:
        info = self.database.stat()
        return info.st_dev, info.st_ino

    def data_version(self) -> int:
        if self.connection is None or self.connection.in_transaction:
            raise RollbackSnapshotStale("cutover sentinel lost or holds a read transaction; requalify")
        return self.connection.execute("PRAGMA data_version").fetchone()[0]

    def assert_unchanged(self) -> None:
        try:
            if self.file_identity() != self.identity or self.data_version() != self.version:
                raise RollbackSnapshotStale("database changed during online qualification; service was not stopped")
            if database_change_token(self.connection) != self.token or self.data_version() != self.version:
                raise RollbackSnapshotStale("database token changed; service was not stopped")
        except (OSError, sqlite3.Error) as error:
            raise RollbackSnapshotStale("cutover sentinel invalidated; requalify before stopping") from error

    def bind_file(self, path: Path, *, watch: bool = False) -> None:
        if watch:
            self.watched_controls.append(WatchedControl(path))
        else:
            self.controls.append((path, exact_sha256(path)))

    def bind_snapshot(self, snapshot: Path) -> None:
        from lattice.snapshot import materialized_snapshot_database

        manifest = json.loads((snapshot / "snapshot.json").read_bytes())
        with materialized_snapshot_database(snapshot, manifest) as database:
            connection = sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True)
            try:
                saved = database_change_token(connection, schema_cookie=False)
            finally:
                connection.close()
        current = {key: value for key, value in self.token.items() if key != "schema_cookie"}
        if saved != current:
            raise RollbackSnapshotStale("rollback snapshot schema, migration history or heads differ from live baseline")

    def verify(self) -> None:
        if not self.qualified:
            raise RollbackSnapshotStale("cutover identity has no independently verified baseline")
        self.assert_unchanged()
        for control in self.watched_controls:
            control.verify()
        for path, digest in self.controls:
            if exact_sha256(path) != digest:
                raise RollbackSnapshotStale(f"qualified publication input changed: {path}")

    def close(self) -> None:
        for control in self.watched_controls:
            control.close()
        self.watched_controls.clear()
        if self.connection is not None:
            self.connection.close()
            self.connection = None


@contextmanager
def qualified_cutover_identity(target: Path, snapshot: Path | None):
    """Bracket expensive candidate and semantic checks while service stays online."""
    database = DEFAULT_DATA_ROOT / "lattice.sqlite3"
    if snapshot is None:
        if database.exists():
            raise RollbackSnapshotStale("database exists without a rollback snapshot")
        yield None
        return
    import_source_modules()
    identity = CutoverIdentity(database)
    try:
        identity.bind_file(snapshot / "snapshot.json", watch=True)
        identity.bind_file(target / "runtime.json")
        yield identity
    finally:
        identity.close()

def _native_rollback_home() -> Path:
    # One installed predecessor owns one recovery intent. A successful upgrade
    # changes the predecessor path; retry never selects a newer backup root.
    key = hashlib.sha256(str(CURRENT_LINK.resolve(strict=True)).encode()).hexdigest()
    # Keep recovered payloads and operation spools outside captured content.
    return DEFAULT_DATA_ROOT / 'backups' / 'native-upgrade-backups' / key


def _materialize_native_rollback(response: dict | None, home: Path, *, selected=None) -> Path:
    """Admit an exact worker publication, then reuse the native recovery engine.

    request.json is recovery intent, not qualification or a cutover permit.
    It precedes native I/O and binds retries to the same returned root, code,
    installed custody and preparation limits. File-sized checkpoints belong to
    RepositoryBackups; all ordinary candidate/currentness checks still follow.
    """
    import_source_modules()
    from lattice.backup_repository import KIND, bind
    from lattice.backup_worker import _input_identity
    from lattice.canonical import canonical_bytes
    from lattice.repository_backup import RepositoryBackups
    from lattice.repository_checkpoint import Checkpoints
    from lattice.scheduled_settings import resolve
    from lattice.snapshot_repository import Repository, RepositoryLimits, atomic, document, exact_id
    from lattice.snapshot_verification import verified_repository_baseline, verify_snapshot_v5
    from lattice.snapshot_index import check_resources
    from lattice.migration_permit import current_preparation_limits

    if selected is None:
        selected = resolve(data_root=DEFAULT_DATA_ROOT)
    limits = preparation_validation_limits()
    binding = {'runtime': str(selected.runtime), 'source': str(DEFAULT_DATA_ROOT.resolve(strict=True)),
        'source_identity': _input_identity(DEFAULT_DATA_ROOT),
        'schedule_sha256': exact_sha256(selected.runtime / 'scheduled-backup.json'),
        'preparation': current_preparation_limits().identity(),
        'producer_sha256': {str(p.relative_to(SOURCE_ROOT)): exact_sha256(p) for p in
            [Path(__file__).resolve(), *sorted((SOURCE_ROOT / 'lattice').rglob('*.py')),
             SOURCE_ROOT / 'pyproject.toml', SOURCE_ROOT / 'uv.lock']}}
    if home.is_symlink() or home.resolve() != home:
        raise RuntimeError('native rollback intent home is redirected')
    home.mkdir(parents=True, mode=0o700, exist_ok=True)
    request = home / 'request.json'
    if request.exists() or request.is_symlink():
        if request.is_symlink():
            raise RuntimeError('native rollback intent is redirected')
        retained = document(request)
        if retained['binding'] != binding:
            raise RuntimeError('native rollback resume binding changed; retained root requires explicit inspection')
        response = retained['response']
    elif response is None:
        raise RuntimeError('native rollback resume intent missing')
    publication = response.get('publication')
    job = response.get('job_id')
    if (response.get('state') != 'complete' or not isinstance(publication, dict)
            or not isinstance(job, str) or re.fullmatch(r'[0-9a-f]{32}', job) is None
            or publication.get('job_id') != job):
        raise RuntimeError('native backup did not return an exact completed publication')
    snapshot = exact_id(publication.get('repository_snapshot'))
    if response.get('snapshot') != 'restic:' + snapshot or publication.get('path') != response['snapshot']:
        raise RuntimeError('native backup locator and publication differ')
    backend = publication.get('backend')
    if not isinstance(backend, dict) or backend.get('kind') != KIND:
        raise RuntimeError('native backup has no repository custody binding')
    # Installed committed settings supply custody. The returned baseline is
    # historical request identity, never permission to consult selected/latest.
    bound = bind(selected.operator.get('backend'), DEFAULT_DATA_ROOT, retained=backend)
    if bound != backend:
        raise RuntimeError('native backup differs from installed repository settings')
    if not request.exists():
        atomic(request, {'contract_version': 'LatticeInstallerNativeRollback/1.0',
            'binding': binding, 'response': response})
    atomic(home / 'status.json', {'phase': 'validating-native-authority', 'snapshot': snapshot, 'job_id': job})
    check_resources()
    repo = Repository(backend['repository'], backend['kit'], backend['control'],
        limits=RepositoryLimits(**backend['limits']), cancel=lambda: (check_resources() or False))
    with repo.operation(), closing(Checkpoints(repo, catalog_bytes=min(repo.limits.catalog_bytes, current_preparation_limits().spool_bytes))) as store:
        body = verified_repository_baseline(store, snapshot, limits=limits)
        semantic = body['semantic_qualification']['source_conclusion']
        independent = publication.get('independent_validation', {})
        proof = independent.get('result')
        digest = hashlib.sha256(canonical_bytes(body)).hexdigest()
        if (body.get('job') != job or body.get('parent') != backend['baseline']
                or publication.get('checkpoint_sha256') != digest
                or independent.get('native_checkpoint_sha256') != digest
                or publication.get('namespace') != body['namespace']
                or proof != semantic or semantic.get('capture_verified') is not True
                or publication.get('manifest_sha256') != semantic.get('manifest_sha256')
                or response.get('artifact_id') != semantic.get('snapshot_artifact_id')
                or publication.get('artifact_id') != response['artifact_id']
                or publication.get('source') != binding['source']
                or publication.get('source_identity') != binding['source_identity']
                or publication.get('database', {}).get('sha256') != semantic.get('database_sha256')):
            raise RuntimeError('native backup publication and independent authority differ')
        destination = home / 'snapshot'
        atomic(home / 'status.json', {'phase': 'materializing', 'snapshot': snapshot, 'job_id': job,
            'operation': str(home / '.snapshot.repository-restore')})
        raw = RepositoryBackups(store, validation_limits=limits).materialize(snapshot, destination)
    # Independent consumer validation reads actual recovered bytes. A producer
    # success or mutable catalog alone cannot grant installer rollback authority.
    conclusion = verify_snapshot_v5(destination, limits=limits)
    manifest = document(destination / 'snapshot.json')
    if (raw.get('raw_backup_verified') is not True or raw.get('snapshot') != snapshot
            or conclusion != raw.get('conclusion')
            or conclusion['manifest_sha256'] != semantic['manifest_sha256']
            or conclusion['snapshot_artifact_id'] != response['artifact_id']
            or manifest['generation_binding']['source'] != binding['source']
            or manifest['generation_binding']['source_identity'] != [x for pair in binding['source_identity'] for x in pair]):
        raise RuntimeError('native materialized rollback bytes differ from admitted publication')
    check_resources()
    atomic(home / 'result.json', {'snapshot': snapshot, 'job_id': job, 'path': str(destination),
        'conclusion': conclusion, 'materialization': raw})
    atomic(home / 'status.json', {'phase': 'complete', 'snapshot': snapshot, 'job_id': job, 'path': str(destination)})
    return destination


def backup_before_upgrade() -> Path | None:
    def source_backup(reason: str) -> Path | None:
        import_source_modules()
        from lattice.diagnostics import assess_backup, assess_data_root
        from lattice.snapshot import create_online_snapshot
        from lattice.snapshot_verification import verify_snapshot_v5

        if not (DEFAULT_DATA_ROOT / "lattice.sqlite3").is_file():
            return None
        snapshot = create_online_snapshot(DEFAULT_DATA_ROOT, reason=reason)
        verify_snapshot_v5(snapshot, limits=preparation_validation_limits())
        return snapshot

    current_cli = CURRENT_LINK / ".venv" / "bin" / "lattice"
    if current_cli.is_file():
        selected = None
        if (CURRENT_LINK / 'scheduled-backup.json').exists():
            import_source_modules()
            from lattice.scheduled_settings import resolve
            selected = resolve(data_root=DEFAULT_DATA_ROOT)
        home = _native_rollback_home()
        if (home / "request.json").exists() or (home / "request.json").is_symlink():
            return _materialize_native_rollback(None, home, selected=selected)
        argv = [str(current_cli), "backup", "--reason", "pre-runtime-upgrade", "--json"]
        if selected is not None:
            argv += ['--runtime', str(selected.runtime)]
        try:
            result = run(argv, capture=True)
        except RuntimeError as error:
            # Backup/3 embeds every retained file in one JSON tree. An older
            # writer may hit its structural-node limit before this upgrade.
            detail = str(error)
            if "canonical JSON exceeds" not in detail or "structural nodes" not in detail:
                raise
            if selected is not None and selected.operator.get('backend', {}).get('kind') == 'restic-online-v1':
                raise  # Native failure never authorizes a legacy full capture.
            return source_backup("pre-runtime-upgrade")
        response = json.loads(result.stdout)
        if not isinstance(response, dict) or not isinstance(response.get("snapshot"), str):
            raise RuntimeError("installed backup command did not return a snapshot path")
        if response["snapshot"].startswith("restic:"):
            return _materialize_native_rollback(response, home, selected=selected)
        snapshot = Path(response["snapshot"]).resolve(strict=True)
        if selected is not None or {'state', 'publication', 'job_id'} & response.keys():
            import_source_modules()
            from lattice.canonical import strict_json_loads
            from lattice.snapshot_index import read_bounded_document

            # Validate against the same immutable selection supplied to the
            # producer, even if the installed backup selection changed meanwhile.
            if selected is None:
                raise RuntimeError('installed backup result has no scheduled runtime binding')
            publication = response.get('publication')
            if response.get('state') != 'complete' or not isinstance(publication, dict):
                raise RuntimeError('installed backup command did not return a completed publication')
            independent = publication.get('independent_validation')
            proof = independent.get('result') if isinstance(independent, dict) else None
            job_id = response.get('job_id')
            if (not isinstance(proof, dict) or proof.get('capture_verified') is not True
                    or not isinstance(job_id, str) or re.fullmatch(r'[0-9a-f]{32}', job_id) is None
                    or publication.get('job_id') != job_id):
                raise RuntimeError('installed backup completion or independent validation binding differs')
            generations = Path(selected.operator['control_root']).resolve(strict=True) / 'generations'
            if (snapshot.parent != generations or generations.is_symlink()
                    or snapshot.name.startswith('.') or Path(response['snapshot']) != snapshot
                    or publication.get('path') != str(snapshot)):
                raise RuntimeError('installed backup command returned a snapshot outside its bound publication path')
            manifest_path = snapshot / 'snapshot.json'
            if manifest_path.is_symlink() or not manifest_path.is_file():
                raise RuntimeError('installed backup publication has no regular snapshot manifest')
            raw = read_bounded_document(manifest_path, preparation_inventory_limits())
            digest = hashlib.sha256(raw).hexdigest()
            manifest = strict_json_loads(raw)
            artifact_id = response.get('artifact_id')
            source = str(DEFAULT_DATA_ROOT.resolve())
            if (not isinstance(manifest, dict) or manifest.get('contract_version') != 'LatticeBackup/5.0'
                    or not isinstance(artifact_id, str) or not artifact_id
                    or publication.get('artifact_id') != artifact_id
                    or manifest.get('generated_object', {}).get('artifact_id') != artifact_id
                    or publication.get('source') != source
                    or manifest.get('generation_binding', {}).get('source') != source
                    or publication.get('manifest_sha256') != digest
                    or proof.get('manifest_sha256') != digest
                    or proof.get('snapshot_artifact_id') != artifact_id
                    or proof.get('database_sha256') != manifest.get('database', {}).get('sha256')):
                raise RuntimeError('installed backup snapshot and publication receipt binding differs')
            # These are receipt/path checks only. Candidate independent
            # verification, baseline binding and cutover currentness still run.
            return snapshot
        if snapshot.parent != (DEFAULT_DATA_ROOT / "backups").resolve():
            raise RuntimeError("installed backup command returned a snapshot outside the canonical backup root")
        return snapshot
    return source_backup("pre-first-installed-runtime")


def reuse_rollback_snapshot(snapshot: Path) -> Path:
    """Reuse recovery bytes only when their logical database is still current.

    Rollback restores the database; immutable blobs and journals remain in the
    canonical store. Later append-only files do not require copying the archive
    again. This is local rollback evidence, not a new disaster-recovery backup.
    """
    import_source_modules()
    from lattice.diagnostics import assess_backup, assess_data_root

    snapshot = snapshot.expanduser().resolve(strict=True)
    manifest = json.loads((snapshot / 'snapshot.json').read_bytes())
    if manifest.get('contract_version') == 'LatticeBackup/5.0':
        from lattice.snapshot_verification import verify_snapshot_v5
        verify_snapshot_v5(snapshot, limits=preparation_validation_limits())
        verify_rollback_snapshot_current(snapshot)
        # The final exclusion still refuses active work. A v5 capture is valid
        # while work runs and must never use legacy raw journals as authority.
        return snapshot
    saved = assess_backup(snapshot, limits=preparation_inventory_limits())
    current = assess_data_root(DEFAULT_DATA_ROOT, limits=preparation_inventory_limits())
    if any(current["active_work"].values()):
        raise RuntimeError("cannot reuse rollback snapshot while durable work is active")
    if (saved["state_digest"], saved["schema_version"]) != (current["state_digest"], current["schema_version"]):
        raise RuntimeError("rollback snapshot is stale; capture the current database generation")
    print(f"Reusing verified current rollback snapshot: {snapshot}", flush=True)
    return snapshot


def preparation_inventory_limits():
    from lattice.migration_permit import current_preparation_limits, preparation_deadline
    from lattice.snapshot_index import InventoryLimits
    return InventoryLimits(document_bytes=current_preparation_limits().row_bytes)


def preparation_validation_limits():
    from lattice.migration_permit import current_preparation_limits, preparation_deadline
    from lattice.snapshot_verification import ValidationLimits
    selected = current_preparation_limits()
    return ValidationLimits(spool_bytes=selected.spool_bytes, document_bytes=selected.row_bytes)


def verify_candidate_backup(target: Path, snapshot: Path | None) -> None:
    """Reject a runtime that cannot verify the backup needed for its rollback."""

    if snapshot is None:
        return
    from lattice.migration_permit import current_preparation_limits, preparation_deadline, remaining_seconds
    timeout = remaining_seconds(preparation_deadline())
    run([
        *candidate_python(target, "-c"),
        "import sys,json; from pathlib import Path; from lattice.diagnostics import assess_backup; "
        "from lattice.snapshot_verification import verify_snapshot_v5,ValidationLimits; root=Path(sys.argv[1]); "
        "from lattice.migration_permit import preparation_scope,PreparationLimits; "
        "manifest=json.loads((root/'snapshot.json').read_bytes()); "
        "selected=json.loads(sys.argv[2]); "
        "\nwith preparation_scope(PreparationLimits(spool_bytes=selected['spool_bytes'],row_bytes=selected['document_bytes'],seconds=float(sys.argv[3]))):\n "
        "verify_snapshot_v5(root,limits=ValidationLimits(**selected)) if manifest.get('contract_version')=='LatticeBackup/5.0' else assess_backup(root,limits=__import__('lattice.snapshot_index',fromlist=['InventoryLimits']).InventoryLimits(document_bytes=selected['document_bytes']))",
        str(snapshot), json.dumps(dict(spool_bytes=current_preparation_limits().spool_bytes, document_bytes=current_preparation_limits().row_bytes)), str(timeout),
    ], cwd=target, capture=True, timeout=timeout)


def verify_candidate_workflow_packs(target: Path) -> None:
    """Validate shipped definitions before cutover, independently of external packs."""
    run([
        *candidate_python(target, "-c"),
        "from lattice.config import WORKFLOW_PACK_ROOT; from lattice.workflows import WorkflowRegistry; "
        "failures=WorkflowRegistry(WORKFLOW_PACK_ROOT).catalogue()['failures']; "
        "\nif failures: raise RuntimeError(f'invalid bundled workflow packs: {failures}')",
    ], cwd=target, capture=True)


def candidate_provider_profile_catalog(target: Path) -> dict:
    """Read admitted definitions from the frozen candidate without opening state."""

    result = run([
        *candidate_python(target, "-c"),
        "import json; from lattice.execution import admitted_provider_profiles; from lattice.canonical import canonical_bytes,sha256_bytes; "
        "profiles=[base.select_model(model) for base in admitted_provider_profiles() for model in base.supported_models or (base.model_code,)]; "
        "print(json.dumps({p.profile_id:dict(profile_id=p.profile_id,provider_code=p.provider_code,harness=p.harness,model_code=p.model_code,definition_json=canonical_bytes(p.definition()).decode(),definition_sha256=sha256_bytes(canonical_bytes(p.definition()))) for p in profiles}))",
    ], cwd=target, capture=True)
    catalog = json.loads(result.stdout)
    if not isinstance(catalog, dict) or not catalog:
        raise RuntimeError("candidate runtime returned no provider profile catalog")
    return catalog


def rehearse_candidate_initialization(target: Path, snapshot: Path, root: Path, evidence: Path, *, recovery_descriptor: int | None = None):
    """Authorize initialization only in this independently restored destination.

    The source's copied hold remains history, never rewritten or adopted. The
    inherited socket is single-use; the parent sentinel checks meaningful writes
    while the child retains BEGIN IMMEDIATE through initialization.
    """
    from lattice.canonical import canonical_bytes
    from lattice.migration_permit import destination_identity, current_preparation_limits, preparation_deadline, remaining_seconds, receive_permit_message
    from lattice.store import SCHEMA_VERSION
    binding = destination_identity(root)
    if root.resolve() == DEFAULT_DATA_ROOT.resolve() or root.resolve() == snapshot.resolve() or root.resolve().is_relative_to(snapshot.resolve()):
        raise RollbackSnapshotStale('rehearsal requires an isolated restore destination')
    identity = CutoverIdentity(root/'lattice.sqlite3')
    parent, child = socket.socketpair()
    deadline = preparation_deadline()
    command = [*candidate_python(target, '-c'),
        'import sys;from pathlib import Path;from lattice import LatticeStore,LatticeConfig;'
        'from lattice.migration_permit import MigrationPermit;'
        'LatticeStore(LatticeConfig(data_root=Path(sys.argv[1]),axisvi_root=None),'
        'migration_permit=MigrationPermit(int(sys.argv[2]),deadline=float(sys.argv[3]),rehearsal=True));'
        'import json,os,hashlib; p=Path(sys.argv[4]); q=p.with_suffix(".pending"); '
        'f=q.open("x"); json.dump(dict(root=str(Path(sys.argv[1]).resolve()),module=str(Path(sys.modules["lattice.store"].__file__).resolve()),'
        'grant_sha256=hashlib.sha256((p.parent/"initialization-grant.json").read_bytes()).hexdigest(),'
        'command_sha256=hashlib.sha256((p.parent/"initialization-command.json").read_bytes()).hexdigest()),f); '
        'f.flush(); os.fsync(f.fileno()); f.close(); q.rename(p); '
        'd=os.open(p.parent,os.O_RDONLY); os.fsync(d); os.close(d)',
        str(root), str(child.fileno()), str(deadline), str(evidence/'initialization-complete.json')]
    process = None
    try:
        evidence.mkdir(parents=True, exist_ok=True, mode=0o700)
        # Verified restore may append its own historical-restore receipt. Bind
        # this destination generation; source equivalence is checked by restore
        # verification and Preservation, not by equating its new ledger heads.
        identity.bind_file(snapshot/'snapshot.json')
        identity.bind_file(target/'runtime.json')
        identity.qualified = True
        write_atomic(evidence/'initialization-command.json', canonical_bytes(dict(command=command, cwd=str(target),
            destination_identity=binding, snapshot=str(snapshot),
            snapshot_manifest_sha256=exact_sha256(snapshot/'snapshot.json'))), mode=0o600)
        with (evidence/'initialization.log').open('xb') as log:
            process = subprocess.Popen(command, cwd=target, stdin=subprocess.DEVNULL, stdout=log, stderr=log, pass_fds=(child.fileno(),) + (() if recovery_descriptor is None else (recovery_descriptor,)))
            child.close()
            request = json.loads(receive_permit_message(parent, deadline))
            module = Path(json.loads((target/'runtime.json').read_bytes())['module_locations']['lattice']).resolve().parent/'store.py'
            source_schema = int(json.loads((snapshot/'snapshot.json').read_bytes())['schema_version'])
            expected = dict(contract='LatticeMigrationRehearsal/1.0', root=str(root.resolve()),
                current_schema=source_schema, target_schema=SCHEMA_VERSION, module=str(module),
                pid=process.pid, destination_identity=binding)
            if request != expected or destination_identity(root) != binding:
                # Paths, schema and inode identities only; no rows/environment.
                allowed = set(expected)
                diagnostic = dict(expected=expected, observed={k: request[k] for k in allowed if k in request},
                                  differing_keys=sorted(k for k in allowed if request.get(k) != expected[k]),
                                  destination_identity=destination_identity(root))
                write_atomic(evidence/'binding-refusal.json', canonical_bytes(diagnostic), mode=0o600)
                raise RollbackSnapshotStale(f'rehearsal destination/candidate/schema binding differs; see {evidence / "binding-refusal.json"}')
            identity.verify()
            remaining_seconds(deadline)
            identity.close()
            parent.settimeout(remaining_seconds(deadline))
            write_atomic(evidence/'initialization-grant.json', canonical_bytes(expected), mode=0o600)
            parent.sendall(canonical_bytes(dict(approved=True, request=request, snapshot=str(snapshot),
                manifest_sha256=exact_sha256(snapshot/'snapshot.json')))+b'\n')
            parent.close()
            result = process.wait(timeout=remaining_seconds(deadline))
            if result:
                raise RuntimeError(f'candidate rehearsal initialization failed ({result}); see {evidence / "initialization.log"}')
        return command
    finally:
        parent.close()
        child.close()
        identity.close()
        if process is not None and process.poll() is None:
            # EOF refuses any still-pending grant. Retain a late running child;
            # never terminate a potentially authorized migration underneath it.
            process.wait(timeout=remaining_seconds(deadline))


def qualify_candidate_migration(target: Path, snapshot: Path | None, *, evidence: Path | None = None) -> Path | None:
    """Qualify or resume an exactly bound, retained independent rehearsal.

    Explicit evidence selects one retained home; omission resolves the home
    deterministically from the exact snapshot/candidate/source/configuration.
    No receipt substitutes for later live currentness or publication authority.
    """
    if snapshot is None:
        return None
    from ops.installer_rehearsal import qualify
    return qualify(sys.modules[__name__], target, snapshot, evidence=evidence)


def restore_upgrade_database(snapshot: Path) -> None:
    """Restore the quiesced database before an older runtime may restart.

    Failed-candidate database/WAL bytes remain separately inspectable. Extra
    immutable blobs and journals stay retained; none are removed by rollback.
    """

    from ops import installer_local_rollback as local
    if json.loads((snapshot/'snapshot.json').read_bytes()).get('contract_version') == local.CONTRACT:
        local.restore(sys.modules[__name__], snapshot)
        return
    from lattice.diagnostics import assess_data_root
    from lattice.snapshot import materialized_snapshot_database, verify_snapshot

    manifest = verify_snapshot(snapshot, materialize_inventory=False, limits=preparation_inventory_limits())
    online = manifest.get('contract_version') == 'LatticeBackup/5.0'
    if online:
        from lattice.snapshot_verification import verify_snapshot_v5
        verify_snapshot_v5(snapshot, limits=preparation_validation_limits())
    with materialized_snapshot_database(snapshot, manifest) as source:
        expected_generation = database_generation_at(source) if online else (manifest['state_digest'], int(manifest['schema_version']))
        descriptor, name = tempfile.mkstemp(prefix=".lattice-rollback-", dir=DEFAULT_DATA_ROOT)
        os.close(descriptor)
        staged = Path(name)
        try:
            with closing(sqlite3.connect(source.as_uri() + "?mode=ro", uri=True)) as saved, closing(sqlite3.connect(staged)) as destination:
                schema_query = "SELECT type,name,tbl_name,sql FROM sqlite_master ORDER BY type,name"
                migrations_query = "SELECT * FROM schema_migrations ORDER BY version"
                saved_schema = saved.execute(schema_query).fetchall()
                saved_migrations = saved.execute(migrations_query).fetchall()
                # Materialization retains declared WAL; only SQLite's backup
                # API copies the committed database rather than just main pages.
                saved.backup(destination)
                if destination.execute("PRAGMA journal_mode=DELETE").fetchone()[0] != "delete":
                    raise RuntimeError("rollback staging could not produce a standalone database")
            with closing(sqlite3.connect(staged.as_uri() + "?mode=ro", uri=True)) as check:
                if check.execute(schema_query).fetchall() != saved_schema or check.execute(migrations_query).fetchall() != saved_migrations:
                    raise RuntimeError("rollback staging changed snapshot schema or migration history; active database retained")
            # Validate the staged image against the snapshot before moving any
            # active bytes. State digests alone do not bind schema/migrations.
            prepared_generation = None
            if online:
                prepared = independent_database_report(DEFAULT_DATA_ROOT, database=staged)
                prepared_generation = prepared['state_digest'], prepared['schema_version']
            if not online:
                prepared = assess_data_root(DEFAULT_DATA_ROOT, database_path=staged, limits=preparation_inventory_limits())
                prepared_generation = prepared['state_digest'], prepared['schema_version']
            if prepared_generation != expected_generation:
                raise RuntimeError("rollback staging did not reproduce pre-upgrade state; active database retained")
            staged.chmod(0o600)
            with staged.open("rb") as handle:
                sync_file(handle.fileno())
            archive = DEFAULT_DATA_ROOT / "acceptance" / "failed-upgrades" / f"{time.strftime('%Y%m%dT%H%M%S')}-{uuid.uuid4().hex}"
            archive.mkdir(parents=True, mode=0o700)
            index = archive.parent / "README.md"
            if not index.exists():
                write_atomic(index, b"# Failed upgrades\n\nEach directory retains a stopped candidate database and sidecars before rollback. These private records preserve candidate work and diagnose failed publication; the active database lives at the data root.\n", mode=0o600)
            write_atomic(archive / "README.md", f"# Failed upgrade state\n\nDatabase and SQLite sidecars retained before restoring `{snapshot}`. These bytes preserve candidate work for inspection; they are not the active database.\n".encode(), mode=0o600)
            for name in ("lattice.sqlite3", "lattice.sqlite3-wal", "lattice.sqlite3-shm"):
                path = DEFAULT_DATA_ROOT / name
                if path.is_symlink():
                    raise RuntimeError(f"rollback database path is a symlink: {path}")
                if path.exists():
                    os.replace(path, archive / name)
            sync_tree(archive)
            os.replace(staged, DEFAULT_DATA_ROOT / "lattice.sqlite3")
            sync_directory(DEFAULT_DATA_ROOT)
        finally:
            staged.unlink(missing_ok=True)
    restored_generation = None
    if online:
        restored = independent_database_report(DEFAULT_DATA_ROOT)
        restored_generation = restored['state_digest'], restored['schema_version']
    if not online:
        restored = assess_data_root(DEFAULT_DATA_ROOT, limits=preparation_inventory_limits())
        restored_generation = restored['state_digest'], restored['schema_version']
    if restored_generation != expected_generation:
        raise RuntimeError("rollback database did not reproduce pre-upgrade state; prior runtime remains stopped")


def probe_runtime(target: Path) -> dict[str, str]:
    result = run([
        *candidate_python(target, "-c"),
        "import json,lattice; print(json.dumps({'lattice':lattice.__file__}))",
    ], cwd=target, capture=True)
    value = json.loads(result.stdout)
    if not isinstance(value, dict) or set(value) != {"lattice"} or any(not isinstance(location, str) for location in value.values()):
        raise RuntimeError(f"installed runtime probe returned invalid module locations: {value}")
    return value


def provider_runtime_attestations(*, probe_versions: bool) -> list[dict]:
    """Bind immutable profiles and the exact official CLI entrypoints observed at qualification."""

    from lattice.execution import installed_adapter_status

    # Combined model choices are discovery metadata, not part of the exact
    # immutable base profile sealed into an installed runtime attestation.
    statuses = [{key: value for key, value in item.items() if key != 'available_models'}
        for item in installed_adapter_status(probe_versions=probe_versions)]
    return sorted(statuses, key=lambda item: item["provider_code"])


def runtime_identity(lattice_revision: str, provider_attestations: list[dict]) -> str:
    """Key immutable installations by source and the qualified external CLI state."""

    from lattice.canonical import canonical_bytes

    _validate_provider_attestations(provider_attestations)
    provider_digest = hashlib.sha256(canonical_bytes(provider_attestations)).hexdigest()[:12]
    return f"{release_version()}-{lattice_revision[:12]}-{provider_digest}"


def _validate_provider_attestations(value: object) -> list[dict]:
    from lattice.runtime_attestation import validate_provider_attestations

    try:
        return validate_provider_attestations(value)
    except ValueError as error:
        raise RuntimeError(str(error)) from error


def _generated_object_source(ref: str, *, revision: str | None, sha256: str | None) -> dict[str, str | None]:
    if not ref or (revision is None and sha256 is None):
        raise ValueError("runtime sources require a ref and immutable revision or digest")
    return {"ref": ref, "revision": revision, "sha256": sha256}


def _valid_artifact_id(value: object) -> bool:
    if not isinstance(value, str) or not value.startswith("artifact:"):
        return False
    try:
        return str(uuid.UUID(value.removeprefix("artifact:"))) == value.removeprefix("artifact:")
    except ValueError:
        return False


def _validate_runtime_manifest(manifest: object, *, target: Path, runtime_id: str, lattice_revision: str) -> dict:
    if not isinstance(manifest, dict) or set(manifest) != {"generated_object", "contract_version", "runtime_id", "python", "packages", "module_locations", "source_trees", "provider_attestations"}:
        raise RuntimeError("runtime manifest body is malformed")
    envelope = manifest.get("generated_object")
    required = {"contract_version", "role", "kind", "schema", "artifact_id", "generated_at", "producer", "subject", "sources"}
    if not isinstance(envelope, dict) or set(envelope) != required:
        raise RuntimeError("runtime generated-object envelope is malformed")
    if envelope.get("contract_version") != 1 or envelope.get("role") != "canonical" or envelope.get("kind") != "lattice-installed-runtime" or envelope.get("schema") != {"name": "lattice-installed-runtime", "version": 4} or envelope.get("producer") != {"name": "lattice-installer", "version": "4.0.0"}:
        raise RuntimeError("runtime generated-object contract identity is invalid")
    if not _valid_artifact_id(envelope.get("artifact_id")) or envelope.get("subject") != f"lattice:installed-runtime:{runtime_id}":
        raise RuntimeError("runtime generated-object durable identity is invalid")
    try:
        time.strptime(str(envelope.get("generated_at")), "%Y%m%dT%H%M%S")
    except ValueError as error:
        raise RuntimeError("runtime generated-object timestamp is invalid") from error
    expected_sources = [
        _generated_object_source(f"git:{SOURCE_ROOT}", revision=lattice_revision, sha256=None),
        _generated_object_source(f"file:{SOURCE_ROOT / 'uv.lock'}", revision=None, sha256=exact_sha256(SOURCE_ROOT / "uv.lock")),
    ]
    if envelope.get("sources") != expected_sources:
        raise RuntimeError("runtime target provenance disagrees with its version identity or lockfile")
    expected_python = str((target / ".venv" / "bin" / "python").resolve(strict=True))
    if manifest.get("contract_version") != "LatticeInstalledRuntime/4.0" or manifest.get("runtime_id") != runtime_id or manifest.get("python") != expected_python:
        raise RuntimeError("runtime manifest identity or Python executable is invalid")
    packages = manifest.get("packages")
    locations = manifest.get("module_locations")
    if not isinstance(packages, list) or any(not isinstance(item, str) or not item for item in packages) or not isinstance(locations, dict) or set(locations) != {"lattice"} or any(not isinstance(item, str) or not item for item in locations.values()):
        raise RuntimeError("runtime manifest package or module inventory is malformed")
    try:
        from lattice.runtime_attestation import validate_tree_set

        validate_tree_set(manifest.get("source_trees"))
    except ValueError as error:
        raise RuntimeError("runtime manifest source-tree attestation is malformed") from error
    attestations = _validate_provider_attestations(manifest.get("provider_attestations"))
    if re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+-[0-9a-f]{12}-[0-9a-f]{12}", runtime_id):
        if runtime_id != runtime_identity(lattice_revision, attestations):
            raise RuntimeError("runtime identity disagrees with its provider attestations")
    return manifest


def build_runtime_manifest(*, target: Path, runtime_id: str, lattice_revision: str, packages: list[str], module_locations: dict[str, str], source_trees: dict[str, list[dict[str, str | int]]], provider_attestations: list[dict]) -> dict:
    return {
        "generated_object": {
            "contract_version": 1,
            "role": "canonical",
            "kind": "lattice-installed-runtime",
            "schema": {"name": "lattice-installed-runtime", "version": 4},
            "artifact_id": f"artifact:{uuid.uuid4()}",
            "generated_at": time.strftime("%Y%m%dT%H%M%S"),
            "producer": {"name": "lattice-installer", "version": "4.0.0"},
            "subject": f"lattice:installed-runtime:{runtime_id}",
            "sources": [
                _generated_object_source(f"git:{SOURCE_ROOT}", revision=lattice_revision, sha256=None),
                _generated_object_source(f"file:{SOURCE_ROOT / 'uv.lock'}", revision=None, sha256=exact_sha256(SOURCE_ROOT / "uv.lock")),
            ],
        },
        "contract_version": "LatticeInstalledRuntime/4.0",
        "runtime_id": runtime_id,
        "python": str((target / ".venv" / "bin" / "python").resolve(strict=True)),
        "packages": packages,
        "module_locations": module_locations,
        "source_trees": source_trees,
        "provider_attestations": provider_attestations,
    }


def verify_runtime_target(target: Path, *, runtime_id: str, lattice_revision: str) -> None:
    marker = target / ".pending"
    manifest_path = target / "runtime.json"
    executable = target / ".venv" / "bin" / "lattice"
    if marker.exists() or not manifest_path.is_file() or not executable.is_file():
        raise RuntimeError(f"runtime target is incomplete: {target}")
    try:
        raw = manifest_path.read_bytes()
        manifest = json.loads(raw)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise RuntimeError(f"runtime manifest is unreadable: {manifest_path}") from error
    manifest = _validate_runtime_manifest(manifest, target=target, runtime_id=runtime_id, lattice_revision=lattice_revision)
    if canonical_runtime_manifest(manifest, target / ".venv" / "bin" / "python") != raw:
        raise RuntimeError(f"runtime manifest is not exact RFC 8785 canonical JSON: {manifest_path}")
    locations = probe_runtime(target)
    if locations != manifest["module_locations"]:
        raise RuntimeError(f"runtime module locations changed after installation: recorded={manifest['module_locations']}, actual={locations}")
    if any(str(SOURCE_ROOT) in location for location in locations.values()):
        raise RuntimeError(f"installed runtime still imports a development checkout: {locations}")
    expected_trees = source_tree_inventories()
    if manifest["source_trees"] != expected_trees:
        raise RuntimeError("runtime manifest source-tree attestation disagrees with the immutable source revision")
    actual_trees = installed_tree_inventories(locations)
    if actual_trees != manifest["source_trees"]:
        raise RuntimeError("installed runtime application bytes disagree with the attested source trees")


def install_runtime(lattice_revision: str, *, versions_root: Path | None = None) -> Path:
    versions_root = VERSIONS_ROOT if versions_root is None else versions_root
    attestations = provider_runtime_attestations(probe_versions=True)
    runtime_id = runtime_identity(lattice_revision, attestations)
    target = versions_root / runtime_id
    marker = target / ".pending"
    if target.exists():
        verify_runtime_target(target, runtime_id=runtime_id, lattice_revision=lattice_revision)
        return target
    versions_root.mkdir(parents=True, exist_ok=True, mode=0o700)
    target.mkdir(mode=0o700)
    write_atomic(marker, b"installation is not published\n", mode=0o600)
    try:
        run(["uv", "venv", str(target / ".venv"), "--python", str(source_python())])
        environment = dict(os.environ)
        environment["VIRTUAL_ENV"] = str(target / ".venv")
        run(runtime_sync_arguments(), env=environment)
        locations = probe_runtime(target)
        if any(str(SOURCE_ROOT) in location for location in locations.values()):
            raise RuntimeError(f"installed runtime still imports a development checkout: {locations}")
        source_trees = source_tree_inventories()
        if installed_tree_inventories(locations) != source_trees:
            raise RuntimeError("freshly installed application bytes disagree with the immutable source trees")
        run([str(target / ".venv" / "bin" / "lattice"), "--help"],
            env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"})
        frozen = run(["uv", "pip", "freeze", "--python", str(target / ".venv" / "bin" / "python")], capture=True).stdout.decode().splitlines()
        manifest = build_runtime_manifest(target=target, runtime_id=runtime_id, lattice_revision=lattice_revision, packages=frozen, module_locations=locations, source_trees=source_trees, provider_attestations=attestations)
        write_atomic(target / "runtime.json", canonical_runtime_manifest(manifest, target / ".venv" / "bin" / "python"), mode=0o600)
        sync_tree(target, runtime=True)
        marker.unlink()
        sync_directory(target)
        sync_directory(versions_root)
        verify_runtime_target(target, runtime_id=runtime_id, lattice_revision=lattice_revision)
        return target
    except BaseException:
        shutil.rmtree(target)
        sync_directory(versions_root)
        raise


def install_links(target: Path) -> Path | None:
    for link in (CURRENT_LINK, PREVIOUS_LINK):
        if (link.exists() or link.is_symlink()) and not link.is_symlink():
            raise RuntimeError(f"refusing to replace non-symlink runtime selector: {link}")
    retained = None
    if SHIM.exists() or SHIM.is_symlink():
        if SHIM.is_symlink() or not SHIM.is_file():
            raise RuntimeError(f"refusing to replace unmanaged CLI path: {SHIM}")
        content = SHIM.read_bytes()
        from lattice.historical_cli import retained_dispatcher
        retained = retained_dispatcher(content)
        if retained is None and not managed_shim(content):
            raise RuntimeError(f"refusing to replace unmanaged CLI path: {SHIM}")
    old = CURRENT_LINK.resolve() if CURRENT_LINK.is_symlink() and CURRENT_LINK.exists() else None
    if old is not None and old != target:
        replace_symlink(PREVIOUS_LINK, old)
    replace_symlink(CURRENT_LINK, target)
    SHIM.parent.mkdir(parents=True, exist_ok=True)
    # Retain the exact qualified restore bridge while ordinary commands follow
    # current. Replacing it before resolver qualification would strand aliases.
    write_atomic(SHIM, retained if retained is not None else shim_payload(), mode=0o755)
    return old


def shim_payload() -> bytes:
    """Bind the personal AXISVI deployment while keeping the active runtime swappable."""

    executable = CURRENT_LINK / ".venv" / "bin" / "lattice"
    script = f"#!/bin/sh\n# managed-by: lattice-installer-v1\nexport AXISVI_ROOT={shlex.quote(str(AXISVI_ROOT))}\nexport OUTPORT_BIN={shlex.quote(str(required_binary('outport')))}\nexec {shlex.quote(str(executable))} \"$@\"\n"
    return script.encode("utf-8")


def managed_shim(content: bytes) -> bool:
    executable = CURRENT_LINK / ".venv" / "bin" / "lattice"
    legacy = f"#!/bin/sh\nexport AXISVI_ROOT={shlex.quote(str(AXISVI_ROOT))}\nexec {shlex.quote(str(executable))} \"$@\"\n".encode("utf-8")
    if content == legacy or content == shim_payload():
        return True
    try:
        lines = content.decode("utf-8").splitlines()
        outport_assignment = shlex.split(lines[3])
    except (UnicodeDecodeError, ValueError, IndexError):
        return False
    if lines[:3] != ["#!/bin/sh", "# managed-by: lattice-installer-v1", f"export AXISVI_ROOT={shlex.quote(str(AXISVI_ROOT))}"] or lines[4:] != [f"exec {shlex.quote(str(executable))} \"$@\""]:
        return False
    if len(outport_assignment) != 2 or outport_assignment[0] != "export" or not outport_assignment[1].startswith("OUTPORT_BIN="):
        return False
    candidate = Path(outport_assignment[1].removeprefix("OUTPORT_BIN="))
    try:
        return candidate.is_absolute() and candidate.resolve(strict=True) == required_binary("outport").resolve(strict=True)
    except FileNotFoundError:
        return False


def _symlink_target(path: Path) -> Path | None:
    if not path.exists() and not path.is_symlink():
        return None
    if not path.is_symlink():
        raise RuntimeError(f"deployment selector is not a symlink: {path}")
    try:
        return path.resolve(strict=True)
    except FileNotFoundError as error:
        raise RuntimeError(f"deployment selector is dangling: {path}") from error


def _file_state(path: Path) -> FileState | None:
    if not path.exists() and not path.is_symlink():
        return None
    if path.is_symlink() or not path.is_file():
        raise RuntimeError(f"deployment-owned path is not a regular file: {path}")
    return FileState(content=path.read_bytes(), mode=path.stat().st_mode & 0o777)


def _job_loaded(label: str) -> bool:
    return subprocess.run(["launchctl", "print", f"gui/{os.getuid()}/{label}"], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False).returncode == 0


def capture_publication_state(*, publication_mode='paired') -> PublicationState:
    if publication_mode == 'linux-service-only':
        from ops.installer_linux import capture
        return capture(sys.modules[__name__])
    from ops import installer_backup_preservation as preservation
    preservation.mode(publication_mode)
    saved = preservation.capture(sys.modules[__name__]) if publication_mode != 'paired' else None
    service_path = LAUNCH_AGENTS / f"{SERVICE_LABEL}.plist"
    backup_path = LAUNCH_AGENTS / f"{BACKUP_LABEL}.plist"
    return PublicationState(
        current_target=_symlink_target(CURRENT_LINK),
        previous_target=_symlink_target(PREVIOUS_LINK),
        shim=_file_state(SHIM),
        service_plist=_file_state(service_path),
        backup_plist=_file_state(backup_path),
        service_loaded=_job_loaded(SERVICE_LABEL),
        backup_loaded=_job_loaded(BACKUP_LABEL) if saved is None else saved[1],
        publication_mode=publication_mode,
        preserved_backup=None if saved is None else saved[2],
    )


def verify_preserved_backup(prior):
    if prior.publication_mode == 'linux-service-only':
        from ops.installer_linux import verify
        return verify(sys.modules[__name__], prior)
    from ops.installer_backup_preservation import verify
    verify(sys.modules[__name__], prior)


def recapture_publication_state(prior):
    if prior.publication_mode == 'linux-service-only':
        from ops.installer_linux import capture
        return capture(sys.modules[__name__], previous=prior)
    return (capture_publication_state() if prior.publication_mode == 'paired'
            else capture_publication_state(publication_mode=prior.publication_mode))


def stop_publication_jobs(prior):
    if prior.publication_mode == 'linux-service-only':
        from ops.installer_linux import stop
        return stop(sys.modules[__name__], prior)
    verify_preserved_backup(prior)
    unload_job(SERVICE_LABEL)
    if prior.publication_mode == 'paired':
        unload_job(BACKUP_LABEL)


def _restore_symlink(path: Path, target: Path | None) -> None:
    if target is not None:
        replace_symlink(path, target)
        return
    if path.is_symlink():
        path.unlink()
        sync_directory(path.parent)
    elif path.exists():
        raise RuntimeError(f"refusing to remove non-symlink deployment selector: {path}")


def _restore_file(path: Path, state: FileState | None) -> None:
    if state is not None:
        write_atomic(path, state.content, mode=state.mode)
        return
    if path.is_symlink() or path.exists() and not path.is_file():
        raise RuntimeError(f"refusing to remove unsupported deployment object: {path}")
    path.unlink(missing_ok=True)
    sync_directory(path.parent)


def unload_job(label: str) -> None:
    target = f"gui/{os.getuid()}/{label}"
    if not _job_loaded(label):
        return
    run(["launchctl", "bootout", target])
    deadline = time.monotonic() + LAUNCHD_TRANSITION_TIMEOUT_SECONDS
    while _job_loaded(label):
        if time.monotonic() >= deadline:
            raise RuntimeError(f"launchd did not remove {target} within {LAUNCHD_TRANSITION_TIMEOUT_SECONDS} seconds")
        time.sleep(0.1)


def restore_publication_state(state: PublicationState) -> None:
    """Restore every published selector and supervised job to its exact prior state."""

    if state.publication_mode == 'linux-service-only':
        from ops.installer_linux import restore
        return restore(sys.modules[__name__], state)
    verify_preserved_backup(state)
    service_path = LAUNCH_AGENTS / f"{SERVICE_LABEL}.plist"
    backup_path = LAUNCH_AGENTS / f"{BACKUP_LABEL}.plist"
    failures: list[BaseException] = []

    def attempt(operation) -> None:
        try:
            operation()
        except BaseException as error:
            failures.append(error)

    attempt(lambda: _restore_symlink(CURRENT_LINK, state.current_target))
    attempt(lambda: _restore_symlink(PREVIOUS_LINK, state.previous_target))
    attempt(lambda: _restore_file(SHIM, state.shim))
    attempt(lambda: _restore_file(service_path, state.service_plist))
    if state.publication_mode == 'paired':
        attempt(lambda: _restore_file(backup_path, state.backup_plist))
        if state.backup_loaded and state.backup_plist is None:
            failures.append(RuntimeError("prior backup job was loaded without a recoverable plist"))
        else:
            attempt(lambda: reload_job(BACKUP_LABEL, backup_path) if state.backup_loaded else unload_job(BACKUP_LABEL))
    if state.service_loaded and state.service_plist is None:
        failures.append(RuntimeError("prior service job was loaded without a recoverable plist"))
    else:
        attempt(lambda: reload_job(SERVICE_LABEL, service_path) if state.service_loaded else unload_job(SERVICE_LABEL))
    attempt(lambda: verify_preserved_backup(state))
    if failures:
        raise BaseExceptionGroup("Lattice publication rollback was incomplete", failures)


def _encode_file_state(state: FileState | None) -> dict | None:
    if state is None:
        return None
    return {"content_b64": base64.b64encode(state.content).decode("ascii"), "mode": state.mode}


def _decode_file_state(value: dict | None) -> FileState | None:
    if value is None:
        return None
    return FileState(content=base64.b64decode(value["content_b64"], validate=True), mode=int(value["mode"]))


def encode_publication_state(state: PublicationState) -> dict:
    result = {
        "current_target": None if state.current_target is None else str(state.current_target),
        "previous_target": None if state.previous_target is None else str(state.previous_target),
        "shim": _encode_file_state(state.shim),
        "service_plist": _encode_file_state(state.service_plist),
        "backup_plist": _encode_file_state(state.backup_plist),
        "service_loaded": bool(state.service_loaded),
        "backup_loaded": bool(state.backup_loaded),
        "publication_mode": state.publication_mode,
        "preserved_backup": state.preserved_backup,
    }
    if state.linux is not None:
        result['linux'] = state.linux
    return result


def decode_publication_state(value: dict) -> PublicationState:
    from ops.installer_backup_preservation import mode
    selected = value.get('publication_mode', 'paired')
    if selected == 'linux-service-only':
        from ops.installer_linux import validate_state
        validate_state(value.get('linux'))
        if (value.get('preserved_backup') is not None or value.get('service_plist') is not None
                or value.get('backup_plist') is not None or value.get('backup_loaded')
                or value.get('current_target') is not None):
            raise MaintenanceRecoveryRefused('Linux source predecessor cannot masquerade as a managed or launchd installation')
    else:
        mode(selected)
        if value.get('linux') is not None:
            raise MaintenanceRecoveryRefused('launchd publication cannot carry Linux controls')
    if selected == 'paired' and value.get('preserved_backup') is not None:
        raise MaintenanceRecoveryRefused('paired recovery cannot carry a preserved backup binding')
    if selected == 'service-only-preserve-backup' and not value.get('preserved_backup'):
        raise MaintenanceRecoveryRefused('service-only recovery lacks its exact backup binding')
    return PublicationState(
        current_target=None if value["current_target"] is None else Path(value["current_target"]),
        previous_target=None if value["previous_target"] is None else Path(value["previous_target"]),
        shim=_decode_file_state(value["shim"]),
        service_plist=_decode_file_state(value["service_plist"]),
        backup_plist=_decode_file_state(value["backup_plist"]),
        service_loaded=bool(value["service_loaded"]),
        backup_loaded=bool(value["backup_loaded"]),
        publication_mode=selected,
        preserved_backup=value.get("preserved_backup"),
        linux=value.get('linux'),
    )


def maintenance_record_path() -> Path:
    return DEFAULT_DATA_ROOT / MAINTENANCE_RECORD



def service_only_recovery_entrypoint():
    """Retain the native recovery command and its actual installer dependencies.

    The source revision makes the command reconstructible if the checkout moves;
    exact module hashes refuse recovery through changed control flow. Retain this
    checkout until maintenance completes, as for ordinary installer recovery.
    """
    from ops import installer_local_rollback as local
    paths = (Path(__file__).resolve(), Path(local.__file__).resolve(),
             Path(__file__).with_name('installer_backup_preservation.py').resolve(),
             Path(__file__).with_name('installer_local_adoption.py').resolve())
    return dict(kind='canonical-installer', source_revision=git_revision(SOURCE_ROOT),
                command=[str(source_python()), '-B', str(paths[0]), '--recover'],
                installer_files={str(path): exact_sha256(path) for path in paths})


def validate_recovery_entrypoint(entry):
    if not isinstance(entry, dict) or not entry.get('command') or not entry.get('installer_files'):
        raise MaintenanceRecoveryRefused('service-only recovery requires its retained mode-aware entrypoint')
    if entry.get('kind') != 'canonical-installer':
        # Retained reviewed /2 packets remain recoverable through their original
        # exact parent command; they are never reinterpreted as native commands.
        if not entry.get('plan_sha256'):
            raise MaintenanceRecoveryRefused('unrecognized service-only recovery entrypoint')
        return
    from ops import installer_local_rollback as local
    paths = (Path(__file__).resolve(), Path(local.__file__).resolve(),
             Path(__file__).with_name('installer_backup_preservation.py').resolve(),
             Path(__file__).with_name('installer_local_adoption.py').resolve())
    expected_command = [str(source_python()), '-B', str(paths[0]), '--recover']
    if (entry['command'] != expected_command or not entry.get('source_revision')
            or entry['installer_files'] != {str(path): exact_sha256(path) for path in paths}):
        raise MaintenanceRecoveryRefused('retained native recovery entrypoint changed; reconstruct its source revision before recovery')


def validate_maintenance_record(record):
    # /2 changes recovery semantics: /1 readers must refuse it rather than
    # silently restore a preserved backup as part of a paired publication.
    if not isinstance(record, dict):
        raise MaintenanceRecoveryRefused('unrecognized maintenance record')
    contract = record.get('contract_version')
    from ops import installer_backup_selection as backup_selection
    if contract == backup_selection.CONTRACT:
        backup_selection.validate(sys.modules[__name__], record)
        return record
    from ops import installer_linux as linux
    if contract not in (MAINTENANCE_RECORD_CONTRACT, SERVICE_ONLY_MAINTENANCE_CONTRACT, linux.CONTRACT):
        raise MaintenanceRecoveryRefused('unrecognized maintenance contract; inspect retained recovery entrypoint')
    selected = record.get('publication_mode', 'paired')
    prior = decode_publication_state(record['prior'])
    expected = {MAINTENANCE_RECORD_CONTRACT: 'paired', SERVICE_ONLY_MAINTENANCE_CONTRACT: 'service-only-preserve-backup', linux.CONTRACT: linux.MODE}[contract]
    if selected != expected or prior.publication_mode != expected:
        raise MaintenanceRecoveryRefused('maintenance contract/publication mode differs from prior')
    if expected == linux.MODE:
        if record.get('recovery_entrypoint') != linux.recovery_entrypoint(sys.modules[__name__]):
            raise MaintenanceRecoveryRefused('Linux recovery entrypoint changed; reconstruct retained source and configuration')
        if record.get('linux_candidate_unit') is not None:
            _decode_file_state(record['linux_candidate_unit'])
    elif expected != 'paired':
        entry = record.get('recovery_entrypoint')
        validate_recovery_entrypoint(entry)
    elif record.get('recovery_entrypoint') is not None:
        raise MaintenanceRecoveryRefused('paired recovery cannot carry a service-only entrypoint')
    return record


def read_maintenance_record() -> dict | None:
    path = maintenance_record_path()
    if not path.exists():
        return None
    record = json.loads(path.read_bytes())
    validate_maintenance_record(record)
    from ops.installer_backup_selection import CONTRACT as backup_selection_contract
    if (record.get('contract_version') != backup_selection_contract
            and record.get("phase") not in {"production-admitting", "admission", "local-preparing", "stopped", "migrating", "launching", "restoring", "restored"}):
        raise RuntimeError(f"unrecognized maintenance phase at {path}; inspect before continuing")
    return record


def write_maintenance_record(*, phase: str, prior: PublicationState, snapshot: Path | None, target: Path, target_version: str, extra: dict | None = None, preparation_limits=None) -> dict:
    """Operational state for recovery; fsync+rename so it survives SIGKILL/power loss.

    Phases: stopped (writers stopped, database untouched), migrating (candidate
    may have changed the database), launching (candidate jobs bootstrapped and
    may admit new work). Written before the action each phase names.
    """
    from ops import installer_linux as linux
    record = {
        "contract_version": (MAINTENANCE_RECORD_CONTRACT if prior.publication_mode == 'paired'
                             else linux.CONTRACT if prior.publication_mode == linux.MODE else SERVICE_ONLY_MAINTENANCE_CONTRACT),
        "pid": os.getpid(),
        "started_at": time.strftime("%Y%m%dT%H%M%S"),
        "phase": phase,
        "snapshot": None if snapshot is None else str(snapshot),
        "target": str(target),
        "target_version": target_version,
        "prior": encode_publication_state(prior),
        "publication_mode": prior.publication_mode,
    }
    retained = read_maintenance_record()
    if prior.publication_mode != 'paired':
        record['recovery_entrypoint'] = (retained['recovery_entrypoint'] if retained is not None
                                        else linux.recovery_entrypoint(sys.modules[__name__]) if prior.publication_mode == linux.MODE
                                        else service_only_recovery_entrypoint())
    if retained is not None and retained.get("target") == str(target) and retained.get("prior") == record["prior"]:
        for key in ("admission", "migration_evidence", "preparation", "local_rollback", "local_rollback_adoption", "linux_candidate_unit"):
            if key in retained:
                record[key] = retained[key]
    from lattice.migration_permit import current_preparation_limits, preparation_deadline
    accepted = (preparation_limits if preparation_limits is not None else current_preparation_limits()).identity()
    if "preparation" in record and record["preparation"] != accepted:
        raise MaintenanceRecoveryRefused("preparation limits differ from retained maintenance input")
    record["preparation"] = accepted
    record.update(extra or {})
    validate_maintenance_record(record)
    write_atomic(maintenance_record_path(), json.dumps(record, sort_keys=True, indent=1).encode(), mode=0o600)
    return record


class AdmissionHandover:
    """Public maintenance protocol with durable intent before every request.

    This prepares a hold, not a cutover permit. Snapshot equality and candidate
    qualification still need an independently verified maintenance-tail binding
    before the caller may stop the service. Recovery can reconstruct this
    object from maintenance.json even when an HTTP response was lost.
    """

    def __init__(self, client, record: dict, *, _publication=False):
        if record["phase"] not in ("admission", "local-preparing") and not (_publication and record["phase"] in ("stopped", "launching", "restored")):
            raise MaintenanceRecoveryRefused("canonical publication recovery requires its verified cutover handover; admission-only recovery cannot release it")
        self.client = client
        self.record = record
        self.control = record["admission"]

    @classmethod
    def prepare(cls, client, *, prior: PublicationState, snapshot: Path | None, target: Path):
        if read_maintenance_record() is not None:
            raise MaintenanceRecoveryRefused("resolve the retained maintenance record before preparing another hold")
        status = client.maintenance_status()
        # Serving history may name a prior device or copied-image identity.
        # A fresh hold binds the independently checked current target below;
        # expected_event_id still excludes a concurrent maintenance successor.
        if status.get("phase") != "serving":
            raise MaintenanceRecoveryRefused("maintenance is already held or its target identity changed")
        identity = status["identity"]
        root = DEFAULT_DATA_ROOT.resolve(strict=True)
        directory, database = root.stat(), (root / "lattice.sqlite3").stat()
        with closing(sqlite3.connect((root / "lattice.sqlite3").as_uri() + "?mode=ro", uri=True)) as conn:
            origin = conn.execute("SELECT applied_at FROM schema_migrations ORDER BY version LIMIT 1").fetchone()[0]
        expected = dict(root=str(root), root_device=directory.st_dev, root_inode=directory.st_ino,
                        database_device=database.st_dev, database_inode=database.st_ino, schema_origin=origin)
        if identity != expected:
            raise MaintenanceRecoveryRefused("maintenance endpoint does not describe the installer database")
        control = {"maintenance_id": "installer-" + uuid.uuid4().hex, "owner": "lattice-installer",
                   "identity": expected, "initial_event_id": status["event_id"],
                   "event_id": status["event_id"], "phase": "prepared", "pending_request": None}
        record = write_maintenance_record(phase="admission", prior=prior, snapshot=snapshot, target=target,
                                         target_version=installed_runtime_version(target), extra={"admission": control})
        return cls(client, record)

    def _save(self) -> None:
        write_atomic(maintenance_record_path(), json.dumps(self.record, sort_keys=True, indent=1).encode(), mode=0o600)

    def status(self) -> dict:
        status = self.client.maintenance_status()
        preparing = (self.control["phase"] == "prepared" and status.get("phase") == "serving"
                     and status.get("event_id") == self.control["initial_event_id"])
        if (status.get("identity") != self.control["identity"]
                or (status.get("identity_matches") is not True and not preparing)):
            raise MaintenanceRecoveryRefused("maintenance target changed; retained hold requires inspection")
        if status["phase"] == "serving":
            # Either the prepared drain never landed, or this exact hold was
            # released. A foreign completed hold is not ours to acknowledge.
            unchanged = status["event_id"] == self.control["initial_event_id"]
            ours = (status.get("maintenance_id"), status.get("owner")) == (self.control["maintenance_id"], self.control["owner"])
            if not (unchanged or ours):
                raise MaintenanceRecoveryRefused("maintenance revision changed to another owner's publication")
        elif (status.get("maintenance_id"), status.get("owner")) != (self.control["maintenance_id"], self.control["owner"]):
            raise MaintenanceRecoveryRefused("another owner holds maintenance; no transition was sent")
        return status

    def transition(self, action: str, *, deadline_epoch: int | None = None) -> dict:
        from lattice.canonical import canonical_bytes, sha256_bytes
        from lattice.contracts import MaintenanceTransitionV1

        def wire_request(value) -> dict:
            # Match the established public client/runtime digest. Older retained
            # intents include null adoption fields; normalize them for hashing
            # without rewriting historical ledger evidence.
            request = MaintenanceTransitionV1.model_validate(value)
            excluded = {"restore_receipt", "source_identity"} if request.action != "adopt-restore" else set()
            return request.model_dump(mode="json", exclude=excluded)

        status = self.status()
        expected_phase = {"drain": "draining", "freeze": "frozen", "release": "serving"}[action]
        pending = self.control["pending_request"]
        replay = None
        if pending is not None:
            sha = sha256_bytes(canonical_bytes(wire_request(pending)))
            if status.get("request_sha256") == sha:
                if pending["action"] == action and status["phase"] == expected_phase:
                    self.control.update(event_id=status["event_id"], phase=status["phase"], pending_request=None)
                    self._save()
                    return status
                if pending["action"] == action:
                    replay = pending  # release may be admitted but still recovering
                elif action != "release":
                    raise MaintenanceRecoveryRefused("reconcile the pending maintenance request before advancing")
            elif status["event_id"] != pending["expected_event_id"]:
                raise MaintenanceRecoveryRefused("uncertain maintenance request has a different ledger successor")
            elif pending["action"] != action and action != "release":
                raise MaintenanceRecoveryRefused("reconcile the pending maintenance request before advancing")
        if status["phase"] == expected_phase and (action == "release" or status.get("maintenance_id") == self.control["maintenance_id"]):
            self.control.update(event_id=status["event_id"], phase=status["phase"], pending_request=None)
            self._save()
            return status
        request = wire_request(replay or MaintenanceTransitionV1(action=action, maintenance_id=self.control["maintenance_id"],
            owner=self.control["owner"], reason="verified runtime publication", identity=self.control["identity"],
            expected_event_id=status["event_id"], deadline_epoch=deadline_epoch))
        self.control["pending_request"] = request
        self._save()  # Lost response or parent death must leave the exact request.
        result = self.client.maintenance_transition(request)
        # Read admitted state separately: transport success is not a ledger oracle.
        admitted = self.status()
        request_sha = sha256_bytes(canonical_bytes(wire_request(request)))
        if (admitted["phase"] != expected_phase or admitted.get("request_sha256") != request_sha
                or result.get("event_id") != admitted["event_id"]):
            raise MaintenanceRecoveryRefused("maintenance request did not reach its exact ledger successor")
        self.control.update(event_id=admitted["event_id"], phase=admitted["phase"], pending_request=None)
        self._save()
        return admitted

    def drain_and_freeze(self, *, timeout_seconds: float = QUIESCENCE_WAIT_SECONDS) -> dict:
        if not 0 < timeout_seconds <= QUIESCENCE_WAIT_SECONDS:
            raise ValueError("drain budget must be positive and within the installer quiescence budget")
        if self.status()["phase"] == "frozen":
            return self.transition("freeze")
        deadline = time.monotonic() + timeout_seconds
        self.transition("drain", deadline_epoch=int(time.time() + timeout_seconds))
        while True:
            status = self.status()
            blockers = status["blockers"]
            if not blockers["items"] and not blockers["truncated"] and not status.get("local_blockers", ()):
                return self.transition("freeze")
            if time.monotonic() >= deadline:
                raise MaintenanceRecoveryRefused("maintenance drain budget exhausted; durable hold retained for explicit release/recovery")
            time.sleep(min(QUIESCENCE_POLL_SECONDS, max(0, deadline - time.monotonic())))

    def confirm_pending_release(self) -> dict | None:
        """Read the exact release receipt without resubmitting the transition."""
        from lattice.canonical import canonical_bytes, sha256_bytes

        pending = self.control["pending_request"]
        if pending is None or pending["action"] != "release":
            return None
        admitted = self.status()
        if (admitted["phase"] != "serving"
                or admitted["event_id"] == pending["expected_event_id"]
                or admitted.get("request_sha256") != sha256_bytes(canonical_bytes(pending))):
            return None
        self.control.update(event_id=admitted["event_id"], phase="serving", pending_request=None)
        self._save()
        return admitted


def clear_maintenance_record(*, backup_selection=False) -> None:
    retained = read_maintenance_record()
    if retained is not None and (retained.get('phase') == 'backup-selecting') != backup_selection:
        raise MaintenanceRecoveryRefused('maintenance clear operation differs from retained ownership')
    if retained is not None and retained.get('publication_mode', 'paired') != 'paired':
        verify_preserved_backup(decode_publication_state(retained['prior']))
    path = maintenance_record_path()
    path.unlink(missing_ok=True)
    sync_directory(path.parent)


def append_stream_heads(database: Path) -> dict[str, list]:
    """(count, max seq) of the append-only streams: admitted-work evidence.

    Kept for legacy and current recovery records: a cutover sentinel is process
    local and cannot strengthen a fresh recovery operator's durable evidence.
    """
    heads: dict[str, list] = {}
    if not database.is_file():
        return heads
    connection = sqlite3.connect(f"file:{database}?mode=ro", uri=True, timeout=30)
    try:
        present = {str(row[0]) for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        for table in ("events", "ledger_changes", "append_integrity", "attempts", "runs", "workflow_commands", "conversation_imports"):
            if table in present:
                count = connection.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0]
                seq = connection.execute(f'SELECT MAX(seq) FROM "{table}"').fetchone()[0] if table in ("events", "ledger_changes", "append_integrity") else None
                heads[table] = [int(count), seq]
    finally:
        connection.close()
    return heads


@contextmanager
def candidate_writer_exclusion():
    """Hold LOCK_EX on the writer lock for the whole restore.

    The migration child inherits a LOCK_SH description taken by the installer
    before spawning (`migrate_database_for_publication`), so an orphan left by
    SIGKILL still holds it from its first instruction until exit. Exclusive
    acquisition therefore proves no migration writer exists, and keeping it held
    through the restore keeps one from appearing.
    """
    path = DEFAULT_DATA_ROOT / MAINTENANCE_WRITER_LOCK
    descriptor = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        deadline = time.monotonic() + MAINTENANCE_WRITER_WAIT_SECONDS
        while True:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise RuntimeError(f"a candidate migration process still holds {path}; stop it before recovery")
                time.sleep(0.2)
        yield
    finally:
        fcntl.flock(descriptor, fcntl.LOCK_UN)
        os.close(descriptor)


def protected_rollback(*, prior: PublicationState, snapshot: Path | None, target: Path, started: bool, baseline_heads: dict | None, record: bool, exclude_writers: bool) -> None:
    """Refuse admitted work under the same admission locks used for cutover.

    Recovery owns the writer exclusion through database restoration. The
    restored phase is durable before restarting prior jobs, so an interrupted
    restart never causes a later operator to overwrite work served by the prior
    runtime. Internal non-recorded calls retain the legacy test seam.
    """
    verify_preserved_backup(prior)
    database = DEFAULT_DATA_ROOT / "lattice.sqlite3"
    with rollback_section():
        with candidate_writer_exclusion() if exclude_writers else nullcontext():
            with upgrade_quiescence() if record else nullcontext():
                if snapshot is not None and started:
                    heads = append_stream_heads(database)
                    if heads != baseline_heads:
                        message = (
                            f"candidate {target.name} admitted work after it started; "
                            "candidate preserved, database not restored; inspect the retained maintenance record"
                        )
                        if record:
                            retained = read_maintenance_record()
                            if retained is not None:
                                retained.update(refusal=message, refused_at=time.strftime("%Y%m%dT%H%M%S"))
                                write_atomic(maintenance_record_path(), json.dumps(retained, sort_keys=True).encode(), mode=0o600)
                        raise MaintenanceRecoveryRefused(message)
                if record or snapshot is not None:
                    stop_publication_jobs(prior)
            if snapshot is not None:
                if record:
                    write_maintenance_record(phase="restoring", prior=prior, snapshot=snapshot, target=target, target_version=installed_runtime_version(target))
                restore_upgrade_database(snapshot)
            if record and read_maintenance_record()['phase'] != 'restored':
                write_maintenance_record(phase="restored", prior=prior, snapshot=snapshot, target=target, target_version=installed_runtime_version(target))
        restore_publication_state(prior)
        if (prior.current_target is not None or prior.linux is not None) and prior.service_loaded:
            if record:
                finish_prior_publication(prior)
            else:
                verify_prior_service(prior)
        if record:
            clear_maintenance_record()


def installer_maintenance_client():
    """Bind the public client to this installer's root, without minting a token."""
    import_source_modules()
    from lattice.client import LatticeClient
    from lattice.config import LatticeConfig
    from lattice.outport import resolve_lattice_service
    from lattice.security import ensure_cli_token

    config = LatticeConfig(data_root=DEFAULT_DATA_ROOT, axisvi_root=AXISVI_ROOT)
    if not config.operator_token.is_file():
        raise MaintenanceRecoveryRefused("operator token is absent; retained admission hold was not changed")
    service = resolve_lattice_service(AXISVI_ROOT)
    return LatticeClient(service.loopback_url, ensure_cli_token(config.operator_token), f"127.0.0.1:{service.port}")


def recover_maintenance(*, preparation_limits=None, local_preparation_identity=None, published_target: Path | None = None) -> bool:
    """Resolve retained maintenance and optionally require that exact candidate to be published."""
    from lattice.migration_permit import PreparationLimits, preparation_scope
    # Validating a retained entry hashes its installer files. That first read
    # needs a fresh allowance too, before its exact retained limits are known.
    with preparation_scope(preparation_limits or PreparationLimits(), independent=True):
        record = read_maintenance_record()
    retained = record.get('preparation') if record else None
    accepted = PreparationLimits.from_mapping(retained['limits']) if retained else PreparationLimits()
    if retained is not None and accepted.identity() != retained:
        raise MaintenanceRecoveryRefused('retained preparation identity differs')
    if preparation_limits is not None and preparation_limits != accepted and record is not None:
        raise MaintenanceRecoveryRefused('explicit preparation limits differ from retained recovery input')
    # Recovery owns a fresh allowance with the exact retained limits, rather
    # than inheriting the failed operation's exhausted deadline or spool charge.
    with preparation_scope(accepted, independent=True):
        return _recover_maintenance(local_preparation_identity=local_preparation_identity, published_target=published_target)


def _recover_maintenance(*, local_preparation_identity=None, published_target: Path | None = None) -> bool:
    """Consume an interrupted maintenance record. Caller holds `maintenance_lock`.

    An exact healthy candidate is retained. Otherwise `protected_rollback`
    applies the same admission guard, writer exclusion, and restore as in-process
    failure. With `published_target`, success requires keeping that candidate.
    """
    record = read_maintenance_record()
    if record is None:
        return False
    if record['phase'] == 'backup-selecting':
        from ops.installer_backup_selection import recover
        return recover(sys.modules[__name__], record) and published_target is None
    if record['phase'] == 'production-admitting':
        raise MaintenanceRecoveryRefused('production marker transition retained; resume admit_production_writers with its exact plan, qualification and reviewed validator; rollback is forbidden')
    phase = record["phase"]
    prior = decode_publication_state(record["prior"])
    if record.get('publication_mode', 'paired') != prior.publication_mode:
        raise MaintenanceRecoveryRefused('retained publication mode differs')
    verify_preserved_backup(prior)
    snapshot = None if record["snapshot"] is None else Path(record["snapshot"])
    target = Path(record["target"])
    print(f"Recovering interrupted maintenance: phase {phase}, pid {record['pid']}, started {record['started_at']}", flush=True)
    if phase == 'local-preparing':
        if recapture_publication_state(prior) != prior:
            raise MaintenanceRecoveryRefused('local preparation publication controls changed; retained image not consumed')
        if local_preparation_identity is not None:
            release_unchanged_local_preparation(record, local_preparation_identity)
            return published_target is None
        # No migration has been dispatched. Ordinary entry rebinds exact inputs
        # and compares current source to the retained image under quiescence.
        print('Local preparation retained for ordinary installer resume; no copy or migration repeated',flush=True)
        return published_target is None
    if phase == "admission":
        # No canonical migration or publication is authorized by this phase.
        # Never send it through the database-restoration branch below.
        if recapture_publication_state(prior) != prior:
            raise MaintenanceRecoveryRefused("publication controls changed during pre-cutover admission; database and hold retained")
        AdmissionHandover(installer_maintenance_client(), record).transition("release")
        clear_maintenance_record()
        print("Pre-cutover admission released; prior publication and database retained", flush=True)
        return published_target is None
    if phase == "launching":
        try:
            if record.get('admission') is not None:
                wait_publication_endpoint(target, record['target_version'])
            else:
                verify_live_service(target.name, record['target_version'])
        except RuntimeError:
            # Only an endpoint/startup failure may select guarded rollback.
            # Once release begins, preserve its durable intent on any failure.
            pass
        else:
            if record.get('admission') is not None:
                release_publication_admission(target, record['target_version'])
                verify_live_service(target.name, record['target_version'])
            verify_preserved_backup(prior)
            clear_maintenance_record()
            print("Interrupted publication released and healthy; keeping the candidate", flush=True)
            return published_target is None or target == published_target
    if phase in ("stopped", "restored") and prior.service_loaded and (prior.current_target is not None or prior.linux is not None) and prior_publication_matches(prior):
        # Loaded controls are not readiness. A held endpoint is the boundary
        # before local identity adoption and owned public release.
        try:
            if record.get('admission') is not None:
                wait_publication_endpoint(prior.current_target, installed_runtime_version(prior.current_target))
            else:
                verify_prior_service(prior)
        except RuntimeError:
            pass
        else:
            finish_prior_publication(prior)
            clear_maintenance_record()
            print("Prior publication released and healthy; nothing to restore", flush=True)
            return published_target is None
    if record.get('local_rollback') and phase == 'migrating' and not (Path(record['local_rollback'])/'authorized.json').exists():
        # No grant was sent. A late old-runtime commit must survive a refused
        # handshake; the child lock is still excluded before restarting jobs.
        snapshot = None
    protected_rollback(prior=prior, snapshot=snapshot if phase not in ("stopped", "restored") else None, target=target, started=phase == "launching", baseline_heads=record.get("post_migration_heads"), record=True, exclude_writers=phase not in ("stopped", "restored"))
    print("Interrupted maintenance recovered; prior publication restored", flush=True)
    return published_target is None


def release_unchanged_local_preparation(record, identity):
    """Release a failed copy's hold only with its still-live source sentinel.

    No database image is consumed. A fresh operator without that sentinel keeps
    the existing identical-input resume route; persisted metadata is no grant.
    """
    from lattice import LatticeStore
    from lattice.restricted_upgrade import _schema, admitted_reference
    from lattice.snapshot_index import job_connect
    home = Path(record['local_rollback'])
    prior = decode_publication_state(record['prior'])
    with candidate_writer_exclusion():
        with upgrade_quiescence():
            if record['phase'] != 'local-preparing' or any((home/name).exists() for name in ('canonical-command.json', 'authorized.json')):
                raise MaintenanceRecoveryRefused('local preparation may have dispatched migration; retained recovery required')
            identity.assert_unchanged()
            if recapture_publication_state(prior) != prior:
                raise MaintenanceRecoveryRefused('local preparation publication controls changed; retained recovery required')
            # Drift proof is not an integrity proof. Independently validate the
            # untouched predecessor before reopening admissions, without Store
            # construction, migration, journal-mode changes or restore writes.
            access = object.__new__(LatticeStore)
            with closing(job_connect(identity.database.resolve().as_uri()+'?mode=ro', uri=True)) as db:
                db.row_factory = sqlite3.Row
                db.execute('BEGIN')
                versions = [row[0] for row in db.execute('SELECT version FROM schema_migrations ORDER BY version')]
                if versions not in (list(range(1, 17)), list(range(1, 18))):
                    raise MaintenanceRecoveryRefused('local preparation source migration history differs')
                admitted_reference(access, _schema(db), version=versions[-1])
                if [tuple(row) for row in db.execute('PRAGMA integrity_check')] != [('ok',)]:
                    raise MaintenanceRecoveryRefused('local preparation source integrity failure')
                if db.execute('PRAGMA foreign_key_check').fetchone() is not None:
                    raise MaintenanceRecoveryRefused('local preparation source foreign key failure')
                access._validate_integrity(db)
            identity.assert_unchanged()
        # The admission endpoint must write its release; end SQLite quiescence
        # first, while retaining exclusion of candidate migration children.
        if record.get('admission') is not None:
            AdmissionHandover(installer_maintenance_client(), record).transition('release')
        if prior.service_loaded and (prior.current_target is not None or prior.linux is not None):
            verify_prior_service(prior, timeout_seconds=60)
        clear_maintenance_record()
    print('Failed local preparation released; unchanged prior database and publication retained', flush=True)


def migrate_database_for_publication(target: Path, snapshot: Path | None, *, migration_permit=None) -> None:
    """Finish fallible migration before starting the service-readiness clock.

    Store migration may first take a full crash-consistent snapshot. That work
    has its own retained process/log boundary and cannot fit a small HTTP boot
    deadline. Publication's rollback owns any database changes from this point.
    The installer takes LOCK_SH on the writer lock before spawning and passes the
    same descriptor to the child, so the child holds it from exec until exit even
    if the installer dies first; recovery proves absence with LOCK_EX.
    """
    if snapshot is None:
        return
    print(f"Migrating canonical state with {target.name} before service startup", flush=True)
    descriptor = os.open(DEFAULT_DATA_ROOT / MAINTENANCE_WRITER_LOCK, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_SH)
        if migration_permit is None:
            run([
                *candidate_python(target, '-c'),
                'import sys; from pathlib import Path; from lattice import LatticeStore,LatticeConfig; LatticeStore(LatticeConfig(data_root=Path(sys.argv[1]),axisvi_root=Path(sys.argv[2])))',
                str(DEFAULT_DATA_ROOT), str(AXISVI_ROOT),
            ], cwd=target, pass_fds=(descriptor,))
        else:
            migration_permit.run(descriptor)
    finally:
        os.close(descriptor)
    print('Canonical migration completed; starting service readiness', flush=True)


def publish_runtime(target: Path, *, snapshot: Path | None = None, prior: PublicationState | None = None, record: bool = False, migration_permit=None, finish_preparation: Callable[[], None] | None = None, provider_execution_seconds: str | None = None) -> None:
    from lattice.migration_permit import current_preparation_limits
    # Resource ownership ends before startup; the exact selected configuration
    # remains publication/recovery input after that dynamic scope is closed.
    publication_limits = current_preparation_limits()
    prior = prior or capture_publication_state()
    if prior.publication_mode == 'linux-service-only' and not record:
        raise MaintenanceRecoveryRefused('Linux publication requires a retained native maintenance record before migration')
    duration = publication_provider_seconds(prior, provider_execution_seconds)
    verify_preserved_backup(prior)
    started = False
    baseline_heads: dict | None = None
    try:
        version = installed_runtime_version(target)
        if record:
            write_maintenance_record(phase="migrating", prior=prior, snapshot=snapshot, target=target, target_version=version)
        if migration_permit is None:
            migrate_database_for_publication(target, snapshot)
        else:
            migrate_database_for_publication(target, snapshot, migration_permit=migration_permit)
            migration_permit.verify_outcome()
        if snapshot is not None:
            baseline_heads = append_stream_heads(DEFAULT_DATA_ROOT / "lattice.sqlite3")
        # Preparation owns migration and its independent outcome checks. End
        # that budget before selectors/startup, whose own readiness and recovery
        # contracts must determine the publication outcome.
        if finish_preparation is not None:
            finish_preparation()
        if record:
            write_maintenance_record(phase="launching", prior=prior, snapshot=snapshot, target=target, target_version=version, extra={"post_migration_heads": baseline_heads}, preparation_limits=publication_limits)
        install_links(target)
        started = True
        if prior.publication_mode == 'linux-service-only':
            from ops.installer_linux import publish
            publish(sys.modules[__name__], target, prior, duration)
        elif prior.publication_mode == 'paired':
            install_launchd(target, provider_execution_seconds=duration)
        else:
            install_launchd(target, preserved=prior, provider_execution_seconds=duration)
        if record and read_maintenance_record().get("admission") is not None:
            release_publication_admission(target, version)
        verify_live_service(target.name, version)
        verify_preserved_backup(prior)
    except BaseException as publication_error:
        if record:
            raise
        try:
            protected_rollback(prior=prior, snapshot=snapshot, target=target, started=started, baseline_heads=baseline_heads, record=False, exclude_writers=False)
        except BaseException as rollback_error:
            raise BaseExceptionGroup("Lattice publication and automatic rollback both failed", [publication_error, rollback_error])
        raise publication_error
    if record:
        clear_maintenance_record()


@dataclass(frozen=True)
class ScheduledSources:
    wrapper: Path
    storage: Path
    configuration: Path


def scheduled_components(target: Path) -> dict:
    """Resolve only a committed candidate-owned generation; never development paths."""
    from lattice.scheduled_settings import resolve
    selected = resolve(target, data_root=DEFAULT_DATA_ROOT)
    receipt = json.loads((selected.runtime / 'scheduled-backup.json').read_bytes())
    return dict(receipt, home=selected.home)


def selected_scheduled_sources(wrapper, storage, configuration):
    """Reuse the installed receipt only when no replacement flags were supplied."""
    supplied = (wrapper, storage, configuration)
    if all(value is not None for value in supplied):
        from lattice.backup_operator import configuration as read_configuration
        for path, ceiling in zip(supplied, (4 * 1024 * 1024, 4 * 1024 * 1024, 128 * 1024)):
            if path.is_symlink() or not path.is_file() or path.stat().st_size > ceiling:
                raise ValueError('scheduled input missing, redirected or oversized: ' + str(path))
        _, operator = read_configuration(configuration)
        if Path(operator['source']).resolve() != DEFAULT_DATA_ROOT.resolve() or operator['volume_reservation_required'] is not True:
            raise ValueError('scheduled configuration must bind this data root and require volume reservation')
        return ScheduledSources(*supplied)
    if any(value is not None for value in supplied):
        raise ValueError('supply all three: --scheduled-wrapper, --scheduled-storage and --backup-operator-config')
    from lattice.scheduled_settings import resolve
    try:
        selected = resolve(data_root=DEFAULT_DATA_ROOT)
    except (OSError, ValueError, RuntimeError, KeyError, TypeError) as error:
        raise ValueError('installed scheduled configuration unavailable; first setup requires --scheduled-wrapper, --scheduled-storage and --backup-operator-config: ' + str(error)) from error
    return ScheduledSources(selected.wrapper, selected.storage, selected.configuration)


def prepare_scheduled_components(target: Path, sources: ScheduledSources | None) -> dict:
    """Copy and validate before cutover. Interrupted generations never select a job."""
    target = target.resolve(strict=True)
    if sources is None:
        return scheduled_components(target)  # Missing publication fails closed before stop.
    originals = dict(zip(('lattice_backup.py', 'storage.py', 'operator.json'),
                         (sources.wrapper, sources.storage, sources.configuration)))
    contents = {}
    for name, source in originals.items():
        if source.is_symlink() or not source.is_file():
            raise RuntimeError('scheduled source is absent or redirected: ' + str(source))
        if source.stat().st_size > (128 * 1024 if name == 'operator.json' else 4 * 1024 * 1024):
            raise RuntimeError('scheduled source exceeds publication budget: ' + name)
        contents[name] = source.read_bytes()
    hashes = {name: hashlib.sha256(raw).hexdigest() for name, raw in contents.items()}
    if (target / 'scheduled-backup.json').exists():
        existing = scheduled_components(target)
        if existing['files'] != hashes:
            raise RuntimeError('candidate already owns another scheduled generation')
        return existing
    generation = uuid.uuid4().hex
    runtime_hash = exact_sha256(target / 'runtime.json')
    interpreter_hash = exact_sha256(target / '.venv/bin/python')
    home = target / 'scheduled-backup' / generation
    home.mkdir(parents=True, mode=0o700)
    for name, raw in contents.items():
        write_atomic(home / name, raw, mode=0o400)
    # Use the candidate's own parser, verifier and protected-domain checker.
    # Preparation can precede marker publication. It does not admit writes.
    run([*candidate_python(target, '-c'),
         "import sys; from pathlib import Path; from lattice import backup_operator as o; "
         "_,c=o.configuration(Path(sys.argv[1])); root=Path(sys.argv[2]).resolve(); "
         "assert Path(c['source']).resolve()==root, 'operator source differs'; "
         "assert c['volume_reservation_required'] is True, 'volume reservation required'; "
         "p=Path(c['control_root']); "
         "p=next(x for x in (p,*p.parents) if x.exists()); "
         "assert p.stat().st_dev==root.stat().st_dev, 'control volume differs'; "
         "o.verifier_module(); "
         "o.launch_adapter(c)\n"
         "if c.get('writer_boundary') is not None:\n"
         "    from lattice.production_writer_boundary import admission\n"
         "    admission(c, require_markers=False)\n",
         str(home / 'operator.json'), str(DEFAULT_DATA_ROOT)], cwd=target, capture=True)
    if (exact_sha256(target / 'runtime.json') != runtime_hash
            or exact_sha256(target / '.venv/bin/python') != interpreter_hash
            or any(exact_sha256(home / name) != digest for name, digest in hashes.items())):
        raise RuntimeError('scheduled inputs changed during validation')
    receipt = dict(contract_version='LatticeScheduledComponents/1.0', generation=generation,
        runtime=str(target), data_root=str(DEFAULT_DATA_ROOT.resolve()), files=hashes,
        runtime_manifest_sha256=runtime_hash, interpreter_sha256=interpreter_hash)
    receipt['generated_object'] = dict(contract_version=1, role='canonical',
        kind='lattice-scheduled-components', schema={'name': 'lattice-scheduled-components', 'version': 1},
        artifact_id='artifact:' + str(uuid.UUID(generation)), generated_at=time.strftime('%Y%m%dT%H%M%S'),
        producer={'name': 'lattice-installer', 'version': '1.0.0'}, subject=str(target),
        sources=[dict(ref=str(path), revision=None, sha256=digest) for path, digest in
            [(home / name, digest) for name, digest in hashes.items()] +
            [(target / 'runtime.json', runtime_hash), (target / '.venv/bin/python', interpreter_hash)]])
    # The receipt is the sole commit point. Partial homes remain evidence and
    # never replace the prior schedule; rollback restores its exact plist bytes.
    write_atomic(target / 'scheduled-backup.json', json.dumps(receipt, sort_keys=True).encode(), mode=0o400)
    return scheduled_components(target)


def provider_execution_seconds_argument(raw: str) -> str:
    """Keep the operator's exact string after validating the runtime domain."""
    try:
        seconds = float(raw) if isinstance(raw, str) else float('nan')
    except ValueError as error:
        raise argparse.ArgumentTypeError('provider execution seconds must be finite and positive') from error
    if not math.isfinite(seconds) or seconds <= 0:
        raise argparse.ArgumentTypeError('provider execution seconds must be finite and positive')
    return raw


def selected_provider_execution_seconds(service_plist: FileState | None, requested: str | None = None) -> str:
    """Resolve explicit input, captured service setting, then the 900s default.

    Only this supported key crosses publication; ambient shell settings and
    unrelated plist environment entries are not deployment configuration.
    """
    if requested is not None:
        return provider_execution_seconds_argument(requested)
    if service_plist is None:
        return '900'
    payload = plistlib.loads(service_plist.content)
    if not isinstance(payload, dict) or not isinstance(payload.get('EnvironmentVariables', {}), dict):
        raise ValueError('prior service plist environment must be a dictionary')
    return provider_execution_seconds_argument(payload.get('EnvironmentVariables', {}).get('LATTICE_PROVIDER_EXECUTION_SECONDS', '900'))


def publication_provider_seconds(prior, requested=None):
    if prior.linux is not None:
        return provider_execution_seconds_argument(requested if requested is not None else prior.linux['provider_execution_seconds'])
    return selected_provider_execution_seconds(prior.service_plist, requested)


def verify_prior_service(prior, **kwargs):
    if prior.linux is not None:
        from ops.installer_linux import ready
        return ready(sys.modules[__name__], prior, **kwargs)
    return verify_live_service(prior.current_target.name, installed_runtime_version(prior.current_target), **kwargs)


def prior_publication_matches(prior):
    if prior.linux is not None:
        from ops.systemd_service import Refused
        try:
            return recapture_publication_state(prior) == prior
        except Refused:
            # A killed replacement can leave an owned pending reload. Native
            # recovery below validates exact retained bytes before reconciling;
            # this failed observation is not permission to signal an unknown unit.
            return False
    return recapture_publication_state(prior) == prior


def plist_payload(label: str, *, backup: bool, runtime_id: str | None = None, target: Path | None = None, provider_execution_seconds: str = "900") -> dict:
    executable = str(CURRENT_LINK / ".venv" / "bin" / "lattice")
    selected_runtime = runtime_id or (CURRENT_LINK.resolve().name if CURRENT_LINK.is_symlink() and CURRENT_LINK.exists() else "unpublished")
    payload = {
        "Label": label,
        "ProgramArguments": [executable, "backup", "--reason", "scheduled-daily"] if backup else [executable, "serve", "--log-directory", str(LOG_ROOT)],
        "WorkingDirectory": str(AXISVI_ROOT),
        "EnvironmentVariables": {"AXISVI_ROOT": str(AXISVI_ROOT), "LATTICE_DATA_DIR": str(DEFAULT_DATA_ROOT), "LATTICE_RUNTIME_ID": selected_runtime, "OUTPORT_BIN": str(required_binary("outport")), "PATH": runtime_path()},
        # launchd's Background class throttles work that was not directly
        # requested by the user. The API daemon is the synchronous response
        # path for the cockpit, while the scheduled snapshot is true
        # background work.
        "ProcessType": "Background" if backup else "Interactive",
        "ThrottleInterval": 10,
        "StandardOutPath": str(LOG_ROOT / ("backup.stdout.log" if backup else "service.stdout.log")),
        "StandardErrorPath": str(LOG_ROOT / ("backup.stderr.log" if backup else "service.stderr.log")),
    }
    if backup:
        if target is None:
            raise RuntimeError('scheduled publication requires an exact candidate')
        selected = scheduled_components(target)
        payload["ProgramArguments"] = [str(target.resolve() / '.venv/bin/python'), str(selected['home'] / 'lattice_backup.py'), '--data-root', str(DEFAULT_DATA_ROOT), '--operator-config', str(selected['home'] / 'operator.json')]
        payload['WorkingDirectory'] = str(target.resolve())
        payload['EnvironmentVariables'] = {'LATTICE_DATA_DIR': str(DEFAULT_DATA_ROOT), 'LATTICE_RUNTIME_ID': target.name, 'PATH': '/usr/bin:/bin:/usr/sbin:/sbin'}
        payload["StartCalendarInterval"] = {"Hour": 3, "Minute": 0}
    else:
        payload["EnvironmentVariables"]["LATTICE_PROVIDER_EXECUTION_SECONDS"] = provider_execution_seconds_argument(provider_execution_seconds)
        payload["RunAtLoad"] = True
        payload["KeepAlive"] = True
    return payload


def reload_job(label: str, path: Path) -> None:
    domain = f"gui/{os.getuid()}"
    service_target = f"{domain}/{label}"
    print_result = subprocess.run(["launchctl", "print", service_target], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)
    if print_result.returncode == 0:
        run(["launchctl", "bootout", service_target])
        deadline = time.monotonic() + LAUNCHD_TRANSITION_TIMEOUT_SECONDS
        while subprocess.run(["launchctl", "print", service_target], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False).returncode == 0:
            if time.monotonic() >= deadline:
                raise RuntimeError(f"launchd did not remove {service_target} within {LAUNCHD_TRANSITION_TIMEOUT_SECONDS} seconds")
            time.sleep(0.1)
    deadline = time.monotonic() + LAUNCHD_TRANSITION_TIMEOUT_SECONDS
    while True:
        result = subprocess.run(["launchctl", "bootstrap", domain, str(path)], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False)
        if result.returncode == 0:
            return
        if result.returncode != 5 or time.monotonic() >= deadline:
            detail = (result.stderr or result.stdout).decode("utf-8", errors="replace").strip()
            raise RuntimeError(f"launchctl could not bootstrap {label}: {detail or f'exit {result.returncode}'}")
        time.sleep(0.1)


def install_launchd(target: Path, *, preserved: PublicationState | None = None, provider_execution_seconds: str | None = None) -> None:
    if sys.platform != "darwin":
        raise RuntimeError("the current supervised Lattice deployment supports macOS launchd")
    if preserved is not None:
        if preserved.publication_mode != 'service-only-preserve-backup':
            raise ValueError('preserved installation requires explicit service-only mode')
        verify_preserved_backup(preserved)
    prior_service = (preserved.service_plist if preserved is not None else _file_state(LAUNCH_AGENTS / f"{SERVICE_LABEL}.plist")) if provider_execution_seconds is None else None
    duration = selected_provider_execution_seconds(prior_service, provider_execution_seconds)
    backup_payload = None if preserved is not None else plist_payload(BACKUP_LABEL, backup=True, runtime_id=target.name, target=target)
    LOG_ROOT.mkdir(parents=True, exist_ok=True, mode=0o700)
    LAUNCH_AGENTS.mkdir(parents=True, exist_ok=True)
    service_path = LAUNCH_AGENTS / f"{SERVICE_LABEL}.plist"
    backup_path = LAUNCH_AGENTS / f"{BACKUP_LABEL}.plist"
    write_atomic(service_path, plistlib.dumps(plist_payload(SERVICE_LABEL, backup=False, runtime_id=target.name, provider_execution_seconds=duration), sort_keys=True), mode=0o644)
    if preserved is None:
        write_atomic(backup_path, plistlib.dumps(backup_payload, sort_keys=True), mode=0o644)
        reload_job(BACKUP_LABEL, backup_path)
    reload_job(SERVICE_LABEL, service_path)
    if preserved is not None:
        verify_preserved_backup(preserved)


def verify_live_service(expected_runtime_id: str, expected_version: str, timeout_seconds: int = SERVICE_STARTUP_SECONDS) -> None:
    import_source_modules()
    from lattice.outport import resolve_lattice_service

    service = resolve_lattice_service(AXISVI_ROOT)
    deadline = time.monotonic() + timeout_seconds
    last_error: BaseException | None = None
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{service.port}/api/health", timeout=2) as response:
                payload = json.loads(response.read())
            # Overall health can be degraded by external workflow definitions
            # that neither this upgrade nor rollback can repair. Use the core
            # readiness contract, including older payloads without attribution.
            core_ready = payload.get("conversation_ready", payload.get("status") == "ok") is True and payload.get("durable_run_ready", True) is True
            if payload.get("status") in ("ok", "degraded") and core_ready and payload.get("port") == service.port and Path(payload.get("data_root", "")).resolve() == DEFAULT_DATA_ROOT.resolve() and payload.get("runtime_id") == expected_runtime_id and payload.get("version") == expected_version and not payload.get("startup_recovery_failures"):
                return
            last_error = RuntimeError(f"health identity mismatch: {payload}")
        except Exception as error:
            last_error = error
        time.sleep(0.5)
    raise RuntimeError(f"installed Lattice did not become healthy: {last_error}")


class QualifiedInputs:
    """Exact current-byte/membership evidence with constant open descriptors.

    Inputs must remain immutable under cooperating ownership through cutover.
    Sequential scans are not atomic snapshots against arbitrary writers. An
    exact write/restore is equivalent; mutation history is not this predicate.
    The private spool is retained for diagnosis, never reusable authority.
    """
    def __init__(self, *, limits, home=None, cancelled=lambda: False):
        from lattice.migration_permit import PreparationBudget
        self.limits, self.cancelled = limits, cancelled
        self.started = time.monotonic()
        self.deadline = self.started + limits.seconds
        self.closed = False
        self.home = Path(home) if home else DEFAULT_DATA_ROOT/'acceptance'/'qualified-inputs'/uuid.uuid4().hex
        self.home.mkdir(parents=True, exist_ok=True, mode=0o700)
        write_atomic(self.home/'preparation.json', json.dumps(limits.identity(),sort_keys=True).encode(),mode=0o600)
        self.path = self.home/'inputs.sqlite3'
        self.budget = PreparationBudget(limits)
        self.budget.add(self.path)
        self.count = self.hashed_bytes = 0
        self.db = None
        try:
            fd = os.open(self.path, os.O_CREAT|os.O_EXCL|os.O_WRONLY, 0o600)
            os.close(fd)
            self.db = sqlite3.connect(self.path)
            for pragma in ('cache_size=-2048', 'temp_store=FILE', 'mmap_size=0', 'page_size=4096'):
                self.db.execute('PRAGMA '+pragma)
            self.db.execute('PRAGMA max_page_count='+str(max(1,limits.spool_bytes//4096)))
            self.db.executescript("""CREATE TABLE roots(id INTEGER PRIMARY KEY,path TEXT UNIQUE,kind TEXT);
                CREATE TABLE anchors(path TEXT PRIMARY KEY,dev INTEGER,ino INTEGER);
                CREATE TABLE baseline(root INTEGER,path TEXT,kind TEXT,dev INTEGER,ino INTEGER,size INTEGER,sha TEXT,mode INTEGER,PRIMARY KEY(root,path));
                CREATE TABLE observed(root INTEGER,path TEXT,kind TEXT,dev INTEGER,ino INTEGER,size INTEGER,sha TEXT,mode INTEGER,PRIMARY KEY(root,path));
                CREATE TABLE queue(id INTEGER PRIMARY KEY,path TEXT);
                CREATE TABLE caches(path TEXT PRIMARY KEY);""")
            self.db.set_progress_handler(self._progress, 100)
        except BaseException as error:
            from lattice.migration_permit import preparation_error
            self.close()
            classified = preparation_error(error)
            if classified is not error:
                raise classified from error
            raise

    def _progress(self):
        # Returning nonzero cancels SQLite joins; Python work calls tick directly.
        from lattice.migration_permit import PreparationDeferred
        try:
            self.tick()
            return 0
        except PreparationDeferred:
            return 1

    def tick(self):
        from lattice.migration_permit import PreparationDeferred
        if self.closed:
            raise RollbackSnapshotStale('qualified input evidence is closed')
        if self.cancelled() or time.monotonic() >= self.deadline:
            raise PreparationDeferred('qualification deadline/cancellation exhausted; no cutover authorized')
        self.budget.check()

    def _open(self, path, *, directory=False, recording=False):
        """openat/O_NOFOLLOW every lexical component, retaining at most two fds."""
        from lattice.migration_permit import PreparationDeferred
        path = Path(os.path.abspath(path))
        if len(os.fsencode(path)) > min(self.limits.row_bytes, 32768):
            from lattice.migration_permit import PreparationDeferred
            raise PreparationDeferred('qualification path budget exhausted')
        descriptor = os.open('/', os.O_RDONLY|os.O_DIRECTORY)
        prefix = Path('/')
        try:
            for index, part in enumerate(path.parts[1:]):
                self.tick()
                final = index == len(path.parts)-2
                flags = os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK
                if not final or directory:
                    flags |= os.O_DIRECTORY
                following = os.open(part, flags, dir_fd=descriptor)
                os.close(descriptor)
                descriptor = following
                prefix /= part
                info = os.fstat(descriptor)
                if not final:
                    identity = (info.st_dev,info.st_ino)
                    expected = self.db.execute('SELECT dev,ino FROM anchors WHERE path=?',(str(prefix),)).fetchone()
                    if expected is None and recording:
                        self.db.execute('INSERT INTO anchors VALUES(?,?,?)',(str(prefix),*identity))
                    elif expected != identity:
                        raise RollbackSnapshotStale('qualified input ancestor identity changed: '+str(prefix))
            return descriptor
        except PreparationDeferred:
            os.close(descriptor)
            raise
        except OSError as error:
            os.close(descriptor)
            raise RollbackSnapshotStale('qualified input symlink/missing/replaced component: '+str(path)) from error
        except BaseException:
            os.close(descriptor)
            raise

    def _entry(self, root, relative, *, recording):
        path = root/relative
        fd = self._open(path, recording=recording)
        try:
            info = os.fstat(fd)
            if stat.S_ISDIR(info.st_mode):
                return ('directory',info.st_dev,info.st_ino,0,'',info.st_mode & 0o111)
            if not stat.S_ISREG(info.st_mode):
                raise RollbackSnapshotStale('qualified input unsupported object: '+str(path))
            digest = hashlib.sha256()
            size = 0
            while True:
                self.tick()
                chunk = os.read(fd,1024*1024)
                if not chunk:
                    break
                size += len(chunk)
                self.hashed_bytes += len(chunk)
                self.tick()
                digest.update(chunk)
            after = os.fstat(fd)
            if (info.st_dev,info.st_ino,info.st_size,info.st_mtime_ns,info.st_ctime_ns) != (after.st_dev,after.st_ino,after.st_size,after.st_mtime_ns,after.st_ctime_ns) or size != info.st_size:
                raise RollbackSnapshotStale('qualified input changed while hashing')
            check = self._open(path, recording=recording)
            try:
                current = os.fstat(check)
                if (current.st_dev,current.st_ino) != (info.st_dev,info.st_ino):
                    raise RollbackSnapshotStale('qualified input pathname replaced while hashing')
            finally:
                os.close(check)
            return ('file',info.st_dev,info.st_ino,size,digest.hexdigest(),info.st_mode & 0o111)
        finally:
            os.close(fd)

    def _scan(self, identifier, root, kind, table):
        recording = table == 'baseline'
        self.db.execute('DELETE FROM queue')
        self.db.execute('DELETE FROM caches')
        self.db.execute("INSERT INTO queue(path) VALUES ('')")
        count, queued = 0, 1
        while row := self.db.execute('SELECT id,path FROM queue ORDER BY id LIMIT 1').fetchone():
            queue_id, relative = row
            entry = self._entry(root,relative,recording=recording)
            count += 1
            if (recording and self.count + count > self.limits.qualified_entries) or count > self.limits.qualified_entries:
                from lattice.migration_permit import PreparationDeferred
                raise PreparationDeferred('qualification input-count budget exhausted')
            self.db.execute('INSERT INTO '+table+' VALUES(?,?,?,?,?,?,?,?)',(identifier,relative,*entry))
            if entry[0] == 'directory':
                if kind != 'tree':
                    raise RollbackSnapshotStale('qualified file became a directory')
                fd = self._open(root/relative,directory=True,recording=recording)
                try:
                    with os.scandir(fd) as children:
                        for child in children:
                            self.tick()
                            mode = child.stat(follow_symlinks=False).st_mode
                            if stat.S_ISDIR(mode) and child.name == '__pycache__':
                                self.db.execute('INSERT INTO caches VALUES(?)', (str(Path(relative)/child.name),))
                                continue
                            if stat.S_ISLNK(mode) or not (stat.S_ISDIR(mode) or stat.S_ISREG(mode)):
                                raise RollbackSnapshotStale('qualified input contains symlink/unsupported object')

                            childpath = str(Path(relative)/child.name)
                            self.db.execute('INSERT INTO queue(path) VALUES(?)',(childpath,))
                            queued += 1
                            if queued + count + (self.count if recording else 0) > self.limits.qualified_entries:
                                from lattice.migration_permit import PreparationDeferred
                                raise PreparationDeferred('qualification input-count budget exhausted')
                finally:
                    os.close(fd)
            self.db.execute('DELETE FROM queue WHERE id=?',(queue_id,))
            queued -= 1
            if count % 100 == 0:
                self.tick()
                self.db.commit()
                self.tick()
        # Sources must be fully bound before validating disposable caches.
        # New cache files never change the baseline or authorize new source.
        from ops.installer_cache import validate_directory
        for (relative,) in self.db.execute('SELECT path FROM caches ORDER BY path'):
            validate_directory(self, identifier, root, Path(relative), recording=recording)
        if recording:
            self.count += count
        self.tick()
        self.db.commit()
        self.tick()

    def _qualify(self, path, kind):
        if '..' in Path(path).parts:
            error = RollbackSnapshotStale('qualified input lexical parent traversal refused')
            self._failed(error)
            raise error
        path = Path(os.path.abspath(path))
        if self.home == path or self.home.is_relative_to(path):
            raise ValueError('qualification spool must be outside all qualified trees')
        if self.db.execute('SELECT 1 FROM roots WHERE path=?',(str(path),)).fetchone():
            return
        try:
            cursor = self.db.execute('INSERT INTO roots(path,kind) VALUES(?,?)',(str(path),kind))
            self._scan(cursor.lastrowid,path,kind,'baseline')
        except BaseException as error:
            from lattice.migration_permit import preparation_error
            classified = preparation_error(error)
            self._failed(classified)
            if classified is not error:
                raise classified from error
            raise

    def tree(self, root):
        self._qualify(root,'tree')

    def file(self, path):
        self._qualify(path,'file')

    def _failed(self, error):
        from lattice.migration_permit import inert_status
        self.close()
        inert_status(self.home/'inputs.status.json',dict(phase='refused',error=str(error),entries=self.count,hashed_bytes=self.hashed_bytes))

    def verify(self, *, deadline=None):
        verification_started = time.monotonic()
        self.deadline = min(time.monotonic()+self.limits.seconds,deadline) if deadline is not None else time.monotonic()+self.limits.seconds
        try:
            self.tick()
            self.db.execute('DELETE FROM observed')
            for identifier,path,kind in self.db.execute('SELECT id,path,kind FROM roots ORDER BY id'):
                self._scan(identifier,Path(path),kind,'observed')
            for left,right in (('baseline','observed'),('observed','baseline')):
                if self.db.execute('SELECT 1 FROM '+left+' a LEFT JOIN '+right+' b ON a.root=b.root AND a.path=b.path WHERE b.path IS NULL LIMIT 1').fetchone():
                    raise RollbackSnapshotStale('qualified input tree membership changed')
            if self.db.execute('SELECT 1 FROM baseline b JOIN observed o USING(root,path) WHERE b.kind!=o.kind OR b.dev!=o.dev OR b.ino!=o.ino OR b.size!=o.size OR b.sha!=o.sha OR b.mode!=o.mode LIMIT 1').fetchone():
                raise RollbackSnapshotStale('qualified input bytes or identity changed')
            self.tick()
            self.last_verification_seconds = time.monotonic()-verification_started
            from lattice.migration_permit import inert_status
            inert_status(self.home/'inputs.status.json',dict(phase='verified-current-bytes',entries=self.count,hashed_bytes=self.hashed_bytes,verification_seconds=self.last_verification_seconds,spool_bytes=self.path.stat().st_size,limits=vars(self.limits),assumption='cooperative immutable ownership; sequential scan is not an atomic snapshot'))
        except BaseException as error:
            from lattice.migration_permit import preparation_error
            classified = preparation_error(error)
            self._failed(classified)
            if classified is not error:
                raise classified from error
            raise

    def close(self):
        if self.db is not None:
            self.db.close()
            self.db = None
        self.closed = True


class PublicationPermit:
    """One rendezvous with the candidate, authorized by this caller's live lease.

    The socket is not persisted or reopened by number. The source sentinel stays
    alive until the candidate asks immediately before Store's first DDL. The
    inherited snapshot lease survives installer death after that authorization;
    recovery's separate writer lock prevents racing a surviving migration child.
    """
    def __init__(self, target, snapshot, identity, inputs, evidence, catalog, *, limits):
        from lattice.migration_permit import Preservation
        self.target, self.snapshot = target, snapshot
        self.identity, self.inputs = identity, inputs
        self.home, self.catalog, self.limits = evidence, catalog, limits
        self.baseline = Preservation(evidence/'originals.sqlite3',limits=limits,budget=inputs.budget).capture(DEFAULT_DATA_ROOT)
        self.source_schema = int(json.loads((snapshot/'snapshot.json').read_bytes())['schema_version'])
        self.target_schema = None
        self.lease = None
        self.lease_identity = None
        self.used = False
        self.source_root_identity = DEFAULT_DATA_ROOT.stat().st_dev, DEFAULT_DATA_ROOT.stat().st_ino
        self.module = Path(json.loads((target/'runtime.json').read_bytes())['module_locations']['lattice']).resolve().parent/'store.py'
        self.snapshot_digest = exact_sha256(snapshot/'snapshot.json')

    def bind_lease(self, descriptor):
        if not isinstance(descriptor, SnapshotLease) or not descriptor.active or descriptor.owner != os.getpid():
            raise RollbackSnapshotStale('migration reuse requires this caller-owned live snapshot lease')
        self.lease = descriptor
        info = os.fstat(descriptor)
        self.lease_identity = (info.st_dev,info.st_ino)
        self.verify_lease()

    def verify_lease(self):
        if self.lease is None or not self.lease.active or self.lease.owner != os.getpid():
            raise RollbackSnapshotStale('migration reuse has no caller-owned exclusion lease')
        info = os.fstat(self.lease)
        path = DEFAULT_DATA_ROOT/SNAPSHOT_MAINTENANCE_LOCK
        current = path.stat()
        if (info.st_dev,info.st_ino) != self.lease_identity or (current.st_dev,current.st_ino) != self.lease_identity:
            raise RollbackSnapshotStale('migration exclusion lease was replaced')
        # Probe without ever reacquiring/converting the inherited description.
        # A closed or explicitly unlocked lease must not manufacture ownership.
        probe = os.open(path,os.O_RDWR|os.O_NOFOLLOW)
        try:
            try:
                fcntl.flock(probe,fcntl.LOCK_SH|fcntl.LOCK_NB)
            except BlockingIOError:
                # Blocking the probe establishes exclusion, but another process
                # could own it after our descriptor was explicitly unlocked.
                # Reasserting the same EX mode leaves an owned description
                # unchanged and refuses a foreign holder on this exact file.
                try:
                    fcntl.flock(self.lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
                except BlockingIOError as error:
                    raise RollbackSnapshotStale('migration exclusion lease belongs to another description') from error
                return
            raise RollbackSnapshotStale('migration exclusion lease was lost')
        finally:
            os.close(probe)

    def authorize(self, request, *, deadline=None):
        from lattice.store import SCHEMA_VERSION
        from lattice.migration_permit import remaining_seconds
        if deadline is not None:
            remaining_seconds(deadline)
        expected = dict(contract='LatticeMigrationReuse/1.0',root=str(DEFAULT_DATA_ROOT.resolve(strict=True)),
                        current_schema=self.source_schema,target_schema=SCHEMA_VERSION,module=str(self.module),pid=request.get('pid'))
        if self.used or request != expected or type(request.get('pid')) is not int:
            raise RollbackSnapshotStale('migration reuse request has wrong root/schema/candidate or was replayed')
        current = DEFAULT_DATA_ROOT.stat()
        if (current.st_dev,current.st_ino) != self.source_root_identity:
            raise RollbackSnapshotStale('migration source root was replaced')
        self.verify_lease()
        self.inputs.verify(deadline=deadline) if deadline is not None else self.inputs.verify()
        self.identity.verify()
        if deadline is not None and time.monotonic() >= deadline:
            raise RollbackSnapshotStale('migration authorization deadline expired')
        self.used = True
        # No source writes happened since independent verification. This ends
        # the sentinel before the expected candidate DDL, never by rebasing it.
        self.identity.close()
        return dict(approved=True,request=request,snapshot=str(self.snapshot),manifest_sha256=self.snapshot_digest)

    def run(self, writer_descriptor):
        return self._run(writer_descriptor)

    def _run(self, writer_descriptor, *, restricted=False, profile_additions=None):
        from lattice.canonical import canonical_bytes
        from lattice.migration_permit import remaining_seconds, receive_permit_message, preparation_deadline
        deadline = preparation_deadline(self.limits.seconds)
        if (self.home/'canonical-command.json').exists():
            raise MaintenanceRecoveryRefused('migration already dispatched; reconcile through maintenance recovery')
        if profile_additions and not restricted:
            raise RuntimeError('profile additions require the bounded local route')
        profile_argument = f',profile_additions={profile_additions!r}' if profile_additions else ''
        parent,child = socket.socketpair()
        command = [*candidate_python(self.target, '-c'),
            'import sys; from pathlib import Path; from lattice import LatticeStore,LatticeConfig; '
            'from lattice.migration_permit import MigrationPermit; '
            f'LatticeStore(LatticeConfig(data_root=Path(sys.argv[1]),axisvi_root=Path(sys.argv[2])),migration_permit=MigrationPermit(int(sys.argv[3]),deadline=float(sys.argv[4])),restricted_migration={restricted!r}{profile_argument})',
            str(DEFAULT_DATA_ROOT),str(AXISVI_ROOT),str(child.fileno()),str(deadline)]
        output = self.home/'canonical-migration.log'
        process = None
        try:
            with output.open('xb',buffering=0) as log:
                write_atomic(self.home/'canonical-command.json',json.dumps(dict(command=command,cwd=str(self.target),
                    snapshot=str(self.snapshot),snapshot_manifest_sha256=self.snapshot_digest,
                    candidate_manifest_sha256=exact_sha256(self.target/'runtime.json'))).encode(),mode=0o600)
                process = subprocess.Popen(command,cwd=self.target,stdin=subprocess.DEVNULL,stdout=log,stderr=log,
                    pass_fds=(writer_descriptor,self.lease,child.fileno()))
                child.close()
                raw = receive_permit_message(parent, deadline)
                request = json.loads(raw)
                if request.get('pid') != process.pid:
                    raise RollbackSnapshotStale('migration reuse process identity differs')
                response = self.authorize(request,deadline=deadline)
                parent.settimeout(remaining_seconds(deadline))
                parent.sendall(canonical_bytes(response)+b'\n')
                parent.close()
                # A bounded preparation budget is also the migration wait budget.
                # On timeout retain the process and inherited writer lease: recovery
                # excludes it, and must never restore underneath its possible DDL.
                result = process.wait(timeout=remaining_seconds(deadline))
                write_atomic(self.home/'canonical-process.json',json.dumps(dict(returncode=result,pid=process.pid)).encode(),mode=0o600)
                if result:
                    raise RuntimeError(f'canonical migration failed ({result}); see {output}')
        finally:
            parent.close()
            child.close()

    def verify_outcome(self):
        """Read actual canonical state, independently of Store's open result."""
        from lattice.migration_permit import inert_status
        from lattice.snapshot_verification import schema_and_ledger, required_objects, validation_spool, ValidationLimits
        self.verify_lease()
        self.inputs.verify()
        self.baseline.verify(DEFAULT_DATA_ROOT,catalog=self.catalog)
        limits = ValidationLimits(spool_bytes=self.limits.spool_bytes, document_bytes=self.limits.row_bytes)
        with closing(sqlite3.connect((DEFAULT_DATA_ROOT/'lattice.sqlite3').as_uri()+'?mode=ro',uri=True)) as db, closing(validation_spool(self.home/'outcome.sqlite3',limits)) as spool:
            db.row_factory = sqlite3.Row
            db.execute('BEGIN')
            db.set_progress_handler(lambda: int(time.monotonic()-started > self.limits.seconds),1000)
            started = time.monotonic()
            version = db.execute('SELECT max(version) FROM schema_migrations').fetchone()[0]
            from lattice.store import SCHEMA_VERSION
            if version != SCHEMA_VERSION:
                raise RollbackSnapshotStale(f'canonical migration schema {version} differs from authorized target schema {SCHEMA_VERSION}')
            _,counts = schema_and_ledger(db,spool,dict(schema_version=version),limits)
            required_objects(db,spool,DEFAULT_DATA_ROOT,limits,membership=False)
            inert_status(self.home/'outcome.json',dict(schema_version=version,counts=counts,
                preserved=self.baseline.counts(),candidate_manifest_sha256=exact_sha256(self.target/'runtime.json'),
                snapshot_manifest_sha256=self.snapshot_digest,proof='actual-canonical-rows-prefixes-catalog-and-independent-ledger'))


def prepare_upgrade_admission(target, prior):
    if prior.current_target is None or not prior.service_loaded:
        return None
    from lattice.client import LatticeClientError
    client = installer_maintenance_client()
    try:
        return AdmissionHandover.prepare(client,prior=prior,snapshot=None,target=target)
    except LatticeClientError as error:
        if not isinstance(error.__cause__, urllib.error.HTTPError) or error.__cause__.code != 404:
            raise
        print('Installed runtime has no maintenance endpoint: quiet callers are required; final writer and active-work refusal remain mandatory',flush=True)
        return None


def wait_publication_endpoint(target, version):
    """Wait for exact held/ready startup, without claiming public readiness."""
    import_source_modules()
    from ops.installer_local_adoption import exact_endpoint
    client = installer_maintenance_client()
    exact_endpoint(sys.modules[__name__], client, target, version, seconds=SERVICE_STARTUP_SECONDS,
                   clock=time.monotonic, sleep=time.sleep)
    return client


def release_publication_admission(target, version):
    """Reach the exact held endpoint, then release only this retained owner."""
    from lattice.client import LatticeClientError

    record = read_maintenance_record()
    if record is None or record['phase'] not in ('stopped','launching','restored') or 'admission' not in record:
        raise MaintenanceRecoveryRefused('publication has no retained owned admission handover')
    client = wait_publication_endpoint(target, version)
    handover = AdmissionHandover(client, record, _publication=True)
    try:
        handover.transition('release')
    except LatticeClientError as error:
        pending = handover.control["pending_request"]
        if pending is None or pending["action"] != "release" or isinstance(error.__cause__, urllib.error.HTTPError):
            raise
        try:
            verify_live_service(target.name, version)
            admitted = handover.confirm_pending_release()
        except Exception as verification_error:
            error.add_note(f"Could not verify the pending release: {verification_error}")
            admitted = None
        if admitted is None:
            raise
        print(f"Maintenance release confirmed from ledger event {admitted['event_id']} after client error: {error}", flush=True)


def finish_prior_publication(prior):
    """Reconcile local restore identity, release, then demand full readiness."""
    if prior.linux is not None:
        record = read_maintenance_record()
        if record.get('admission') is not None:
            raise MaintenanceRecoveryRefused('source predecessor has no supported managed admission adoption')
        verify_prior_service(prior)
        if recapture_publication_state(prior) != prior:
            raise MaintenanceRecoveryRefused('prior Linux controls changed before recovery completion')
        return
    target = prior.current_target
    version = installed_runtime_version(target)
    record = read_maintenance_record()
    if record.get('admission') is not None:
        wait_publication_endpoint(target, version)
        if record['phase'] == 'restored' and record.get('local_rollback'):
            home = Path(record['local_rollback'])
            if (home/'restore.json').exists():
                from ops.installer_local_adoption import reconcile
                reconcile(sys.modules[__name__])
        release_publication_admission(target, version)
    verify_live_service(target.name, version)
    verify_preserved_backup(prior)
    if recapture_publication_state(prior) != prior:
        raise MaintenanceRecoveryRefused('prior publication controls changed before recovery completion')


def perform_upgrade(target: Path, *, rollback_snapshot: Path | None, verify_candidate, before_cutover, scheduled_sources=None, preparation_limits=None, publication_mode='paired', provider_execution_seconds: str | None = None):
    from lattice.migration_permit import PreparationLimits, preparation_scope
    limits = preparation_limits if preparation_limits is not None else PreparationLimits()
    with ExitStack() as preparation:
        preparation.enter_context(preparation_scope(limits))
        return _perform_upgrade(target, rollback_snapshot=rollback_snapshot, verify_candidate=verify_candidate,
                                before_cutover=before_cutover, scheduled_sources=scheduled_sources,
                                finish_preparation=preparation.close, publication_mode=publication_mode, provider_execution_seconds=provider_execution_seconds)


def _perform_upgrade(target: Path, *, rollback_snapshot: Path | None, verify_candidate: Callable[[Path, Path | None], None], before_cutover: Callable[[], None], scheduled_sources: ScheduledSources | None = None, finish_preparation: Callable[[], None] | None = None, publication_mode='paired', provider_execution_seconds: str | None = None) -> None:
    """Build first; hold admissions through capture, qualification and publication.

    Drain/freeze precede the verified rollback generation. Reads stay available
    throughout preparation. No ledger-tail exemption or data_version rebase is
    needed. Old binaries without the endpoint retain the quiet-caller bootstrap
    limit and final active-work/writer refusal. Normal backups are unchanged.
    """
    from lattice.migration_permit import current_preparation_limits, preparation_deadline
    from ops.installer_backup_preservation import mode
    if publication_mode != 'linux-service-only':
        mode(publication_mode)
    elif LINUX_DEPLOYMENT is None:
        raise RuntimeError('Linux publication requires explicit deployment configuration')
    limits = current_preparation_limits()
    preflight_upgrade_schema(rollback_snapshot)
    from ops import installer_local_rollback as local
    restricted = verify_candidate is default_candidate_verification and local.selected(sys.modules[__name__])
    if publication_mode != 'paired':
        with closing(sqlite3.connect((DEFAULT_DATA_ROOT/'lattice.sqlite3').as_uri()+'?mode=ro', uri=True)) as db:
            schema = db.execute('SELECT max(version) FROM schema_migrations').fetchone()[0]
        if not restricted or schema != 17 and publication_mode != 'linux-service-only':
            raise RuntimeError('service-only preservation requires the restricted same-schema 17 route')
    retained = read_maintenance_record()
    if retained is not None and retained.get('local_rollback'):
        if retained['phase'] != 'local-preparing' or not restricted:
            raise MaintenanceRecoveryRefused('resolve retained local upgrade before selecting another route')
    if restricted:
        return _perform_restricted_upgrade(target, historical_snapshot=rollback_snapshot,
            before_cutover=before_cutover, scheduled_sources=scheduled_sources, finish_preparation=finish_preparation, publication_mode=publication_mode, provider_execution_seconds=provider_execution_seconds)
    prior = capture_publication_state()
    duration = selected_provider_execution_seconds(prior.service_plist, provider_execution_seconds)
    input_home = DEFAULT_DATA_ROOT/'acceptance'/'qualified-inputs'/uuid.uuid4().hex
    inputs = QualifiedInputs(limits=limits,home=input_home)
    inputs.file(input_home/'preparation.json')
    identity = None
    try:
        preflight_candidate_imports(target)
        scheduled = prepare_scheduled_components(target, scheduled_sources)
        inputs.file(target / 'scheduled-backup.json')
        for name in scheduled['files']:
            inputs.file(scheduled['home'] / name)
        # Bind the already-built candidate before any evidence is accepted.
        inputs.file(target/'runtime.json')
        manifest = json.loads((target/'runtime.json').read_bytes())
        locations = manifest['module_locations']
        inputs.tree(Path(locations['lattice']).resolve(strict=True).parent)
        if installed_tree_inventories(locations) != manifest['source_trees']:
            raise RollbackSnapshotStale('candidate package bytes differ from manifest before admission hold')
        admission = prepare_upgrade_admission(target,prior)
        if admission is not None:
            print('Draining execution admissions; reads remain available',flush=True)
            admission.drain_and_freeze()
            print('Admissions frozen for rollback capture and qualification; reads remain available',flush=True)
        print('Capturing pre-upgrade rollback snapshot while service reads remain available',flush=True)
        snapshot = reuse_rollback_snapshot(rollback_snapshot) if rollback_snapshot else backup_before_upgrade()
        if admission is not None:
            admission.record['snapshot'] = None if snapshot is None else str(snapshot)
            admission._save()
        if snapshot is not None:
            inputs.tree(snapshot)
        with qualified_cutover_identity(target,snapshot) as identity:
            print('Verifying candidate compatibility with the exact frozen rollback baseline',flush=True)
            verify_candidate(target,snapshot)
            verify_rollback_snapshot_current(snapshot)
            permit = None
            if identity is not None:
                identity.bind_snapshot(snapshot)
                identity.assert_unchanged()
                identity.qualified = True
                evidence = DEFAULT_DATA_ROOT/'acceptance'/'canonical-migrations'/uuid.uuid4().hex
                evidence.mkdir(parents=True,mode=0o700)
                write_atomic(evidence/'preparation.json',json.dumps(dict(phase='preparing',limits=vars(limits),
                    snapshot=str(snapshot),snapshot_manifest_sha256=exact_sha256(snapshot/'snapshot.json'),
                    candidate_manifest_sha256=exact_sha256(target/'runtime.json'))).encode(),mode=0o600)
                catalog = candidate_provider_profile_catalog(target)
                permit = PublicationPermit(target,snapshot,identity,inputs,evidence,catalog,limits=limits)
                identity.verify()
            inputs.verify()
            before_cutover()
            # Own rollback capture and all its expensive work finish before this
            # shared scheduler lock. The candidate skips only its duplicate copy.
            with snapshot_maintenance_exclusion() as lease:
                if permit is not None:
                    permit.bind_lease(lease)
                with upgrade_quiescence():
                    if identity is not None:
                        identity.verify()
                    elif (DEFAULT_DATA_ROOT/'lattice.sqlite3').exists():
                        raise RollbackSnapshotStale('database appeared during first-install qualification')
                    inputs.verify()
                    if recapture_publication_state(prior) != prior:
                        raise RollbackSnapshotStale('publication controls changed; service was not stopped')
                    extra = {'preparation':limits.identity()}
                    if permit is not None:
                        extra['migration_evidence'] = str(permit.home)
                    write_maintenance_record(phase='stopped',prior=prior,snapshot=snapshot,target=target,
                        target_version=installed_runtime_version(target),extra=extra)
                    print('Stopping service for cutover',flush=True)
                    stop_publication_jobs(prior)
                if permit is None:
                    publish_runtime(target,snapshot=snapshot,prior=prior,record=True,finish_preparation=finish_preparation,provider_execution_seconds=duration)
                else:
                    publish_runtime(target,snapshot=snapshot,prior=prior,record=True,migration_permit=permit,finish_preparation=finish_preparation,provider_execution_seconds=duration)
    except BaseException as upgrade_error:
        if identity is not None:
            identity.close()
        if read_maintenance_record() is not None:
            try:
                with rollback_section():
                    published = recover_maintenance(published_target=target)
            except BaseException as rollback_error:
                raise BaseExceptionGroup('Lattice upgrade and recovery both failed',[upgrade_error,rollback_error])
            if published and isinstance(upgrade_error, Exception):
                print(f'Initial publication error: {type(upgrade_error).__name__}: {upgrade_error}', file=sys.stderr, flush=True)
                return
        raise
    finally:
        inputs.close()


def _perform_restricted_upgrade(target, *, historical_snapshot, before_cutover, scheduled_sources, finish_preparation=None, publication_mode='paired', provider_execution_seconds: str | None = None):
    """Final local recovery boundary, without a new disaster capture/tree rehearsal."""
    from ops import installer_local_rollback as local
    from lattice.migration_permit import current_preparation_limits
    i = sys.modules[__name__]
    limits = current_preparation_limits()
    prior = (capture_publication_state() if publication_mode == 'paired'
             else capture_publication_state(publication_mode=publication_mode))
    if publication_mode == 'service-only-preserve-backup' and (prior.current_target is None or prior.service_plist is None):
        raise RuntimeError('service-only delivery requires an existing recoverable service installation')
    duration = publication_provider_seconds(prior, provider_execution_seconds)
    retained = read_maintenance_record()
    if retained is not None and retained['phase'] == 'local-preparing':
        if retained['target'] != str(target) or retained['prior'] != encode_publication_state(prior):
            raise MaintenanceRecoveryRefused('local preparation target/prior differ; retained image preserved')
        home = Path(retained['local_rollback'])
    else:
        with closing(sqlite3.connect((DEFAULT_DATA_ROOT/'lattice.sqlite3').as_uri()+'?mode=ro', uri=True)) as db:
            current_schema = db.execute('SELECT max(version) FROM schema_migrations').fetchone()[0]
        # Keep existing schema16 recovery homes readable/in place. New current-
        # schema images live outside capture membership to avoid recursive copies.
        parent = 'backups' if current_schema == 17 else 'acceptance'
        home = DEFAULT_DATA_ROOT/parent/'local-upgrades'/uuid.uuid4().hex
        home.mkdir(parents=True,mode=0o700)
    inputs = QualifiedInputs(limits=limits,home=home/('inputs-'+uuid.uuid4().hex))
    identity = None
    try:
        local.status(i,home,'online-preparation',completed=[],remaining=['copy','migration','startup'])
        preflight_candidate_imports(target)
        inputs.file(target/'runtime.json')
        if prior.linux is None:
            scheduled = prepare_scheduled_components(target,scheduled_sources)
            inputs.file(target/'scheduled-backup.json')
            for name in scheduled['files']:
                inputs.file(scheduled['home']/name)
        manifest=json.loads((target/'runtime.json').read_bytes())
        inputs.tree(Path(manifest['module_locations']['lattice']).resolve(strict=True).parent)
        if installed_tree_inventories(manifest['module_locations']) != manifest['source_trees']:
            raise RollbackSnapshotStale('candidate package bytes differ before restricted upgrade')
        verify_candidate_workflow_packs(target)
        profile_additions = local.check_candidate_profiles(i,target,allow_additions=True)
        if historical_snapshot is not None:
            # Implementation evidence only: no claim that historical input is current.
            verify_candidate_backup(target,historical_snapshot)
            qualify_candidate_migration(target,historical_snapshot)
        binding = dict(candidate=exact_sha256(target/'runtime.json'), scheduled=None if prior.linux is not None else exact_sha256(target/'scheduled-backup.json'),
            profile_additions=profile_additions, provider_execution_seconds=duration,
            publication_mode=prior.publication_mode, preserved_backup=prior.preserved_backup,
            limits=limits.identity(), source={str(path):exact_sha256(path) for path in
                (Path(__file__),Path(local.__file__),Path(__file__).with_name('installer_local_adoption.py'),Path(__file__).with_name('installer_backup_preservation.py'),SOURCE_ROOT/'lattice/restricted_upgrade.py',SOURCE_ROOT/'lattice/store.py')})
        if prior.linux is not None:
            from ops.installer_linux import recovery_entrypoint
            binding['linux'] = prior.linux
            binding['source'].update(recovery_entrypoint(i)['installer_files'])
        binding_path=home/'binding.json'
        if binding_path.exists():
            if json.loads(binding_path.read_bytes()) != binding:
                raise MaintenanceRecoveryRefused('local preparation exact inputs changed; retained image preserved')
        else:
            write_atomic(binding_path,json.dumps(binding,sort_keys=True).encode(),mode=0o600)
        inputs.file(binding_path)
        before_cutover()
        verify_preserved_backup(prior)
        admission = (AdmissionHandover(installer_maintenance_client(),retained)
            if retained is not None and retained.get('admission') else prepare_upgrade_admission(target,prior))
        if admission is not None:
            admission.drain_and_freeze()
        else:
            print('Old runtime has no enforced drain: callers must finish active work; final writer reservation fences database commits',flush=True)
        with snapshot_maintenance_exclusion() as lease:
            with upgrade_quiescence() as writer_guarded:
                local.status(i,home,'quiet-local-copy',completed=[],remaining=['copy','migration','startup'])
                identity=CutoverIdentity(DEFAULT_DATA_ROOT/'lattice.sqlite3')
                write_maintenance_record(phase='local-preparing',prior=prior,snapshot=home,target=target,
                    target_version=installed_runtime_version(target),extra=dict(local_rollback=str(home),migration_evidence=str(home)))
                local.capture(i,home,target,writer_guarded=writer_guarded)
                local.compare(i,home,migrated=False)
                identity.assert_unchanged()
                identity.qualified=True
                inputs.file(home/'snapshot.json')
                inputs.file(home/'lattice.sqlite3')
                inputs.verify()
                before_cutover()
                if recapture_publication_state(prior)!=prior:
                    raise RollbackSnapshotStale('publication controls changed before restricted stop')
                permit=local.Permit(i,target,home,identity,inputs,limits,profile_additions=profile_additions)
                permit.bind_lease(lease)
                write_maintenance_record(phase='stopped',prior=prior,snapshot=home,target=target,
                    target_version=installed_runtime_version(target),extra=dict(local_rollback=str(home),migration_evidence=str(home)))
                local.status(i,home,'stopping-services',completed=['copy'],remaining=['migration','startup'])
                stop_publication_jobs(prior)
            # Reservation transfers to child; exact sentinel checks any gap commit
            # while child holds BEGIN IMMEDIATE, before its first DDL.
            publish_runtime(target,snapshot=home,prior=prior,record=True,migration_permit=permit,finish_preparation=finish_preparation,provider_execution_seconds=duration)
        local.status(i,home,'published',completed=['copy','migration','startup'],remaining=[])
    except BaseException as error:
        initial_error = f'{type(error).__name__}: {error}'
        local.status(i,home,'failed',error=initial_error)
        try:
            with rollback_section():
                from lattice.migration_permit import PreparationDeferred
                from lattice.snapshot_index import SnapshotResourceRefusal
                recovery_identity = identity if isinstance(error, (PreparationDeferred, SnapshotResourceRefusal, TimeoutError)) else None
                published = recover_maintenance(local_preparation_identity=recovery_identity, published_target=target)
        except BaseException as recovery_error:
            raise BaseExceptionGroup('restricted upgrade and recovery failed',[error,recovery_error])
        if published and isinstance(error, Exception):
            local.status(i, home, 'published', completed=['copy', 'migration', 'startup'], remaining=[],
                         error=None, publication_recovery={'initial_error': initial_error})
            print(f'Initial publication error: {initial_error}', file=sys.stderr, flush=True)
            return
        raise
    finally:
        if identity is not None:
            identity.close()
        inputs.close()


class _ProductionExclusion:
    """Private live descriptions; no path, JSON receipt or preceding CLI is a lease."""

    def __init__(self, roots, *, include_repository=True):
        worker = roots['worker_root'] / 'worker.lock'
        self.paths = (worker, roots['repository']) if include_repository else (worker,)
        self.descriptors = []
        self.owner = os.getpid()
        self.active = False

    def __enter__(self):
        try:
            for path in self.paths:
                descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
                self.descriptors.append(descriptor)
                if path == self.paths[0] and not stat.S_ISREG(os.fstat(descriptor).st_mode):
                    raise MaintenanceRecoveryRefused('backup worker lock is not a regular file')
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.active = True
            self.check()
            return self
        except BaseException:
            self.__exit__(None, None, None)
            raise

    def check(self):
        if not self.active or self.owner != os.getpid():
            raise MaintenanceRecoveryRefused('continuing production exclusion is absent')
        for path, descriptor in zip(self.paths, self.descriptors, strict=True):
            opened, named = os.fstat(descriptor), path.lstat()
            if (opened.st_dev, opened.st_ino) != (named.st_dev, named.st_ino) or path.resolve(strict=True) != path:
                raise MaintenanceRecoveryRefused('continuing production exclusion identity changed')
            probe = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
            try:
                try:
                    fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    pass
                else:
                    raise MaintenanceRecoveryRefused('continuing production exclusion was released')
            finally:
                os.close(probe)

    def __exit__(self, *_args):
        self.active = False
        for descriptor in reversed(self.descriptors):
            os.close(descriptor)
        self.descriptors.clear()


def _production_marker(path, reference, lease):
    """Complete-file/no-replace publication; retain prepared bytes on interruption."""
    from lattice.production_writer_boundary import _document
    lease.check()
    expected = {'qualification': reference}
    try:
        existing = _document(path)[1]
    except FileNotFoundError:
        existing = None
    if existing is not None:
        if existing != expected:
            raise MaintenanceRecoveryRefused('existing production marker differs')
        # A previous link may have become visible just before directory fsync failed.
        sync_directory(path.parent)
        return
    raw = (json.dumps(expected, sort_keys=True) + '\n').encode()
    prepared = path.with_name(path.name + '.prepared-' + uuid.uuid4().hex)
    with prepared.open('xb') as stream:
        os.fchmod(stream.fileno(), 0o600)
        stream.write(raw)
        stream.flush()
        sync_file(stream.fileno())
    lease.check()
    os.link(prepared, path, follow_symlinks=False)
    sync_directory(path.parent)


def admit_production_writers(plan_path, qualification, *, validator, fault=None):
    """Install four markers through the existing installer maintenance boundary.

    Call inside the exact installed interpreter with the independently reviewed
    C19 validator module and the sealed qualification reference. Importing this
    caller starts nothing. Repeating this same call resumes partial publication.
    No native initialization, service selection, restore or admission generation.
    """
    from lattice.production_writer_boundary import MARKER, _document, admission

    def verify(reference):
        actual, value = _document(reference['ref'])
        if actual != reference:
            raise MaintenanceRecoveryRefused('production transition bound bytes changed: ' + reference['ref'])
        return value

    plan_reference, plan = _document(plan_path)
    config = verify(plan['configuration'])
    if qualification['ref'] != config['closure_qualification']:
        raise MaintenanceRecoveryRefused('production transition qualification path differs')
    document = verify(qualification)
    if document['allocation_accounting']['production_basis']['inputs'] != plan:
        raise MaintenanceRecoveryRefused('production transition plan differs from sealed admission')
    roots = {'worker_root': Path(config['control_root']),
             **{key: Path(config['backend'][key]) for key in ('repository', 'control', 'kit')}}
    # Capture the reviewed execution closure, including the external validator,
    # without importing a producer or creating a new qualification authority.
    validator_home = Path(validator.__file__).resolve(strict=True).parent
    entry_paths = [Path(__file__).resolve(strict=True),
                   *(validator_home / name for name in
                     ('validator.py', 'native_witnesses.py', 'evidence.py', 'initialize.py'))]
    entries = {str(path): exact_sha256(path) for path in entry_paths}
    sealed_sources = {item['ref']: item['sha256'] for item in document['generated_object']['sources']}
    if any(sealed_sources.get(str(path)) != entries[str(path)] for path in entry_paths[1:]):
        raise MaintenanceRecoveryRefused('production validator differs from sealed admission source closure')
    intent = dict(plan=plan_reference, qualification=qualification, entries=entries)
    with maintenance_lock(), _ProductionExclusion(roots) as lease:
        # Validate actual installed origins/configuration/source/domain identities
        # before any marker write, including recovery and completed retries.
        admission(config, qualification=qualification, require_markers=False)
        record = read_maintenance_record()
        if record is not None:
            if record['phase'] != 'production-admitting' or record.get('production_markers') != intent:
                raise MaintenanceRecoveryRefused('another maintenance or changed production transition is retained')
        else:
            present = [(root / MARKER).exists() for root in roots.values()]
            if any(present):
                if not all(present):
                    raise MaintenanceRecoveryRefused('partial markers lack retained installer transition')
                lease.check()
                return admission(config, qualification=qualification)
            # The untouched initialized footprint is meaningful only at this
            # boundary. Once active, ordinary writers may legitimately add data.
            validator.validate(document, plan)
            lease.check()
            write_maintenance_record(phase='production-admitting',
                prior=capture_publication_state(), snapshot=None,
                target=Path(plan['runtime']), target_version=installed_runtime_version(Path(plan['runtime'])),
                extra={'production_markers': intent})
        # Rebind retained immutable inputs on every continuation. Do not rerun
        # initial-footprint validation against an already activated domain.
        for reference in document['generated_object']['sources']:
            path = Path(reference['ref'])
            if exact_sha256(path) != reference['sha256'] or path.resolve(strict=True) != path:
                raise MaintenanceRecoveryRefused('production admission input changed: ' + str(path))
        census = verify(plan['legacy_census'])
        for item in census['instances']:
            verify(dict(ref=item['origin'], revision=None, sha256=item['sha256']))
        for item in census['retained_requests']:
            verify(dict(ref=item['request'], revision=None, sha256=item['request_sha256']))
        # Retained native witnesses remain retrospective evidence, never live
        # native admission or a replacement for reservation/capacity checks.
        observations = validator.NativeWitnesses().replay(plan)
        if set(observations) != set(validator.CASES):
            raise MaintenanceRecoveryRefused('required retained native lifecycle coverage missing')
        for name, value in observations.items():
            store, observation = value['store'], value['observation']
            if (observation.get('observation_errors') or observation.get('groups')
                    or any(observation.get('kernel', {}).values())
                    or any(observation.get('exclusion', {}).get(key) is not True
                           for key in ('worker', 'repository'))):
                raise MaintenanceRecoveryRefused('unfinished retained native lifecycle: ' + name)
            if validator.CASES[name] != 'escaped-refusal':
                ledger = store.get('ledger')
                if not ledger or ledger.get('registrations') or ledger.get('integrity') not in ([['ok']], [('ok',)]):
                    raise MaintenanceRecoveryRefused('unfinished retained native registrations: ' + name)
            if not value['loaded'] or 'lattice.backup_operator' not in value['loaded']:
                raise MaintenanceRecoveryRefused('retained imported origin witness missing')
        verify(plan_reference)
        verify(qualification)
        for index, root in enumerate(roots.values(), 1):
            _production_marker(root / MARKER, qualification, lease)
            if fault is not None:
                fault(index)
        lease.check()
        result = admission(config, qualification=qualification)
        # Clearing operational intent never restores old bytes or removes markers.
        # If interrupted here, continuation accepts writes since activation.
        clear_maintenance_record()
        return result


def default_candidate_verification(target: Path, snapshot: Path | None) -> None:
    verify_candidate_workflow_packs(target)
    verify_candidate_backup(target, snapshot)
    qualify_candidate_migration(target, snapshot)


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--legacy-data-root", type=Path, default=DEFAULT_LEGACY_ROOT)
    parser.add_argument("--skip-tests", action="store_true", help="reserved for recovery; normal upgrades must run assurance")
    parser.add_argument("--rollback-snapshot", type=Path, help="reuse a verified snapshot only if its database state still matches the stopped service")
    parser.add_argument("--recover", action="store_true", help="only resolve an interrupted maintenance record; do not build or publish")
    parser.add_argument('--publish-backup-only', type=Path,
                        help='switch only the backup job to an existing immutable runtime with a committed schedule')
    parser.add_argument('--scheduled-wrapper', type=Path)
    parser.add_argument('--scheduled-storage', type=Path)
    parser.add_argument('--backup-operator-config', type=Path)
    parser.add_argument('--publication-mode', choices=('paired', 'service-only-preserve-backup'), default='paired')
    parser.add_argument('--linux-deployment', type=Path, help='explicit Linux source/venv service adoption configuration; no backup schedule changes')
    parser.add_argument('--preparation-limits', type=Path, help='JSON object of bounded per-install preparation limits; omitted fields retain defaults')
    parser.add_argument('--provider-execution-seconds', type=provider_execution_seconds_argument,
                        help='finite positive provider duration; otherwise preserve the service plist setting, default 900s')
    args = parser.parse_args(argv)
    if args.publish_backup_only is not None:
        if (args.recover or args.publication_mode != 'paired' or args.skip_tests
                or args.legacy_data_root != DEFAULT_LEGACY_ROOT
                or any((args.linux_deployment, args.scheduled_wrapper, args.scheduled_storage,
                        args.backup_operator_config, args.provider_execution_seconds,
                        args.preparation_limits, args.rollback_snapshot))):
            parser.error('--publish-backup-only selects an already prepared runtime and cannot be combined with other installer modes or inputs')
        from ops.installer_backup_selection import publish
        from lattice.migration_permit import PreparationLimits, preparation_scope
        with maintenance_lock(), cancellation_scope():
            with preparation_scope(PreparationLimits()):
                publish(sys.modules[__name__], args.publish_backup_only)
        print(f"Selected Lattice backup runtime {args.publish_backup_only.name}")
        return
    if args.linux_deployment is not None:
        if args.publication_mode != 'paired' or any((args.scheduled_wrapper, args.scheduled_storage, args.backup_operator_config)):
            parser.error('Linux service adoption cannot change backup publication settings')
        from ops.installer_linux import configure
        configure(sys.modules[__name__], args.linux_deployment)
        args.publication_mode = 'linux-service-only'
    if args.recover and args.provider_execution_seconds is not None:
        parser.error('--provider-execution-seconds selects publication settings and cannot be used with --recover')
    from lattice.migration_permit import PreparationLimits
    try:
        preparation_limits = None if args.preparation_limits is None else PreparationLimits.from_mapping(json.loads(args.preparation_limits.read_bytes()))
    except (OSError, ValueError, TypeError) as error:
        parser.error(f'invalid --preparation-limits: {error}')
    if not args.recover:
        try:
            scheduled_sources = None if args.linux_deployment else selected_scheduled_sources(args.scheduled_wrapper, args.scheduled_storage, args.backup_operator_config)
        except ValueError as error:
            parser.error(str(error))
    with maintenance_lock(), cancellation_scope():
        # Interrupted state is consumed explicitly before any new attempt captures
        # a "prior" publication; a retry never records an outage as the baseline.
        recovered = recover_maintenance(preparation_limits=preparation_limits)
        if args.recover:
            retained = read_maintenance_record()
            if retained is not None and retained['phase'] == 'local-preparing':
                print('Local upgrade preparation retained; rerun the ordinary installer with identical inputs to resume', flush=True)
            else:
                print("Recovered interrupted maintenance" if recovered else "No interrupted maintenance recorded", flush=True)
            return
        preflight_upgrade_schema(args.rollback_snapshot, preparation_limits=preparation_limits)
        lattice_revision = git_revision(SOURCE_ROOT) if args.skip_tests else verify_source()
        from lattice.migration_permit import preparation_scope
        with preparation_scope(preparation_limits or PreparationLimits()):
            migrate_legacy_data(args.legacy_data_root.expanduser().resolve())
        target = install_runtime(lattice_revision)

        def revision_unchanged() -> None:
            if git_revision(SOURCE_ROOT) != lattice_revision:
                raise RuntimeError("source revision changed before runtime publication")

        perform_upgrade(target, rollback_snapshot=args.rollback_snapshot, verify_candidate=default_candidate_verification, before_cutover=revision_unchanged, scheduled_sources=scheduled_sources, preparation_limits=preparation_limits, publication_mode=args.publication_mode, provider_execution_seconds=args.provider_execution_seconds)
    print(f"Installed Lattice runtime {target.name}")
    print(f"CLI: {SHIM}")
    print(f"State: {DEFAULT_DATA_ROOT}")


if __name__ == "__main__":
    reexec_in_source_environment()
    bootstrap_source_imports()
    main()
