"""Subprocess execution with live raw journaling and checkpoint projection."""

from __future__ import annotations

import errno
import os
import hashlib
import queue
import select
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager
from pathlib import Path
from typing import BinaryIO, Mapping, Protocol

from .checkpoint import observe_chunk, observe_sidecar
from .journal import write_all, write_new_file
from .provider_evidence import append_input


# Set only by the explicitly supervised private service before startup.
_PRIVATE_OWNED_PROCESS = None

MAX_MODEL_OUTPUT_BYTES = 64 * 1024 * 1024
MAX_PROCESS_INPUT_BYTES = 64 * 1024 * 1024


class ObservedFile(Protocol):
    """A fixed sidecar's read boundary; providers may bind its path at init."""

    def open(self, mode: str = "rb") -> BinaryIO: ...
# Batch transport reads only. Callbacks, protocol reactions and projections see
# a batch after its raw sync and durable admission, never its pending bytes.
OUTPUT_BATCH_BYTES = 65536
OUTPUT_BATCH_SECONDS = 0.02
# Preserve the existing two-second grace before and after escalation. The
# latter covers both leader reaping and observing asynchronous group exit.
PROCESS_CLEANUP_GRACE_SECONDS = 2.0
# Existing two-second retained-pipe grace permits buffered output to drain after
# the leader exits. It bounds pipe waiting only, never an in-flight admission.
PIPE_DRAIN_GRACE_SECONDS = 2.0
# Sidecars have no writer-provided append contract. Content revalidation is
# unavoidable; space scans by prior extent / rate, with a small-file floor.
SIDECAR_SCAN_SECONDS = 0.25
SIDECAR_VERIFY_BYTES_PER_SECOND = 16 * 1024 * 1024
_PARENT_DEATH_WATCHDOG = """import os,signal,sys,time
parent=int(sys.argv[1]); group=int(sys.argv[2])
while os.getppid()==parent:
    time.sleep(0.1)
try:
    os.killpg(group, signal.SIGKILL)
except ProcessLookupError:
    pass
"""


class ProcessCancelled(RuntimeError):
    """The operator cancelled a bounded process after preserving its output."""

    def __init__(self, command: list[str], stdout: str, stderr: str) -> None:
        super().__init__(f"process cancelled: {command[0] if command else '<unknown>'}")
        self.command = command
        self.stdout = stdout
        self.stderr = stderr


class ProcessOutputLimit(RuntimeError):
    """The provider exceeded the admitted in-memory/output-observation budget."""

    def __init__(self, command: list[str], stdout: str, stderr: str, max_output_bytes: int) -> None:
        super().__init__(f"process exceeded its {max_output_bytes}-byte output limit: {command[0] if command else '<unknown>'}")
        self.command = command
        self.stdout = stdout
        self.stderr = stderr
        self.max_output_bytes = max_output_bytes


class SidecarOutputLimit(RuntimeError):
    """A budget-aware sidecar refused staging before allocating its transport."""

    def __init__(self, requested: int, available: int):
        super().__init__(f"sidecar needs {requested} bytes; shared output credit is {available}")
        self.requested = requested
        self.available = available


class ProcessInputLimit(RuntimeError):
    """A streaming sender exceeded the admitted input budget before delivery."""


class OwnerStoppedProcess(subprocess.CompletedProcess[str]):
    """Owner ended production; returncode still records the real process exit.

    This is not protocol success. Only a caller with its own admitted terminal
    result can decide whether post-result cleanup completed its exchange.
    """


def terminate_process_group(proc: subprocess.Popen[object]) -> None:
    # wait() observes only the leader. Always escalate the owned group, including
    # descendants that ignore TERM and redirect all three standard streams.
    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except (PermissionError, ProcessLookupError):
        if proc.poll() is None:
            proc.terminate()
    try:
        proc.wait(timeout=PROCESS_CLEANUP_GRACE_SECONDS)
    except (ProcessLookupError, subprocess.TimeoutExpired):
        pass
    finally:
        cleanup_deadline = time.monotonic() + PROCESS_CLEANUP_GRACE_SECONDS
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except PermissionError as refusal:
            if proc.poll() is None:
                proc.kill()
                raise
            if refusal.errno != errno.EPERM:
                raise
            # TERM can still be finishing when escalation is refused. Reuse
            # the post-escalation grace, without resending destructive signals.
            # Darwin kill(2)/killpg(2): signal zero sends nothing; only ESRCH
            # proves absence. Present and unknown observations cannot succeed.
            observation_error: OSError | None = None
            while time.monotonic() < cleanup_deadline:
                try:
                    os.killpg(proc.pid, 0)
                except ProcessLookupError as error:
                    if time.monotonic() < cleanup_deadline:
                        break
                    observation_error = error
                except OSError as error:
                    observation_error = error
                else:
                    observation_error = None
                remaining = cleanup_deadline - time.monotonic()
                if remaining > 0:
                    time.sleep(min(OUTPUT_BATCH_SECONDS, remaining))
            else:
                refusal.add_note("owned-group disappearance was not established within the cleanup grace")
                if observation_error is not None:
                    refusal.add_note(f"owned-group completion check failed: {observation_error}")
                raise refusal from observation_error
        except ProcessLookupError:
            pass
        try:
            proc.wait(timeout=max(0.0, cleanup_deadline - time.monotonic()))
        except (ProcessLookupError, subprocess.TimeoutExpired):
            pass


@contextmanager
def _owned_process(command: list[str], *, has_input: bool, cwd: Path | None, env: Mapping[str, str] | None) -> Iterator[tuple[subprocess.Popen[bytes], Callable[[], None]]]:
    """Keep process ownership outside every fallible observation/setup path."""
    if _PRIVATE_OWNED_PROCESS is not None:
        with _PRIVATE_OWNED_PROCESS(command, has_input=has_input, cwd=cwd, env=env) as owned:
            yield owned
        return
    proc = subprocess.Popen(
        command,
        stdin=subprocess.PIPE if has_input else subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        cwd=cwd,
        env=env,
        start_new_session=True,
    )
    watchdog = None
    stopped = False
    stop_lock = threading.Lock()

    def stop() -> None:
        nonlocal stopped
        with stop_lock:
            if not stopped:
                terminate_process_group(proc)
                stopped = True

    try:
        watchdog = subprocess.Popen(
            [sys.executable, "-c", _PARENT_DEATH_WATCHDOG, str(os.getpid()), str(proc.pid)],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        yield proc, stop
    finally:
        try:
            stop()
        finally:
            try:
                if watchdog is not None and watchdog.poll() is None:
                    watchdog.terminate()
                    try:
                        watchdog.wait(timeout=2)
                    except subprocess.TimeoutExpired:
                        watchdog.kill()
                        watchdog.wait(timeout=2)
            finally:
                for stream in (proc.stdin, proc.stdout, proc.stderr):
                    if stream is not None:
                        stream.close()


def _journal_root(stdout_journal: Path | None, stderr_journal: Path | None) -> Path | None:
    paths = [path for path in (stdout_journal, stderr_journal) if path is not None]
    if not paths or any(path.parent != paths[0].parent for path in paths):
        return None
    return paths[0].parent


def run_bounded(
    command: list[str],
    *,
    timeout: float | None,
    input_text: str | None = None,
    input_messages: queue.Queue[bytes | None] | None = None,
    cwd: Path | None = None,
    env: Mapping[str, str] | None = None,
    stdout_journal: Path | None = None,
    stderr_journal: Path | None = None,
    observed_files: Mapping[str, ObservedFile] | None = None,
    cancel_event: threading.Event | None = None,
    owner_stop_event: threading.Event | None = None,
    on_chunk: Callable[[str, bytes], None] | None = None,
    on_input_admitted: Callable[[int, bytes], None] | None = None,
    on_sidecar: Callable[[str, int, bytes, dict], None] | None = None,
    max_output_bytes: int = MAX_MODEL_OUTPUT_BYTES,
    max_input_bytes: int = MAX_PROCESS_INPUT_BYTES,
) -> subprocess.CompletedProcess[str]:
    """Run one owned process; an optional queue keeps its input channel open.

    Queue messages are bytes, in FIFO order; None closes input. Empty queues do
    not mean EOF. Child exit, cancellation and timeout stop the writer without
    requiring a sentinel. Queue delivery is not a native action acknowledgement.
    Protocol framing, permission decisions and their durable records belong to
    the caller. The transport never interprets or grants permission.
    """
    if isinstance(max_output_bytes, bool) or not isinstance(max_output_bytes, int) or max_output_bytes < 1:
        raise ValueError("max_output_bytes must be a positive integer")
    if isinstance(max_input_bytes, bool) or not isinstance(max_input_bytes, int) or max_input_bytes < 1:
        raise ValueError("max_input_bytes must be a positive integer")
    if input_text is not None and input_messages is not None:
        raise ValueError("input_text and input_messages are mutually exclusive")
    initial_input = None if input_text is None else input_text.encode("utf-8")
    if initial_input is not None and len(initial_input) > max_input_bytes:
        raise ProcessInputLimit(f"process input exceeds its {max_input_bytes}-byte input limit")
    if cancel_event is not None and cancel_event.is_set():
        raise ProcessCancelled(command, "", "")
    if owner_stop_event is not None and owner_stop_event.is_set():
        raise OSError('process owner stopped before launch')
    root = _journal_root(stdout_journal, stderr_journal)
    if on_input_admitted is not None:
        if root is None:
            raise ValueError('input admission requires a journal root')
        write_new_file(root / 'stdin.accepted.log', b'')
    with _owned_process(command, has_input=initial_input is not None or input_messages is not None, cwd=cwd, env=env) as (proc, stop), ExitStack() as monitors:
        writer_monitors = {}
        for channel, stream in (("stdout", proc.stdout), ("stderr", proc.stderr)):
            # A private duplicate prevents descriptor reuse while a drain
            # thread closes its stream. Keeping a reader open cannot hide HUP.
            descriptor = os.dup(stream.fileno())
            monitors.callback(os.close, descriptor)
            poller = select.poll()
            poller.register(descriptor, select.POLLHUP)
            writer_monitors[channel] = poller
        root = _journal_root(stdout_journal, stderr_journal)
        stdout_chunks: list[bytes] = []
        stderr_chunks: list[bytes] = []
        drain_errors: list[tuple[str, Path, BaseException]] = []
        input_errors: list[BaseException] = []
        input_stop = threading.Event()
        drain_cutoffs = {channel: threading.Event() for channel in writer_monitors}
        output_limit_hit = threading.Event()
        output_lock = threading.Lock()
        evidence_lock = threading.Lock()
        evidence_failed = threading.Event()
        observed_output_bytes = 0

        def request_stop():
            # Cancellation ends production/input, not retention. Owned writers
            # stop first; their finite buffered output still belongs to this run.
            input_stop.set()
            stop()

        def admit_output(chunk: bytes, captured: list[bytes] | None = None) -> bytes:
            """Reserve the bounded byte budget before exposing a chunk anywhere."""
            nonlocal observed_output_bytes
            with output_lock:
                available = max(0, max_output_bytes - observed_output_bytes)
                admitted = chunk[:available]
                if captured is not None and admitted:
                    captured.append(admitted)
                observed_output_bytes += len(chunk)
                if len(chunk) > available:
                    output_limit_hit.set()
                return admitted

        def reserve_sidecar(size: int) -> None:
            # Provider snapshots stage only after this atomic shared reservation.
            # Reserved bytes are charged once, not again during sidecar draining.
            nonlocal observed_output_bytes
            with output_lock:
                available = max(0, max_output_bytes - observed_output_bytes)
                if size > available:
                    output_limit_hit.set()
                    raise SidecarOutputLimit(size, available)
                observed_output_bytes += size

        def drain(channel: str, stream, chunks: list[bytes], journal_path: Path | None) -> None:
            descriptor: int | None = None
            pending = bytearray()
            flush_at = None

            def flush() -> None:
                nonlocal flush_at
                if not pending:
                    return
                raw = bytes(pending)
                # Retain a diagnostic tail even when another boundary failed.
                if descriptor is not None:
                    write_all(descriptor, raw)
                    os.fsync(descriptor)
                pending.clear()
                flush_at = None
                with evidence_lock:
                    if evidence_failed.is_set():
                        return
                    try:
                        if on_chunk is not None:
                            on_chunk(channel, raw)
                        if root is not None:
                            observe_chunk(root, channel, raw)
                    except BaseException:
                        evidence_failed.set()
                        raise

            try:
                if journal_path is not None:
                    journal_path.parent.mkdir(parents=True, exist_ok=True)
                    descriptor = os.open(journal_path, os.O_APPEND | os.O_CREAT | os.O_WRONLY, 0o600)
                while True:
                    # Only an escaped, still-open writer permits a cutoff.
                    # HUP means a finite buffer: slow admission cannot expire it.
                    if drain_cutoffs[channel].is_set() and not any(
                        events & select.POLLHUP for _fd, events in writer_monitors[channel].poll(0)
                    ):
                        flush()
                        break
                    if pending:
                        wait = max(0, flush_at - time.monotonic())
                        if not select.select([stream], [], [], wait)[0] or time.monotonic() >= flush_at:
                            flush()
                            continue
                    # A pipe retained outside our process group must not leave
                    # an uninterruptible reader behind after shutdown. Once the
                    # owned writers stop, drain ready bytes and flush the tail.
                    if not select.select([stream], [], [], OUTPUT_BATCH_SECONDS)[0]:
                        continue
                    chunk = os.read(stream.fileno(), OUTPUT_BATCH_BYTES - len(pending))
                    if not chunk:
                        flush()  # EOF/terminal ownership cannot outrun admission.
                        break
                    admitted = admit_output(chunk, chunks)
                    if admitted:
                        if not pending:
                            flush_at = time.monotonic() + OUTPUT_BATCH_SECONDS
                        pending.extend(admitted)
                    if len(pending) >= OUTPUT_BATCH_BYTES:
                        flush()
                    if len(admitted) != len(chunk):
                        flush()
                        break
            except BaseException as exc:  # noqa: BLE001 - durable transport boundary
                evidence_failed.set()
                drain_errors.append((channel, journal_path or Path("<unset>"), exc))
            finally:
                try:
                    if descriptor is not None:
                        os.close(descriptor)
                except OSError as exc:
                    evidence_failed.set()
                    drain_errors.append((channel, journal_path or Path('<unset>'), exc))
                finally:
                    try:
                        stream.close()
                    except OSError as exc:
                        evidence_failed.set()
                        drain_errors.append((channel, journal_path or Path('<unset>'), exc))

        stdout_thread = threading.Thread(target=drain, args=("stdout", proc.stdout, stdout_chunks, stdout_journal), name="process-stdout-journal")
        stderr_thread = threading.Thread(target=drain, args=("stderr", proc.stderr, stderr_chunks, stderr_journal), name="process-stderr-journal")
        stdout_thread.start()
        stderr_thread.start()

        def write_input() -> None:
            if proc.stdin is None:
                return
            try:
                os.set_blocking(proc.stdin.fileno(), False)
                if input_stop.is_set() or (cancel_event is not None and cancel_event.is_set()):
                    return
                if input_messages is None:
                    if on_input_admitted is not None and initial_input:
                        append_input(root, 0, initial_input, on_input_admitted)
                    deliver(initial_input or b"")
                    return
                input_bytes = 0
                while not input_stop.is_set() and proc.poll() is None:
                    try:
                        message = input_messages.get(timeout=0.02)
                    except queue.Empty:
                        continue
                    if message is None:
                        break
                    if not isinstance(message, bytes):
                        raise TypeError("process input messages must be bytes or None")
                    if input_stop.is_set() or (cancel_event is not None and cancel_event.is_set()):
                        break
                    if input_bytes + len(message) > max_input_bytes:
                        raise ProcessInputLimit(f"process input exceeds its {max_input_bytes}-byte input limit")
                    if on_input_admitted is not None and message:
                        append_input(root, input_bytes, message, on_input_admitted)
                    input_bytes += len(message)
                    if not deliver(message):
                        break
            except BaseException as exc:  # noqa: BLE001 - process input boundary
                evidence_failed.set()
                input_errors.append(exc)
            finally:
                try:
                    proc.stdin.close()
                except BrokenPipeError:
                    pass  # Flush on close can observe the same native EOF.
                except OSError as exc:
                    evidence_failed.set()
                    input_errors.append(exc)

        def deliver(message: bytes) -> bool:
            # Use the descriptor directly: a BufferedWriter can block in flush
            # or close even after its owning process has exited.
            remaining = memoryview(message)
            while remaining:
                if input_stop.is_set() or (cancel_event is not None and cancel_event.is_set()):
                    return False
                if not select.select([], [proc.stdin], [], OUTPUT_BATCH_SECONDS)[1]:
                    continue
                if input_stop.is_set() or (cancel_event is not None and cancel_event.is_set()):
                    return False
                try:
                    written = os.write(proc.stdin.fileno(), remaining[:OUTPUT_BATCH_BYTES])
                except BlockingIOError:
                    continue
                except BrokenPipeError:
                    return False  # Native EOF, distinct from persistence failure.
                remaining = remaining[written:]
            return True

        input_thread: threading.Thread | None = None
        if input_text is not None or input_messages is not None:
            input_thread = threading.Thread(target=write_input, name="process-stdin-writer")
            input_thread.start()

        offsets = {name: 0 for name in (observed_files or {})}
        identities = {}
        prefixes = {name: hashlib.sha256() for name in (observed_files or {})}
        next_sidecar_scan = {name: 0.0 for name in (observed_files or {})}

        def refresh_sidecars(*, final: bool = False) -> None:
            if root is None or evidence_failed.is_set():
                return
            for name, path in (observed_files or {}).items():
                if evidence_failed.is_set() or (not final and cancel_event is not None and cancel_event.is_set()):
                    return
                if not final and time.monotonic() < next_sidecar_scan[name]:
                    continue
                # Budget-aware openers reserve the exact new transport extent
                # before staging. Ordinary fixed paths retain chunk admission.
                budgeted_open = getattr(path, 'open_budgeted', None)
                try:
                    handle = budgeted_open(reserve_sidecar) if budgeted_open is not None else path.open('rb')
                except (FileNotFoundError, SidecarOutputLimit):
                    continue
                with handle:
                    stat = os.fstat(handle.fileno())
                    identity = {'device': stat.st_dev, 'inode': stat.st_ino}
                    if offsets[name] > 0 and (identities[name] != identity or stat.st_size < offsets[name]):
                        raise OSError(f'provider sidecar replaced or truncated: {name}')
                    identities[name] = identity
                    next_sidecar_scan[name] = time.monotonic() + max(SIDECAR_SCAN_SECONDS, offsets[name] / SIDECAR_VERIFY_BYTES_PER_SECOND)
                    # Revalidate the observed prefix, including truncate-and-
                    # regrow on the same inode. This describes observations,
                    # not a promise that the provider pathname is immutable.
                    prior = hashlib.sha256()
                    remaining = offsets[name]
                    while remaining:
                        if evidence_failed.is_set() or (not final and cancel_event is not None and cancel_event.is_set()):
                            return
                        part = handle.read(min(65536, remaining))
                        if not part:
                            raise OSError(f'provider sidecar truncated: {name}')
                        prior.update(part)
                        remaining -= len(part)
                    if prior.digest() != prefixes[name].digest():
                        raise OSError(f'provider sidecar observed prefix changed: {name}')
                    handle.seek(offsets[name])
                    # Fix a finite observed extent; a noisy writer cannot hold
                    # the supervisor in this loop forever by appending faster.
                    remaining = stat.st_size - offsets[name]
                    while remaining and (budgeted_open is not None or not output_limit_hit.is_set()):
                        if evidence_failed.is_set() or (not final and cancel_event is not None and cancel_event.is_set()):
                            return
                        chunk = handle.read(min(OUTPUT_BATCH_BYTES, remaining))
                        if not chunk:
                            raise OSError(f'provider sidecar truncated during observation: {name}')
                        remaining -= len(chunk)
                        admitted = chunk if budgeted_open is not None else admit_output(chunk)
                        if admitted:
                            # Raw diagnostic copy precedes admission because the
                            # provider-owned source may disappear on teardown.
                            diagnostic = root / f'sidecar-{name}.observed.log'
                            try:
                                with diagnostic.open('ab') as saved:
                                    write_all(saved.fileno(), admitted)
                                    os.fsync(saved.fileno())
                                with evidence_lock:
                                    if evidence_failed.is_set():
                                        return
                                    try:
                                        if on_sidecar is not None:
                                            on_sidecar(name, offsets[name], admitted, identity)
                                        prefixes[name].update(admitted)
                                        offsets[name] += len(admitted)
                                        observe_sidecar(root, name, admitted)
                                    except BaseException:
                                        evidence_failed.set()
                                        raise
                            except BaseException as exc:
                                # A failing filesystem may prevent even a raw
                                # copy. Keep the exact bounded active chunk on
                                # the exception; never present it as admitted.
                                exc.diagnostic_bytes = admitted
                                exc.diagnostic_path = diagnostic
                                raise
                        if len(admitted) != len(chunk):
                            break

        deadline = None if timeout is None else time.monotonic() + max(timeout, 0.001)
        timed_out = False
        cancelled = False
        owner_stopped = False
        observation_failed = False
        supervision_done = threading.Event()
        supervision_errors = []

        def supervise_sidecars() -> None:
            # Admission may hold evidence_lock or block in filesystem I/O.
            # Process supervision cannot share that wait. Natural exit ends
            # deadline supervision; slow retention is still joined below.
            nonlocal timed_out, cancelled, owner_stopped
            try:
                while not supervision_done.wait(.02):
                    if proc.poll() is not None:
                        return
                    if cancel_event is not None and cancel_event.is_set():
                        cancelled = True
                    elif deadline is not None and time.monotonic() >= deadline:
                        timed_out = True
                    elif owner_stop_event is not None and owner_stop_event.is_set():
                        owner_stopped = True
                    elif not evidence_failed.is_set() and not output_limit_hit.is_set():
                        continue
                    request_stop()
                    return
            except BaseException as error:
                supervision_errors.append(error)

        supervision_thread = None
        if observed_files:
            supervision_thread = threading.Thread(target=supervise_sidecars, name='process-sidecar-supervisor')
            supervision_thread.start()
        try:
            while proc.poll() is None:
                refresh_sidecars()
                if evidence_failed.is_set():
                    request_stop()
                    break
                if output_limit_hit.is_set():
                    request_stop()
                    break
                if cancel_event is not None and cancel_event.is_set():
                    cancelled = True
                    request_stop()
                    break
                if deadline is not None and time.monotonic() >= deadline and proc.poll() is None:
                    timed_out = True
                    request_stop()
                    break
                if owner_stop_event is not None and owner_stop_event.is_set():
                    owner_stopped = True
                    request_stop()
                    break
                time.sleep(0.02)
        except BaseException:  # noqa: BLE001 - stop owned work before draining on any observation failure
            evidence_failed.set()
            observation_failed = True
            request_stop()
            raise
        finally:
            supervision_done.set()
            if supervision_thread is not None:
                supervision_thread.join()
            input_stop.set()
            retained_pipe = False
            try:
                # Freeze owned writers before draining pipes and final sidecars.
                request_stop()
                # Input has no post-exit delivery obligation. Nonblocking writes
                # observe input_stop; an already active admission must settle.
                if input_thread is not None:
                    input_thread.join()
                drain_deadline = time.monotonic() + PIPE_DRAIN_GRACE_SECONDS
                for channel, thread in (("stdout", stdout_thread), ("stderr", stderr_thread)):
                    thread.join(timeout=max(0, drain_deadline-time.monotonic()))
                    if thread.is_alive():
                        closed = any(events & select.POLLHUP for _fd, events in writer_monitors[channel].poll(0))
                        retained_pipe = retained_pipe or not closed
                        if not closed:
                            drain_cutoffs[channel].set()
            finally:
                input_stop.set()
                request_stop()
                for thread in (input_thread, stdout_thread, stderr_thread):
                    if thread is not None:
                        thread.join()
            # timed_out is set only when the live execution observes its
            # deadline, never because teardown or durable admission was slow.
            if not observation_failed and not evidence_failed.is_set():
                refresh_sidecars(final=True)

        if retained_pipe and not timed_out and not cancelled and not output_limit_hit.is_set() and not drain_errors and not input_errors:
            raise OSError("provider child exited while an unowned descendant retained its output pipe")

        stdout = b"".join(stdout_chunks).decode("utf-8", errors="replace")
        stderr = b"".join(stderr_chunks).decode("utf-8", errors="replace")
        if input_errors:
            raise input_errors[0]
        if drain_errors:
            channel, path, cause = drain_errors[0]
            error = OSError(f"could not durably append model {channel} to {path}: {cause}")
            error.add_note(f"captured stdout bytes: {len(stdout.encode('utf-8'))}")
            error.add_note(f"captured stderr bytes: {len(stderr.encode('utf-8'))}")
            error.stdout_bytes = b''.join(stdout_chunks)
            error.stderr_bytes = b''.join(stderr_chunks)
            raise error from cause
        if supervision_errors:
            raise supervision_errors[0]
        if timed_out:
            raise subprocess.TimeoutExpired(command, timeout, output=stdout, stderr=stderr)
        if output_limit_hit.is_set():
            raise ProcessOutputLimit(command, stdout, stderr, max_output_bytes)
        if cancelled:
            raise ProcessCancelled(command, stdout, stderr)
        if owner_stopped:
            return OwnerStoppedProcess(command, proc.returncode, stdout, stderr)
        return subprocess.CompletedProcess(command, proc.returncode, stdout, stderr)
