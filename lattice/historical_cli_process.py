"""Stream a noninteractive historical command in a genuine owned process group.

Reuse runjob's ``process_group=0`` launch and the allocation guardian's
owner-pipe EOF rule without detaching the command or combining its streams.
The target leads its group; no guardian environment authority is invented.
"""
from pathlib import Path
import os
import signal
import subprocess
import sys


FORWARDED = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP, signal.SIGQUIT)


def _owned_exec(owner_fd, command):
    if os.getpid() != os.getpgrp():
        raise RuntimeError('historical command must lead its native process group')
    watcher = os.fork()
    if watcher == 0:
        for number in FORWARDED:
            signal.signal(number, signal.SIG_IGN)
        null = os.open(os.devnull, os.O_RDWR)
        for descriptor in (0, 1, 2):
            os.dup2(null, descriptor)
        if null > 2:
            os.close(null)
        try:
            while os.read(owner_fd, 1):
                pass
        finally:
            # Membership pins this live group even after its leader exits.
            # Kill our own group, never a persisted or potentially reused PID.
            os.killpg(os.getpgrp(), signal.SIGKILL)
        os._exit(114)
    os.close(owner_fd)
    os.execv(command[0], command)


def run(command):
    """Return the exact exit code or reproduce the target's terminating signal.

    Standard descriptors are inherited, so JSON and stderr remain separate and
    bytes arrive before completion. Terminal job-control handoff is outside
    this noninteractive seam; an already-foreground entry needs no wrapper.
    """
    if not command or not Path(command[0]).is_absolute():
        raise ValueError('absolute historical command required')
    if os.isatty(0):
        raise ValueError('terminal input requires the existing native foreground group')
    reader, writer = os.pipe()
    child = None
    pending = []
    previous = {}

    def forward(number, _frame):
        if child is None:
            pending.append(number)
        else:
            try:
                os.killpg(child.pid, number)
            except ProcessLookupError:
                # The direct target may have exited before its status is read.
                pass

    try:
        for number in FORWARDED:
            previous[number] = signal.signal(number, forward)
        child = subprocess.Popen(
            [sys.executable, '-I', '-B', str(Path(__file__).resolve()),
             '--owned-exec', str(reader), '--', *command],
            process_group=0, pass_fds=(reader,))
        os.close(reader)
        reader = None
        for number in pending:
            forward(number, None)
        status = child.wait()
    finally:
        if reader is not None:
            os.close(reader)
        # Normal exit and abrupt owner death use the same guardian EOF rule.
        os.close(writer)
        for number, handler in previous.items():
            signal.signal(number, handler)
    if status < 0:
        number = -status
        signal.signal(number, signal.SIG_DFL)
        os.kill(os.getpid(), number)
        return 128 + number
    return status


if __name__ == '__main__':
    if len(sys.argv) < 5 or sys.argv[1] != '--owned-exec' or sys.argv[3] != '--':
        raise ValueError('owned historical exec boundary required')
    _owned_exec(int(sys.argv[2]), sys.argv[4:])
