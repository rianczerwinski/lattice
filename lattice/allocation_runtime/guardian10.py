"""Foreground guardian adapted from lattice.run_launcher; owner pins its PID.

The guardian never exits/reaps itself after the importer exits. The supervisor
holds this direct child unreaped until its final group signal has been sent.
The inherited owner pipe fails closed if the supervisor disappears.
"""
import json
import os
from pathlib import Path
import select
import signal
import sys
import time


def save(path, value):
    temporary = path.with_suffix('.next')
    with temporary.open('w') as stream:
        json.dump(value, stream, sort_keys=True)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, path)


def main():
    owner_fd, home, *command = sys.argv[1:]
    owner_fd = int(owner_fd)
    home = Path(home)
    if os.getpid() != os.getpgrp():
        raise RuntimeError('guardian must own a fresh session')
    for number in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        signal.signal(number, lambda *_: None)
    os.set_blocking(owner_fd, False)
    # A ready/launch gate is unnecessary for ownership: all future children
    # inherit this already-owned group, even if they spawn before a sample.
    target = os.fork()
    if target == 0:
        os.close(owner_fd)
        for number in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
            signal.signal(number, signal.SIG_DFL)
        env = dict(os.environ, LATTICE_GUARDIAN_PID=str(os.getpgrp()),
                   LATTICE_SUPERVISION_HOME=str(home))
        os.execve(command[0], command, env)
        os._exit(113)
    save(home/'importer.json', {'pid': target, 'pgid': os.getpgrp()})
    status = None
    while True:
        readable, _, _ = select.select([owner_fd], [], [], 0.05)
        if readable and os.read(owner_fd, 1) == b'':
            # Own live group, not a persisted PID. This also kills the guardian.
            os.killpg(os.getpgrp(), signal.SIGKILL)
        if status is None:
            waited, value = os.waitpid(target, os.WNOHANG)
            if waited:
                status = os.waitstatus_to_exitcode(value)
                save(home/'importer-exit.json', {'pid': target, 'returncode': status,
                                               'observed_monotonic': time.monotonic()})


if __name__ == '__main__':
    main()
