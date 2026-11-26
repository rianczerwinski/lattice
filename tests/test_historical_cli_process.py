"""Native process/pipe oracles for the historical CLI launch boundary."""
import fcntl
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import time

import pytest


MODULE = Path(os.environ.get('LATTICE_HISTORICAL_PROCESS_SOURCE',
                            Path(__file__).resolve().parents[1] / 'lattice/historical_cli_process.py'))
BOOT = """import importlib.util,sys
s=importlib.util.spec_from_file_location('launch',sys.argv[1])
m=importlib.util.module_from_spec(s);s.loader.exec_module(m)
raise SystemExit(m.run([sys.executable,'-I','-B',*sys.argv[2:]]))
"""


def start(tmp_path, program, *, module=MODULE):
    target = tmp_path/'target.py'
    target.write_text(program)
    environment = dict(os.environ)
    environment.pop('LATTICE_GUARDIAN_PID', None)
    return subprocess.Popen([sys.executable, '-I', '-B', '-c', BOOT, str(module), str(target)],
                            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            env=environment)


def line(proc):
    ready, _, _ = select.select([proc.stdout], [], [], 5)
    assert ready, 'command did not stream its first output before completion'
    raw = proc.stdout.readline()
    assert raw, 'command exited before its first output: '+proc.stderr.read().decode()
    return json.loads(raw)


def finish(proc):
    if proc.poll() is None:
        proc.kill()
    proc.communicate(timeout=5)


def unlocked(path):
    with path.open('a+b') as handle:
        until = time.monotonic()+5
        while True:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return
            except BlockingIOError:
                if time.monotonic() >= until:
                    pytest.fail('owned descendant still holds its native lock')
                time.sleep(.01)


def test_streams_stdin_and_exact_exit_without_fabricated_guardian(tmp_path):
    proc = start(tmp_path, """import json,os,sys
print(json.dumps({'pid':os.getpid(),'pgid':os.getpgrp(),'guardian':os.environ.get('LATTICE_GUARDIAN_PID')}),flush=True)
value=sys.stdin.buffer.readline()
sys.stdout.buffer.write(value);sys.stdout.buffer.flush()
sys.stderr.buffer.write(b'ordinary stderr\\n');sys.stderr.buffer.flush()
raise SystemExit(7)
""")
    try:
        identity = line(proc)
        assert identity['pid'] == identity['pgid']
        assert identity['guardian'] is None
        assert proc.poll() is None
        stdout, stderr = proc.communicate(b'{"answer":42}\n', timeout=5)
        assert stdout == b'{"answer":42}\n'
        assert stderr == b'ordinary stderr\n'
        assert proc.returncode == 7
    finally:
        finish(proc)


@pytest.mark.parametrize('number', [signal.SIGTERM, signal.SIGINT, signal.SIGHUP])
def test_signal_to_command_owner_reaches_target_and_remains_signal(tmp_path, number):
    proc = start(tmp_path, """import json,os,signal
for s in (signal.SIGTERM,signal.SIGINT,signal.SIGHUP):signal.signal(s,signal.SIG_DFL)
print(json.dumps({'ready':True}),flush=True)
signal.pause()
""")
    try:
        assert line(proc)['ready']
        proc.send_signal(number)
        proc.communicate(timeout=5)
        assert proc.returncode == -number
    finally:
        finish(proc)


def test_target_signal_is_not_relabelled_as_numeric_exit(tmp_path):
    proc = start(tmp_path, "import os,signal;os.kill(os.getpid(),signal.SIGTERM)")
    try:
        proc.communicate(timeout=5)
        assert proc.returncode == -signal.SIGTERM
    finally:
        finish(proc)


def test_owner_death_closes_pipe_and_settles_native_descendant(tmp_path):
    lock = tmp_path/'owned.lock'
    proc = start(tmp_path, """import fcntl,json,os,signal
f=open(%r,'a+b');fcntl.flock(f,fcntl.LOCK_EX)
print(json.dumps({'pid':os.getpid(),'pgid':os.getpgrp()}),flush=True)
signal.pause()
""" % str(lock))
    try:
        identity = line(proc)
        assert identity['pid'] == identity['pgid']
        proc.kill()
        proc.communicate(timeout=5)
        assert proc.returncode == -signal.SIGKILL
        unlocked(lock)
    finally:
        finish(proc)
