"""The kernel, rather than a pid record, decides native maintenance ownership."""
import json
import os
from pathlib import Path
import select
import subprocess
import sys
import time

import pytest

from ops import install


WORKER = "import os,select,sys; os.fstat(int(sys.argv[1])); print(os.getpid(),flush=True); ready=select.select([sys.stdin],[],[],10)[0]; sys.stdin.buffer.read(1) if ready else None"


def ready_line(process):
    assert select.select([process.stdout], [], [], 5)[0], 'owned child did not expose readiness'
    line = process.stdout.readline()
    assert line, process.stderr.read().decode(errors='replace')
    return line


def await_released():
    deadline = time.monotonic()+5
    while True:
        try:
            with install.maintenance_lock():
                return
        except install.MaintenanceOwned:
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.02)


def test_existing_uninherited_owner_releases_normally(tmp_path, monkeypatch):
    monkeypatch.setattr(install, 'DEFAULT_DATA_ROOT', tmp_path)
    with install.maintenance_lock() as descriptor:
        assert isinstance(descriptor, int)
        assert os.fstat(descriptor).st_ino == (tmp_path/install.MAINTENANCE_LOCK).stat().st_ino
    with install.maintenance_lock():
        pass


def test_inherited_worker_keeps_owner_after_parent_context_exits(tmp_path, monkeypatch):
    monkeypatch.setattr(install, 'DEFAULT_DATA_ROOT', tmp_path)
    child = None
    try:
        with install.maintenance_lock() as descriptor:
            child = subprocess.Popen([sys.executable, '-B', '-c', WORKER, str(descriptor)],
                pass_fds=(descriptor,), stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            assert int(ready_line(child)) == child.pid
        with pytest.raises(install.MaintenanceOwned):
            with install.maintenance_lock():
                pass
        child.stdin.write(b'x'); child.stdin.flush()
        assert child.wait(timeout=5) == 0
        await_released()
    finally:
        if child is not None:
            if child.poll() is None:
                child.stdin.close()
            child.wait(timeout=12)
            for stream in (child.stdin, child.stdout, child.stderr):
                stream.close()


def test_parent_death_preserves_inherited_native_owner(tmp_path, monkeypatch):
    monkeypatch.setattr(install, 'DEFAULT_DATA_ROOT', tmp_path)
    read, write = os.pipe()
    parent = None
    script = '''
from pathlib import Path
import json,os,select,subprocess,sys
sys.path.insert(0,sys.argv[1])
from ops import install
install.DEFAULT_DATA_ROOT=Path(sys.argv[2])
with install.maintenance_lock() as descriptor:
    child=subprocess.Popen([sys.executable,'-B','-c',sys.argv[4],str(descriptor)],
        pass_fds=(descriptor,),stdin=int(sys.argv[3]),stdout=subprocess.PIPE,stderr=subprocess.PIPE)
    assert select.select([child.stdout],[],[],5)[0]
    assert int(child.stdout.readline())==child.pid
    print(json.dumps({'worker':child.pid,'parent':os.getpid()}),flush=True)
    sys.stdin.buffer.read(1)
'''
    try:
        parent = subprocess.Popen([sys.executable, '-B', '-c', script,
            str(Path(install.__file__).parents[1]), str(tmp_path), str(read), WORKER],
            pass_fds=(read,), stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        os.close(read); read = None
        observation = json.loads(ready_line(parent))
        assert observation['parent'] == parent.pid and observation['worker'] != parent.pid
        parent.kill(); parent.wait(timeout=5)
        with pytest.raises(install.MaintenanceOwned):
            with install.maintenance_lock():
                pass
        os.write(write, b'x'); os.close(write); write = None
        await_released()
    finally:
        if read is not None:
            os.close(read)
        if write is not None:
            os.close(write)
        if parent is not None:
            if parent.poll() is None:
                parent.kill()
            parent.wait(timeout=5)
            for stream in (parent.stdin, parent.stdout, parent.stderr):
                stream.close()
