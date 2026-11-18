"""R55: real same-group observation with controlled observer lifetime."""
from contextlib import contextmanager
import json, os, signal, subprocess, sys, threading, time
from pathlib import Path
import pytest
from integrity_fixtures import scenario
from lattice.allocation_runtime import ledger23, lifecycle23
from lattice.allocation_runtime.lifecycle23 import Completion, group_snapshot


def wait_file(path, seconds=4):
    deadline=time.monotonic()+seconds
    while not path.exists():
        assert time.monotonic()<deadline, 'controlled process did not become ready'
        time.sleep(.005)


def complete_child(s, home, code='import sys;sys.stdin.read()'):
    home.mkdir();s.cat.watch(home,tree=True)
    c=Completion(s.cat,home,os.getpgrp())
    p=subprocess.Popen([sys.executable,'-c',code],stdin=subprocess.PIPE)
    c.started(p);p.communicate(timeout=4)
    return c,p


def test_same_group_sampler_overlap(tmp_path,monkeypatch):
    with scenario(tmp_path,monkeypatch) as s:
        c,p=complete_child(s,tmp_path/'native-gate')
        ready,release=tmp_path/'probe-ready',tmp_path/'probe-release'
        original_run=subprocess.run
        probe={};errors=[];entered=threading.Event();settled=threading.Event()
        def controlled_run(args,**kwargs):
            # Keep native_unlinked's real lifetime/budget path; only replace the
            # probe executable to make the offending same-group overlap stable.
            code=f'''import os,time
from pathlib import Path
Path({str(ready)!r}).write_text(str(os.getpid()))
while not Path({str(release)!r}).exists():time.sleep(.005)
'''
            try:return original_run([sys.executable,'-c',code],**kwargs)
            finally:probe['reaped']=True
        monkeypatch.setattr(ledger23.subprocess,'run',controlled_run)
        def sample():
            try:ledger23.native_unlinked(os.getpgrp(),c.home)
            except BaseException as e:errors.append(e)
        sampler=threading.Thread(target=sample);sampler.start();wait_file(ready)
        probe_pid=int(ready.read_text())
        observed=group_snapshot(os.getpgrp())
        assert probe_pid in observed and probe_pid not in c.allowed
        (tmp_path/'overlap-membership.json').write_text(json.dumps(observed))
        original_window=lifecycle23.native_observation_window
        @contextmanager
        def announced(seconds):
            entered.set()
            with original_window(seconds) as remaining:yield remaining
        monkeypatch.setattr(lifecycle23,'native_observation_window',announced)
        def finish():
            try:c.finish(p)
            except BaseException as e:errors.append(e)
            finally:settled.set()
        finisher=threading.Thread(target=finish);finisher.start()
        try:
            assert entered.wait(1)
            assert not settled.wait(.1),'Completion did not wait for sampler-owned probe: '+repr(errors)
        finally:
            release.touch();sampler.join(4);finisher.join(4)
        assert not sampler.is_alive() and not finisher.is_alive()
        assert not errors,repr(errors)
        assert probe['reaped'] and probe_pid not in group_snapshot(os.getpgrp())
        assert c.finished and not list(s.cat.db.execute("SELECT k FROM state WHERE k LIKE 'native:%'"))
        evidence=json.loads((c.home/'settlement.json').read_bytes())
        assert evidence['settled'] and str(probe_pid) not in evidence['observed']


def test_real_lingering_descendant_refuses(tmp_path,monkeypatch):
    with scenario(tmp_path,monkeypatch) as s:
        ready=tmp_path/'descendant-ready'
        code=f'''import subprocess,sys
from pathlib import Path
sys.stdin.read()
p=subprocess.Popen([sys.executable,'-c','import time;time.sleep(3)'])
Path({str(ready)!r}).write_text(str(p.pid))
'''
        c,p=complete_child(s,tmp_path/'native-descendant',code)
        wait_file(ready);descendant=int(ready.read_text())
        try:
            with pytest.raises(RuntimeError,match='native descendants not settled or group identity changed') as failure:
                c.finish(p)
            message=str(failure.value)
            assert str(descendant) in message and 'allowed' in message and 'observed' in message and 'pgid' in message
            (tmp_path/'membership-refusal.json').write_text(json.dumps(dict(error=message)))
            assert not c.finished and list(s.cat.db.execute("SELECT k FROM state WHERE k LIKE 'native:%'"))
            assert not (c.home/'settlement.json').exists()
        finally:
            os.kill(descendant,signal.SIGTERM)


def test_gate_timeout_refuses_with_original_budget(tmp_path,monkeypatch):
    held=threading.Event();release=threading.Event()
    def holder():
        with ledger23.native_observation_window(10):
            held.set();assert release.wait(9)
    with scenario(tmp_path,monkeypatch) as s:
        c,p=complete_child(s,tmp_path/'native-timeout')
        thread=threading.Thread(target=holder);thread.start();assert held.wait(1)
        began=time.monotonic()
        try:
            with pytest.raises(TimeoutError,match='native observation serialization unavailable') as failure:c.finish(p)
            elapsed=time.monotonic()-began
            assert 5.8<=elapsed<7.5,'gate waiting reset or escaped six-second acceptance budget'
            assert not c.finished and list(s.cat.db.execute("SELECT k FROM state WHERE k LIKE 'native:%'"))
            assert not (c.home/'settlement.json').exists()
            (tmp_path/'timeout.json').write_text(json.dumps(dict(error=str(failure.value),elapsed=elapsed)))
        finally:release.set();thread.join(2)
        # The ordinary probe retains its original, shorter two-second bound.
        held.clear();release.clear();thread=threading.Thread(target=holder);thread.start();assert held.wait(1)
        began=time.monotonic()
        try:
            with pytest.raises(TimeoutError,match='serialization unavailable'):ledger23.native_unlinked(os.getpgrp(),c.home)
            assert 1.8<=time.monotonic()-began<3.5
        finally:release.set();thread.join(2)
