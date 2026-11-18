"""Registration must precede target exec; actual Darwin child/Completion checks."""
import json
import os
import subprocess
import sys
import time

import pytest
from integrity_fixtures import scenario
from lattice.allocation_runtime import shared23
from lattice.allocation_runtime.lifecycle23 import Completion


def exited_unreaped(process):
    deadline=time.monotonic()+3
    while True:
        status=os.waitid(os.P_PID,process.pid,os.WEXITED|os.WNOHANG|os.WNOWAIT)
        if status is not None:return status
        assert time.monotonic()<deadline,'controlled target did not exit'
        time.sleep(.005)


def test_immediate_exit_registered_before_exec(tmp_path,monkeypatch):
    with scenario(tmp_path,monkeypatch) as s:
        home=tmp_path/'native-immediate';home.mkdir();s.cat.watch(home,tree=True)
        completion=Completion(s.cat,home,os.getpgrp())
        effect=tmp_path/'target-effect'
        command=[sys.executable,'-I','-B','-c',f'from pathlib import Path;Path({str(effect)!r}).write_text("done")']
        process=completion.launch(command)
        try:
            assert os.waitid(os.P_PID,process.pid,os.WEXITED|os.WNOHANG|os.WNOWAIT) is None
            info=shared23.bsd_info(process.pid)
            identity=shared23.process_identity(info,process.pid,os.getpgrp())
            assert not effect.exists(),'target effects preceded registration'
            assert not completion.finished
            completion.started(process)
            registration=json.loads(s.cat.get('native:'+str(process.pid)))
            assert registration['identity']==identity
            process.wait(timeout=3)
            assert process.returncode==0 and effect.read_text()=='done'
            completion.finish(process)
            assert completion.finished and s.cat.get('native:'+str(process.pid)) is None
            evidence=json.loads((home/'settlement.json').read_bytes())
            assert evidence['settled'] and str(process.pid) not in evidence['observed']
        finally:
            completion.close_gate();process.wait(timeout=3)


def test_registration_failure_preserves_error_and_blocks_exec(tmp_path,monkeypatch):
    with scenario(tmp_path,monkeypatch) as s:
        home=tmp_path/'native-refused';home.mkdir();s.cat.watch(home,tree=True)
        completion=Completion(s.cat,home,os.getpgrp())
        effect=tmp_path/'forbidden-effect'
        process=completion.launch([sys.executable,'-I','-B','-c',f'from pathlib import Path;Path({str(effect)!r}).touch()'])
        error=OSError('planted registration authority refusal')
        def refuse(*args,**kwargs):raise error
        monkeypatch.setattr(s.cat,'native_started',refuse)
        with pytest.raises(OSError) as caught:completion.started(process)
        assert caught.value is error
        process.wait(timeout=3)
        assert process.returncode==125 and not effect.exists()
        assert s.cat.get('native:'+str(process.pid)) is None
        assert not completion.finished and not (home/'settlement.json').exists()


def test_wrong_group_still_refuses_before_exec(tmp_path,monkeypatch):
    with scenario(tmp_path,monkeypatch) as s:
        home=tmp_path/'native-wrong-group';home.mkdir();s.cat.watch(home,tree=True)
        completion=Completion(s.cat,home,os.getpgrp())
        process=completion.launch(['/usr/bin/true'],start_new_session=True)
        with pytest.raises(RuntimeError,match='detached from owning guardian'):completion.started(process)
        process.wait(timeout=3)
        assert process.returncode==125
        assert s.cat.get('native:'+str(process.pid)) is None and not completion.finished


def test_owner_pipe_loss_blocks_target(tmp_path,monkeypatch):
    with scenario(tmp_path,monkeypatch) as s:
        home=tmp_path/'native-owner-loss';home.mkdir();s.cat.watch(home,tree=True)
        completion=Completion(s.cat,home,os.getpgrp())
        effect=tmp_path/'ownerless-effect'
        process=completion.launch([sys.executable,'-I','-B','-c',f'from pathlib import Path;Path({str(effect)!r}).touch()'])
        completion.close_gate();process.wait(timeout=3)
        assert process.returncode==125 and not effect.exists()
        assert not completion.finished


def test_repository_immediate_exit_ordering(tmp_path,monkeypatch):
    # Force the old dispatch to finish before Popen returns to its caller. The
    # gated dispatch returns a still-live trampoline, so registration stays real.
    from test_protected_integrity import assembled
    from lattice import backup_integrity
    from lattice.allocation_runtime import lifecycle23
    original=subprocess.Popen
    original_started=lifecycle23.Completion.started
    reached=[]
    def ordered(command,*args,**kwargs):
        process=original(command,*args,**kwargs)
        if str(command[0]).endswith('/restic'):exited_unreaped(process)
        return process
    def register(self,process):
        assert os.waitid(os.P_PID,process.pid,os.WEXITED|os.WNOHANG|os.WNOWAIT) is None,'native target exited before registration; launch gate missing'
        reached.append(process.pid)
        return original_started(self,process)
    monkeypatch.setattr(subprocess,'Popen',ordered)
    monkeypatch.setattr(lifecycle23.Completion,'started',register)
    with assembled(tmp_path,monkeypatch) as (s,config,cat,monitor):
        result=backup_integrity.run(config,lease_fds=(s.fd,))
        assert result['state']=='complete'
        assert reached and not list(cat.db.execute("SELECT k FROM state WHERE k LIKE 'native:%'"))


def test_exec_preserves_locked_description(tmp_path,monkeypatch):
    with scenario(tmp_path,monkeypatch) as s:
        home=tmp_path/'native-descriptor';home.mkdir();s.cat.watch(home,tree=True)
        completion=Completion(s.cat,home,os.getpgrp())
        effect=tmp_path/'descriptor-effect'
        code=f"""import os,fcntl
from pathlib import Path
fd={s.fd}
fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
assert os.pread(fd,65536,0)
other=os.open({str(tmp_path/'volume-lease')!r},os.O_RDWR)
try:
    try:fcntl.flock(other,fcntl.LOCK_EX|fcntl.LOCK_NB)
    except BlockingIOError:pass
    else:raise AssertionError('reopened description gained inherited lock')
finally:os.close(other)
Path({str(effect)!r}).write_text('same locked description')
"""
        process=completion.launch([sys.executable,'-I','-B','-c',code],pass_fds=(s.fd,))
        try:
            completion.started(process);process.wait(timeout=3)
            assert process.returncode==0 and effect.read_text()=='same locked description'
            completion.finish(process)
        finally:completion.close_gate();process.wait(timeout=3)


def test_exec_restores_native_sigpipe(tmp_path,monkeypatch):
    import signal
    with scenario(tmp_path,monkeypatch) as s:
        home=tmp_path/'native-signal';home.mkdir();s.cat.watch(home,tree=True)
        completion=Completion(s.cat,home,os.getpgrp())
        process=completion.launch(['/bin/sh','-c','kill -PIPE $$; exit 0'])
        try:
            completion.started(process);process.wait(timeout=3)
            assert process.returncode==-signal.SIGPIPE,'trampoline changed native signal disposition'
            completion.finish(process)
        finally:completion.close_gate();process.wait(timeout=3)
