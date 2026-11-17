"""Kernel-oracle custody checks over the changed ordinary process boundaries."""
from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import time

SOURCE=Path(__file__).resolve().parents[1]
HELPERS=Path(os.environ.get('LATTICE_RESTORE_HELPERS', str(SOURCE/'helpers'))).resolve(strict=True)
sys.path[:0]=[str(SOURCE),str(HELPERS),str(SOURCE/'ops')]

import pytest
import storage
import lease21
import qualify_restore_native as native
from lattice.restore_custody import KEY, inherited

SOURCE=Path(__file__).resolve().parents[1]


@contextmanager
def reservation(root, monkeypatch):
    with storage.reservation(root,128*1024,owner='isolated-restore-custody-fixture',state=root/'reservation-state',reserve_bytes=0) as fd:
        info=os.fstat(fd)
        record=next(path for path in (root/'reservation-state/reservations'/str(info.st_dev)).glob('*.json') if path.stat().st_ino==info.st_ino)
        item=lease21.identity(fd,record)
        monkeypatch.setenv(KEY,json.dumps(item))
        monkeypatch.setenv('LATTICE_GUARDIAN_PID',str(os.getpgrp()))
        yield item


def held(path):
    fd=os.open(path,os.O_RDONLY)
    try:
        try:
            fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        return False
    finally:
        os.close(fd)


@pytest.mark.parametrize('mode',['missing','wrong','reopened','unlocked'])
def test_each_action_refuses_bad_description_before_effects(tmp_path,monkeypatch,mode):
    with reservation(tmp_path,monkeypatch) as item:
        extra=None
        if mode=='missing':
            monkeypatch.delenv(KEY)
        elif mode=='reopened':
            extra=os.open(item['path'],os.O_RDWR)
            monkeypatch.setenv(KEY,json.dumps(dict(item,fd=extra)))
        elif mode in ('wrong','unlocked'):
            wrong=tmp_path/'wrong'
            wrong.write_text('{}')
            extra=os.open(wrong,os.O_RDWR)
            altered=dict(item,fd=extra) if mode=='wrong' else lease21.identity(extra,wrong)
            monkeypatch.setenv(KEY,json.dumps(altered))
        try:
            root=tmp_path/'never-created'
            request=dict(evidence_root=str(root))
            import restore_entry23 as entry
            monkeypatch.setattr(entry,'verify_files',lambda files:pytest.fail('invalid custody reached admission setup'))
            plan=tmp_path/'plan.json'
            plan.write_text('{"files":{}}')
            with pytest.raises((OSError,RuntimeError),match='reservation|identity|temporarily unavailable|lock'):
                entry.child(plan,tmp_path/'never-admitted')
            monkeypatch.setattr(native,'load_request',lambda p:(request,{},{}))
            for action in ('restore','verify','continue'):
                with pytest.raises((OSError,RuntimeError),match='reservation|identity|temporarily unavailable|lock'):
                    if action=='restore':
                        native.restore(tmp_path/'request')
                    elif action=='verify':
                        native.verify_before_start(tmp_path/'request',request,{},tmp_path/'receipt')
                    else:
                        native.continue_restored(tmp_path/'request',timeout=1)
                assert not root.exists(), 'invalid custody reached effects'
        finally:
            if extra is not None:
                os.close(extra)


def test_duplicate_description_accepted_without_changing_immutable_request(tmp_path,monkeypatch):
    request=b'{"logical":"fixed restore identity"}'
    with reservation(tmp_path,monkeypatch) as item:
        assert inherited(required=True)==item
        dup=os.dup(item['fd'])
        try:
            monkeypatch.setenv(KEY,json.dumps(dict(item,fd=dup)))
            assert inherited(required=True)['fd']==dup
            assert held(item['path'])
            assert request==b'{"logical":"fixed restore identity"}'
        finally:
            os.close(dup)


def test_strict_exclusive_description(tmp_path,monkeypatch):
    with reservation(tmp_path,monkeypatch) as item:
        assert inherited(required=True)==item
        dup=os.dup(item['fd'])
        try:
            monkeypatch.setenv(KEY,json.dumps(dict(item,fd=dup)))
            assert inherited(required=True)['fd']==dup
            fcntl.flock(dup,fcntl.LOCK_SH)
            with pytest.raises(OSError,match='no live exclusive holder'):
                inherited(required=True)
        finally:
            os.close(dup)


def test_strict_volume_scope(tmp_path,monkeypatch):
    from lattice import restore_custody
    with reservation(tmp_path,monkeypatch) as item:
        assert restore_custody.validate_paths([tmp_path/'future'/'allocation'])==item
        # Planted volume identity: no external mount or allocation is needed to
        # check that a destination outside the reserved device refuses.
        monkeypatch.setattr(restore_custody,'inherited',lambda **kw:dict(item,device=item['device']+1))
        with pytest.raises(OSError,match='outside reserved volume'):
            restore_custody.validate_paths([tmp_path/'future'/'allocation'])


def test_reopened_locked_inode_is_not_inherited_description(tmp_path,monkeypatch):
    with reservation(tmp_path,monkeypatch) as item:
        reopened=os.open(item['path'],os.O_RDWR)
        try:
            monkeypatch.setenv(KEY,json.dumps(dict(item,fd=reopened)))
            assert held(item['path']), 'fixture must retain the actual lock owner'
            with pytest.raises(BlockingIOError):
                inherited(required=True)
        finally:
            os.close(reopened)


def worker(tmp_path,monkeypatch,unit):
    with reservation(tmp_path,monkeypatch) as item:
        env=dict(os.environ)
        # The fixture worker is its own bounded local session. Installed
        # admission, the real guardian and full accounting remain separate.
        with (tmp_path/'stdout').open('wb') as out,(tmp_path/'stderr').open('wb') as err:
            process=subprocess.Popen([sys.executable,'-B',str(SOURCE/'tests/custody_worker.py'),unit,str(tmp_path)],
                env=env,pass_fds=(item['fd'],),stdout=out,stderr=err,start_new_session=True)
            try:
                process.wait(timeout=60)
            except subprocess.TimeoutExpired:
                for gate in ('release','release-provider','release-descendant'):
                    (tmp_path/gate).touch()
                process.terminate()
                try:
                    process.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=2)
                raise
        assert process.returncode==0,(tmp_path/'stderr').read_text()
        result=json.loads((tmp_path/'worker-result.json').read_bytes())
        path=Path(item['path'])
    # All ancestor descriptions are closed here. Only the synthetic allocating
    # descendant can keep the kernel reservation held.
    return result,path


def test_restore_cli_descendant_retains_custody_after_owner_loss(tmp_path,monkeypatch):
    try:
        result,path=worker(tmp_path,monkeypatch,'cli')
        assert result['descendant_ready'], 'actual adapter/CLI/Repository/native forwarding lost custody before payload'
        child=json.loads((tmp_path/'descendant.json').read_bytes())
        assert held(path), 'reservation released while last allocating native descendant survives'
        assert result['error'] and 'descendants not settled' in result['error'], 'direct-child exit was accepted as successful settlement'
        assert child['pid']!=child['pgid']
    finally:
        (tmp_path/'release').touch()
    end=time.monotonic()+3
    while held(path) and time.monotonic()<end:
        time.sleep(.02)
    assert not held(path), 'reservation remained held after final allocating descendant exit'


def test_private_service_provider_is_observed_and_descendants_refuse_settlement(tmp_path,monkeypatch):
    try:
        result,path=worker(tmp_path,monkeypatch,'provider')
        assert result['ready'], 'actual private startup/provider hook dropped custody before dispatch'
        assert result['settled'], 'synthetic provider dispatch did not reach completion assertion'
        rows=result['observation']['processes']
        provider=result['provider']
        assert any(row['pid']==provider['pid'] and row['rss_bytes']>=24*1024**2 for row in rows), 'provider resource contribution missing'
        assert sum(row['rss_bytes'] for row in result['baseline']['processes']) < result['rss_limit']
        assert sum(row['rss_bytes'] for row in rows) > result['rss_limit']
        assert result['refusal']=='sampled_process_group_rss'
        assert provider['pgid']==rows[0]['pgid'], 'provider escaped observed foreground group'
        assert result['settlement']['refused'], 'direct provider exit accepted with allocating descendant still alive'
        assert result['server_refused'], 'direct service exit accepted with allocating descendant still alive'
        assert held(path), 'reservation released while allocating provider descendant survives owner loss'
    finally:
        (tmp_path/'release-provider').touch()
        (tmp_path/'release-descendant').touch()
    end=time.monotonic()+3
    while held(path) and time.monotonic()<end:
        time.sleep(.02)
    assert not held(path), 'reservation remained held after final provider descendant exit'

