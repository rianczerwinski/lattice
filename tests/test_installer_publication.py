"""Installer entry, actual candidate process and raw-state recovery oracles.

Only OS publication and endpoint transport are substituted. Reads, admission
rows, rollback capture, flock, migration and independent verification are real.
"""
from contextlib import closing
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
from types import SimpleNamespace

import pytest

from lattice.config import LatticeConfig
from lattice.contracts import ProjectCreate
from lattice.maintenance import MaintenanceDeferred
from lattice.snapshot import create_online_snapshot
from lattice.store import LatticeStore
from ops import install
from test_installer_handover import LocalClient
from test_migration_permit import candidate, setup, snapshot


class Endpoint(LocalClient):
    def __init__(self, store, target):
        super().__init__(store)
        self.target = target

    def _request(self, method, path, **_kwargs):
        assert (method, path) == ('GET', '/api/health')
        return dict(runtime_id=self.target.name, version='0.3.1', data_root=str(self.maintenance.store.config.data_root),
                    port=self.maintenance.store.config.port, startup_recovery={'state': 'held'}, startup_recovery_failures=[])


def publication_seams(monkeypatch, target, *, loaded=True):
    from installer_publication_fixture import bind_publication_paths
    bind_publication_paths(install, target.parent / 'publication', monkeypatch=monkeypatch)
    monkeypatch.setattr('lattice.outport.resolve_lattice_service', lambda root: SimpleNamespace(port=9010))
    prior = install.PublicationState(target.parent/'prior' if loaded else None, None,
        install.FileState(b'exact prior shim', 0o700), None, None, loaded, loaded)
    state = [prior]
    actions = []
    monkeypatch.setattr(install, 'capture_publication_state', lambda: state[0])
    monkeypatch.setattr(install, 'unload_job', lambda label: actions.append(('stop', label)))
    monkeypatch.setattr(install, 'install_links', lambda path: actions.append(('links', path)))
    def start(path, *, preserved=None, provider_execution_seconds=None):
        actions.append(('start', path))
    monkeypatch.setattr(install, 'install_launchd', start)
    monkeypatch.setattr(install, 'restore_publication_state', lambda value: (actions.append(('restore', value)), state.__setitem__(0, value)))
    monkeypatch.setattr(install, 'verify_live_service', lambda *args, **kwargs: actions.append(('healthy', args[0])))
    return prior, actions


def run_upgrade(target, verify=None):
    install.perform_upgrade(target, rollback_snapshot=None,
        verify_candidate=verify or install.verify_candidate_backup, before_cutover=lambda: None)


def test_public_entry_freezes_before_capture_releases_after_verified_canonical(setup, monkeypatch):
    env, target = setup
    prior, actions = publication_seams(monkeypatch, target)
    client = Endpoint(env['store'], target)
    monkeypatch.setattr(install, 'installer_maintenance_client', lambda: client)
    captured = []
    def capture():
        assert client.maintenance_status()['phase'] == 'frozen'
        assert not actions
        assert env['store'].get_project(env['project']['project_id'])['title'] == 'Test lattice'
        with pytest.raises(MaintenanceDeferred):
            env['store'].create_project(ProjectCreate(title='held admission'))
        # Own capture must precede the shared snapshot lease: it acquires the
        # same lock. Completion is a causal check against self-deadlock.
        saved = snapshot(env['config'].data_root)
        captured.append(saved)
        return saved
    monkeypatch.setattr(install, 'backup_before_upgrade', capture)
    run_upgrade(target)
    assert len(captured) == 1
    assert [v['action'] for v in client.requests] == ['drain', 'freeze', 'release']
    assert client.maintenance_status()['phase'] == 'serving'
    assert actions[:2] == [('stop', install.SERVICE_LABEL), ('stop', install.BACKUP_LABEL)]
    assert not install.maintenance_record_path().exists()
    outcomes = list((env['config'].data_root/'acceptance/canonical-migrations').glob('*/outcome.json'))
    result = json.loads(outcomes[0].read_bytes())
    assert result['preserved']['projects'] == 1 and result['schema_version'] == 17


def test_general_upgrade_accepts_recovered_ready_candidate(setup, monkeypatch, capsys):
    from lattice.client import LatticeClientError

    env, target = setup
    store = env['store']
    shutil.copytree(install.SOURCE_ROOT/'workflow_packs', target/'package/workflow_packs')
    _prior, actions = publication_seams(monkeypatch, target)
    client = Endpoint(store, target)
    monkeypatch.setattr(install, 'installer_maintenance_client', lambda: client)
    monkeypatch.setattr(install, 'backup_before_upgrade', lambda: snapshot(store.config.data_root))
    wait = install.wait_publication_endpoint
    checked = []

    def delayed_endpoint(selected, version):
        checked.append(selected)
        if len(checked) == 1:
            raise LatticeClientError('planted transport deadline') from ConnectionRefusedError()
        return wait(selected, version)

    def verify_candidate(selected, image):
        assert selected == target and image.is_dir()
        assert env['store'].get_project(env['project']['project_id'])['title'] == 'Test lattice'

    monkeypatch.setattr(install, 'wait_publication_endpoint', delayed_endpoint)
    run_upgrade(target, verify=verify_candidate)

    assert [step for step, _ in actions if step in {'start', 'links', 'restore'}] == ['links', 'start']
    assert set(checked) == {target} and len(checked) >= 2
    assert client.maintenance_status()['phase'] == 'serving'
    assert [x['action'] for x in client.requests] == ['drain', 'freeze', 'release']
    assert not install.maintenance_record_path().exists()
    assert 'planted transport deadline' in capsys.readouterr().err


def test_pre_cutover_verification_failure_releases_without_stopping(setup, monkeypatch):
    env, target = setup
    _prior, actions = publication_seams(monkeypatch, target)
    client = Endpoint(env['store'], target)
    monkeypatch.setattr(install, 'installer_maintenance_client', lambda: client)
    monkeypatch.setattr(install, 'backup_before_upgrade', lambda: snapshot(env['config'].data_root))
    def reject(*_args):
        raise RuntimeError('planted candidate refusal')
    with pytest.raises(RuntimeError, match='planted candidate refusal'):
        run_upgrade(target, reject)
    assert actions == []
    assert client.maintenance_status()['phase'] == 'serving'
    assert not install.maintenance_record_path().exists()


@pytest.fixture(scope='module')
def schema16_seed(tmp_path_factory):
    root = tmp_path_factory.mktemp('installer-schema16')/'seed'
    command = [sys.executable, '-B', '-c',
        'import sys;from pathlib import Path;sys.path.insert(0,"tests/fixtures");from schema16_seed import build;build(Path(sys.argv[1]))', str(root)]
    result = subprocess.run(command, cwd=install.SOURCE_ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    (root.parent/'seed-command.json').write_text(json.dumps(dict(command=command, returncode=result.returncode)))
    (root.parent/'seed.log').write_bytes(result.stdout)
    assert result.returncode == 0, result.stdout.decode()
    return root/'restore-two'


@pytest.mark.parametrize('journal_mode', ['DELETE', 'WAL'])
@pytest.mark.parametrize('fault', [None, 'no-migration', 'row-rewrite', 'restored-write'])
def test_real_schema16_entry_checks_actual_outcome_and_restores_failure(schema16_seed, candidate, tmp_path, monkeypatch, fault, journal_mode):
    root = tmp_path/'canonical'
    shutil.copytree(schema16_seed, root)
    # Restores use DELETE; the running schema16 service selects WAL. Both
    # reachable sources must authorize without rebasing the parent sentinel.
    with closing(sqlite3.connect(root/'lattice.sqlite3')) as db:
        assert db.execute('PRAGMA journal_mode='+journal_mode).fetchone()[0] == journal_mode.lower()
    monkeypatch.setattr(install, 'DEFAULT_DATA_ROOT', root)
    monkeypatch.setattr(install, 'AXISVI_ROOT', tmp_path/'axis')
    monkeypatch.setattr(install, 'installed_runtime_version', lambda _target: '0.3.1')
    from scheduled_fixture import prepare_schedule
    prepare_schedule(candidate, root, tmp_path / 'scheduler')
    _prior, actions = publication_seams(monkeypatch, candidate, loaded=False)
    monkeypatch.setattr(install, 'backup_before_upgrade', lambda: create_online_snapshot(root, reason='installer-schema16'))
    original = install.PublicationPermit.run
    authorize = install.PublicationPermit.authorize
    def observe_authorization(self, request, **kwargs):
        with closing(sqlite3.connect(root/'lattice.sqlite3')) as db:
            assert db.execute('PRAGMA journal_mode').fetchone()[0] == journal_mode.lower()
        return authorize(self, request, **kwargs)
    monkeypatch.setattr(install.PublicationPermit, 'authorize', observe_authorization)
    if fault:
        def broken(self, descriptor):
            if fault == 'restored-write':
                # Commit and undo logical work after qualification. Final rows
                # match, but this must still invalidate the same observer.
                access = object.__new__(LatticeStore)
                access.config = LatticeConfig(data_root=root, axisvi_root=None)
                with access._connect(set_journal_mode=False) as db:
                    db.create_function('lattice_replaying', 0, lambda: 1)
                    rows = list(db.execute('SELECT project_id,title FROM projects'))
                    db.execute("UPDATE projects SET title='unaccepted source write'")
                    db.commit()
                    db.executemany('UPDATE projects SET title=? WHERE project_id=?', [(row['title'],row['project_id']) for row in rows])
                    db.commit()
                original(self, descriptor)
            if fault == 'row-rewrite':
                original(self, descriptor)
                # Bypass ledger tracking as a broken migration could. The exact
                # original-row oracle must reject even a process exiting zero.
                access = object.__new__(LatticeStore)
                access.config = LatticeConfig(data_root=root, axisvi_root=None)
                with access._connect() as db:
                    db.create_function('lattice_replaying', 0, lambda: 1)
                    db.execute("UPDATE projects SET title='candidate rewrote original'")
                    db.commit()
            # A no-op candidate also exits zero but leaves schema16 untouched.
        monkeypatch.setattr(install.PublicationPermit, 'run', broken)
    before, version = install.live_database_generation()
    assert version == 16
    if fault:
        with pytest.raises((OSError, RuntimeError), match='canonical migration schema|changed source-schema rows|database changed during online qualification'):
            run_upgrade(candidate)
        assert install.live_database_generation() == (before, 16)
        assert not any(action[0] == 'start' for action in actions)
        assert not install.maintenance_record_path().exists()
    else:
        def verify(target, saved):
            install.verify_candidate_backup(target, saved)
            install.qualify_candidate_migration(target, saved)
        run_upgrade(candidate, verify)
        with closing(sqlite3.connect(root/'lattice.sqlite3')) as db:
            assert [v for v, in db.execute('SELECT version FROM schema_migrations ORDER BY version')] == list(range(1, 18))
            assert db.execute('SELECT count(*) FROM external_operations').fetchone()[0] > 0
        assert any(action[0] == 'start' for action in actions)
        assert not install.maintenance_record_path().exists()
        captures = list((root/'backups').glob('*/snapshot.json'))
        assert len(captures) == 1
        assert json.loads(captures[0].read_bytes())['reason'] == 'installer-schema16'


def test_recovery_of_healthy_launching_candidate_releases_retained_hold(setup, monkeypatch):
    env, target = setup
    prior, _actions = publication_seams(monkeypatch, target)
    client = Endpoint(env['store'], target)
    monkeypatch.setattr(install, 'installer_maintenance_client', lambda: client)
    control = install.AdmissionHandover.prepare(client, prior=prior, snapshot=None, target=target)
    control.drain_and_freeze()
    install.write_maintenance_record(phase='launching', prior=prior, snapshot=None,
        target=target, target_version='0.3.1', extra={'post_migration_heads': install.append_stream_heads(env['config'].database)})
    assert install.recover_maintenance()
    assert client.maintenance_status()['phase'] == 'serving'
    assert not install.maintenance_record_path().exists()


@pytest.mark.parametrize('admitted', [False, True])
def test_fresh_operator_recovers_process_death_and_preserves_candidate_work(setup, monkeypatch, tmp_path, admitted):
    env,target = setup
    root = env['config'].data_root
    _prior, actions = publication_seams(monkeypatch, target, loaded=False)
    # This is an abrupt installer process exit at the actual launching boundary,
    # not an exception caught by perform_upgrade. All service calls stay local.
    script = '''import os,sys
from pathlib import Path
from lattice import LatticeConfig,LatticeStore
from lattice.contracts import ProjectCreate
from ops import install
root,target=map(Path,sys.argv[1:3])
install.DEFAULT_DATA_ROOT=root
install.AXISVI_ROOT=root.parent/'axis'
import runpy
runpy.run_path(str(install.SOURCE_ROOT/'tests/installer_publication_fixture.py'))['bind_publication_paths'](install,root.parent/'publication')
original_run=install.run
def isolated_run(command,**kwargs):
 if Path(command[0]).resolve() != (target/'.venv/bin/python').resolve():
  raise AssertionError('fixture refuses execution outside its candidate: '+str(command[0]))
 return original_run(command,**kwargs)
install.run=isolated_run
install.installed_runtime_version=lambda _: '0.3.1'
prior=install.PublicationState(None,None,None,None,None,False,False)
install.capture_publication_state=lambda:prior
install.unload_job=lambda _:None
install.install_links=lambda _:None
def die(_, *, preserved=None, provider_execution_seconds=None):
 if sys.argv[3]=='True':
  LatticeStore(LatticeConfig(data_root=root,axisvi_root=None)).create_project(ProjectCreate(title='candidate work must survive'))
 os._exit(91)
install.install_launchd=die
from lattice.migration_permit import PreparationLimits
install.perform_upgrade(target,rollback_snapshot=None,verify_candidate=install.verify_candidate_backup,before_cutover=lambda:None,preparation_limits=PreparationLimits(files=900000,seconds=1200))
'''
    command = [sys.executable,'-B','-c',script,str(root),str(target),str(admitted)]
    result = subprocess.run(command,cwd=install.SOURCE_ROOT,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,timeout=60)
    (tmp_path/'interrupted-command.json').write_text(json.dumps(dict(command=command,returncode=result.returncode)))
    (tmp_path/'interrupted.log').write_bytes(result.stdout)
    assert result.returncode == 91, result.stdout.decode()
    record = install.read_maintenance_record()
    assert record['phase'] == 'launching'
    from lattice.migration_permit import PreparationLimits
    assert record['preparation']==PreparationLimits(files=900000,seconds=1200).identity()
    with pytest.raises(install.MaintenanceRecoveryRefused,match='differ'):
        install.recover_maintenance(preparation_limits=PreparationLimits())
    def unreachable(*_args,**_kwargs):
        raise RuntimeError('synthetic candidate unreachable')
    monkeypatch.setattr(install,'verify_live_service',unreachable)
    if admitted:
        with pytest.raises(install.MaintenanceRecoveryRefused,match='candidate preserved'):
            install.recover_maintenance()
        with closing(sqlite3.connect(root/'lattice.sqlite3')) as db:
            assert db.execute("SELECT count(*) FROM projects WHERE title='candidate work must survive'").fetchone()[0] == 1
        assert install.read_maintenance_record()['refusal'].startswith('candidate ')
        assert not any(action[0]=='restore' for action in actions)
    else:
        with install.maintenance_lock():
            assert install.recover_maintenance()
        assert env['store'].get_project(env['project']['project_id'])['title'] == 'Test lattice'
        assert not install.maintenance_record_path().exists()
        assert any(action[0]=='restore' for action in actions)
        assert list((root/'acceptance/failed-upgrades').glob('*/lattice.sqlite3'))


def test_restored_identity_refusal_keeps_owned_hold_and_recovery_record(setup,monkeypatch,tmp_path):
    env,target = setup
    prior,_actions = publication_seams(monkeypatch,target)
    client = Endpoint(env['store'],prior.current_target)
    monkeypatch.setattr(install,'installer_maintenance_client',lambda:client)
    control = install.AdmissionHandover.prepare(client,prior=prior,snapshot=None,target=target)
    control.drain_and_freeze()
    saved = snapshot(env['config'].data_root)
    install.write_maintenance_record(phase='migrating',prior=prior,snapshot=saved,target=target,target_version='0.3.1')
    # Real restore replaces the file identity. The lifecycle successor owns
    # adoption; this installer must never erase the only retained release intent.
    with pytest.raises(install.MaintenanceRecoveryRefused,match='maintenance target changed'):
        install.recover_maintenance()
    assert install.read_maintenance_record()['phase'] == 'restored'
    assert client.maintenance_status()['phase'] == 'frozen'
    assert not client.maintenance_status()['identity_matches']
