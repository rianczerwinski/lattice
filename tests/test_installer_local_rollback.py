"""Local recovery uses real WAL, candidate processes and exact old-row oracles."""
from contextlib import closing
import json
from pathlib import Path
import os
import signal
import shutil
import sqlite3
import subprocess
import sys

import pytest

from lattice import LatticeStore
from lattice.contracts import ProjectCreate
from ops import install
from ops import installer_local_rollback as local
from test_restricted_upgrade import predecessor, rows
from test_migration_permit import candidate
from test_installer_publication import Endpoint, publication_seams


@pytest.fixture
def isolated(predecessor,candidate,monkeypatch,tmp_path):
    root=predecessor.config.data_root
    shutil.copytree(install.SOURCE_ROOT/'workflow_packs',candidate/'package/workflow_packs')
    monkeypatch.setattr(install,'DEFAULT_DATA_ROOT',root)
    monkeypatch.setattr(install,'AXISVI_ROOT',tmp_path/'axis')
    monkeypatch.setattr(install,'installed_runtime_version',lambda _:'0.3.1')
    from scheduled_fixture import prepare_schedule
    prepare_schedule(candidate,root,tmp_path/'scheduler')
    return predecessor,candidate


def test_wal_image_includes_last_accepted_commit_and_reuses_sealed_copy(isolated,tmp_path,monkeypatch):
    store,target=isolated
    home=tmp_path/'image'
    monkeypatch.setattr('lattice.snapshot_capture._try_clone_extent',
                        lambda *_: pytest.fail('pending WAL cannot be omitted'))
    with store._connect() as keeper:
        keeper.execute('PRAGMA wal_autocheckpoint=0')
        store.create_project(ProjectCreate(title='accepted-before-boundary'))
        assert Path(str(store.config.database)+'-wal').stat().st_size>0
        with install.upgrade_quiescence():
            local.capture(install,home,target,writer_guarded=True)
            local.compare(install,home,migrated=False)
        with closing(sqlite3.connect(home/'lattice.sqlite3')) as db:
            assert db.execute("SELECT title FROM projects WHERE title='accepted-before-boundary'").fetchone()
        inode=(home/'lattice.sqlite3').stat().st_ino
        status=json.loads((home/'status.json').read_bytes())
        status['unrelated_observation']='changed'
        (home/'status.json').write_text(json.dumps(status))
        local.capture(install,home,target)
        assert (home/'lattice.sqlite3').stat().st_ino==inode


def test_rollback_integrity_reports_real_sql_progress_before_sealing(isolated, tmp_path, monkeypatch):
    store, target = isolated
    home = tmp_path / 'image-progress'
    monkeypatch.setattr(local, 'INTEGRITY_REPORT_SECONDS', 0)
    records = []
    publish_status = local.status

    def observe(i, path, phase, **fields):
        publish_status(i, path, phase, **fields)
        if phase in ('checking-local-image-integrity', 'sealing-local-image'):
            assert not (path / 'snapshot.json').exists()
            records.append(json.loads((path / 'status.json').read_bytes()))

    monkeypatch.setattr(local, 'status', observe)
    with install.upgrade_quiescence():
        local.capture(install, home, target)
    running = [record['sqlite_integrity'] for record in records
               if record['phase'] == 'checking-local-image-integrity']
    assert len(running) > 1 and running[0]['progress_callbacks'] == 0
    assert running[-1]['progress_callbacks'] > 0
    assert all(entry['candidate_bytes'] > 0 and entry['state'] == 'running' for entry in running)
    checked = records[-1]['sqlite_integrity']
    assert checked['state'] == 'checked'
    assert checked['progress_callbacks'] == running[-1]['progress_callbacks']
    assert json.loads((home / 'snapshot.json').read_bytes())['image_sha256'] == install.exact_sha256(
        home / 'lattice.sqlite3')


@pytest.mark.skipif(sys.platform != 'darwin', reason='APFS clone capture')
@pytest.mark.parametrize('transport', ['clone', 'unsupported', 'changed'])
def test_quiet_capture_seals_or_refuses_before_publication(isolated, tmp_path, monkeypatch, transport):
    from lattice import snapshot_capture

    store, target = isolated
    database = store.config.database
    home = tmp_path/'quiet-image'
    attempted = []
    native_clone = snapshot_capture._try_clone_extent

    def clone(fd, candidate):
        attempted.append(os.fstat(fd).st_ino)
        if transport == 'unsupported':
            return False
        if not native_clone(fd, candidate):
            pytest.skip('test volume cannot clone')
        if transport == 'changed':
            before = database.stat()
            os.utime(database, ns=(before.st_atime_ns, before.st_mtime_ns + 1_000_000))
        return True

    monkeypatch.setattr(snapshot_capture, '_try_clone_extent', clone)
    with closing(sqlite3.connect(database, isolation_level=None)) as keeper:
        assert keeper.execute('PRAGMA journal_mode=WAL').fetchone()==('wal',)
        store.create_project(ProjectCreate(title='quiet-accepted-commit'))
        assert keeper.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()==(0,0,0)
        with install.upgrade_quiescence():
            if transport == 'changed':
                with pytest.raises(OSError, match='clone source changed during capture'):
                    local.capture(install, home, target, writer_guarded=True)
            else:
                local.capture(install, home, target, writer_guarded=True)
                local.compare(install, home, migrated=False)

    assert attempted == [database.stat().st_ino]
    if transport == 'changed':
        assert not (home/'snapshot.json').exists()
        assert not (home/'capture-ready.json').exists()
        assert not (home/'lattice.sqlite3').exists()
        return
    status = json.loads((home/'status.json').read_bytes())
    assert status['capture_method'] == ('filesystem-clone' if transport == 'clone' else 'sqlite-backup')
    image = home/'lattice.sqlite3'
    assert not image.samefile(database)
    with closing(sqlite3.connect(image.as_uri()+'?mode=ro&immutable=1', uri=True)) as sealed:
        assert sealed.execute('PRAGMA journal_mode').fetchone()==('delete',)
        assert sealed.execute("SELECT title FROM projects WHERE title='quiet-accepted-commit'").fetchone()
    assert not Path(str(image)+'-wal').exists()


def execute(target):
    return install.perform_upgrade(target,rollback_snapshot=None,
        verify_candidate=install.default_candidate_verification,before_cutover=lambda:None)


def test_ordinary_entry_routes_restricted_without_full_backup_or_fresh_rehearsal(isolated,monkeypatch):
    store,target=isolated
    _prior,actions=publication_seams(monkeypatch,target,loaded=False)
    monkeypatch.setattr(install,'backup_before_upgrade',lambda:pytest.fail('full-tree backup must not run'))
    monkeypatch.setattr(install,'qualify_candidate_migration',lambda *_:pytest.fail('fresh fulltree rehearsal must not run'))
    assert local.selected(install)
    old=rows(store)
    execute(target)
    new=rows(store)
    assert new['external_operations']==old['external_operations']
    assert new['schema_migrations'][-1][0]==17
    assert any(action[0]=='start' for action in actions)
    assert not install.maintenance_record_path().exists()

    home=next((store.config.data_root/'acceptance/local-upgrades').iterdir())
    assert json.loads((home/'status.json').read_bytes())['phase']=='published'
    assert LatticeStore(store.config).open_validation['mode']=='history-validated'


def test_late_candidate_startup_completes_the_original_upgrade(isolated, monkeypatch, capsys):
    from lattice.client import LatticeClientError

    store, target = isolated
    _prior, actions = publication_seams(monkeypatch, target)
    client = Endpoint(store, target)
    monkeypatch.setattr(install, 'installer_maintenance_client', lambda: client)
    # The controlled interruption is after a successful migration outcome.
    # Preserve the real image, manifest, lease, row comparison and admission
    # release while keeping this test independent of allowed schema versions.
    migrate = []
    make_permit = local.Permit

    def verified_migration(*args, **kwargs):
        permit = make_permit(*args, **kwargs)

        def verify_outcome():
            permit.verify_lease()
            permit.inputs.verify()
            local.compare(install, permit.home, migrated=False)

        permit.verify_outcome = verify_outcome
        return permit

    def migrate_once(selected, snapshot, *, migration_permit):
        assert install.read_maintenance_record()['phase'] == 'migrating'
        assert migration_permit.target == selected == target
        assert snapshot == migration_permit.home
        migrate.append(snapshot)

    monkeypatch.setattr(local, 'Permit', verified_migration)
    monkeypatch.setattr(install, 'migrate_database_for_publication', migrate_once)
    wait = install.wait_publication_endpoint
    observed = []

    def delayed_endpoint(selected, version):
        observed.append(selected)
        if len(observed) == 1:
            raise LatticeClientError('planted initial readiness timeout') from ConnectionRefusedError()
        return wait(selected, version)

    monkeypatch.setattr(install, 'wait_publication_endpoint', delayed_endpoint)
    original = rows(store)['external_operations']
    execute(target)

    assert len(migrate) == 1
    assert [step for step, _ in actions if step in {'start', 'links', 'restore'}] == ['links', 'start']
    assert len(observed) >= 2 and set(observed) == {target}
    assert [request['action'] for request in client.requests] == ['drain', 'freeze', 'release']
    assert client.maintenance_status()['phase'] == 'serving'
    assert rows(store)['external_operations'] == original
    assert not install.maintenance_record_path().exists()
    home, = (store.config.data_root/'acceptance/local-upgrades').iterdir()
    outcome = json.loads((home/'status.json').read_bytes())
    assert outcome['phase'] == 'published' and outcome['remaining'] == []
    assert outcome['publication_recovery']['initial_error'] == 'LatticeClientError: planted initial readiness timeout'
    assert 'planted initial readiness timeout' in capsys.readouterr().err


@pytest.mark.parametrize('candidate_work',[False,True])
def test_startup_failure_restores_exact_image_only_without_candidate_work(isolated,monkeypatch,candidate_work):
    store,target=isolated
    prior,actions=publication_seams(monkeypatch,target,loaded=False)
    def start(_target, **_settings):
        if candidate_work:
            LatticeStore(store.config).create_project(ProjectCreate(title='candidate-accepted'))
        raise RuntimeError('planted startup failure')
    monkeypatch.setattr(install,'install_launchd',start)
    def unhealthy(*_args,**_kwargs):
        raise RuntimeError('planted startup failure')
    monkeypatch.setattr(install,'verify_live_service',unhealthy)
    with pytest.raises(BaseException,match='planted startup failure|restricted upgrade and recovery failed'):
        execute(target)
    home=next((store.config.data_root/'acceptance/local-upgrades').iterdir())
    if candidate_work:
        with closing(sqlite3.connect(store.config.database)) as db:
            assert db.execute("SELECT title FROM projects WHERE title='candidate-accepted'").fetchone()
            assert db.execute('SELECT max(version) FROM schema_migrations').fetchone()[0]==17
        assert install.read_maintenance_record()['phase']=='launching'
        assert not (home/'restore.json').exists()
    else:
        assert install.exact_sha256(store.config.database)==json.loads((home/'snapshot.json').read_bytes())['image_sha256']
        assert not install.maintenance_record_path().exists()
        assert json.loads((home/'restore.json').read_bytes())['phase']=='complete'


def test_image_corruption_refuses_before_restore(isolated,tmp_path):
    store,target=isolated
    home=tmp_path/'image'
    with install.upgrade_quiescence():
        local.capture(install,home,target)
    original=store.config.database.read_bytes()
    with (home/'lattice.sqlite3').open('ab') as out:
        out.write(b'corrupt')
    with pytest.raises(install.MaintenanceRecoveryRefused,match='binding differs'):
        local.restore(install,home)
    assert store.config.database.read_bytes()==original


def test_late_commit_at_child_handover_refuses_and_restores_original_boundary(isolated,monkeypatch):
    store,target=isolated
    _prior,actions=publication_seams(monkeypatch,target,loaded=False)
    original=install.PublicationPermit.authorize
    def late(self,request,**kwargs):
        # Child owns BEGIN IMMEDIATE here; an outside writer must fail loudly.
        with closing(sqlite3.connect(store.config.database,timeout=0)) as db:
            with pytest.raises(sqlite3.OperationalError,match='locked'):
                db.execute('BEGIN IMMEDIATE')
        self.identity.version=-1
        return original(self,request,**kwargs)
    monkeypatch.setattr(install.PublicationPermit,'authorize',late)
    with pytest.raises(BaseException,match='database changed|restricted upgrade and recovery failed'):
        execute(target)
    assert not any(action[0]=='start' for action in actions)


def test_unknown_schema_keeps_general_route(isolated):
    store,_target=isolated
    with store._connect() as db:
        db.execute('CREATE INDEX unsupported ON projects(title)')
        db.commit()
    assert not local.selected(install)


def test_parent_death_after_completed_copy_resumes_same_image(isolated,monkeypatch):
    store,target=isolated
    prior,actions=publication_seams(monkeypatch,target,loaded=False)
    code='''
import os,signal,sys
from pathlib import Path
from ops import install
from ops import installer_local_rollback as local
install.DEFAULT_DATA_ROOT=Path(sys.argv[1])
import runpy
runpy.run_path(str(install.SOURCE_ROOT/'tests/installer_publication_fixture.py'))['bind_publication_paths'](install,install.DEFAULT_DATA_ROOT.parent/'publication')
target=Path(sys.argv[2]);home=Path(sys.argv[3])
prior=install.PublicationState(None,None,None,None,None,False,False)
with install.maintenance_lock(), install.upgrade_quiescence():
    local.capture(install,home,target)
    install.write_maintenance_record(phase='local-preparing',prior=prior,snapshot=home,target=target,target_version='0.3.1',extra=dict(local_rollback=str(home)))
    os.kill(os.getpid(),signal.SIGKILL)
'''
    home=store.config.data_root/'acceptance/local-upgrades/death'
    result=subprocess.run([sys.executable,'-B','-c',code,str(store.config.data_root),str(target),str(home)],capture_output=True,cwd=install.SOURCE_ROOT)
    assert result.returncode==-signal.SIGKILL,result.stderr
    # Rebind publication stub to the exact child-retained prior.
    retained=install.read_maintenance_record()
    actual_prior=install.decode_publication_state(retained['prior'])
    monkeypatch.setattr(install,'capture_publication_state',lambda:actual_prior)
    inode=(home/'lattice.sqlite3').stat().st_ino
    with install.maintenance_lock():
        assert install.recover_maintenance()
        execute(target)
    assert (home/'lattice.sqlite3').stat().st_ino==inode
    assert json.loads((home/'status.json').read_bytes())['phase']=='published'


@pytest.mark.parametrize('boundary',['sidecar','main','installed'])
def test_restore_resumes_after_real_parent_death_without_overwriting_archive(isolated,tmp_path,boundary):
    store,target=isolated
    home=tmp_path/'image'
    with install.upgrade_quiescence():
        local.capture(install,home,target)
    store.create_project(ProjectCreate(title='failed-candidate-state'))
    code='''
import os,signal,sys
from pathlib import Path
from ops import install
from ops import installer_local_rollback as local
install.DEFAULT_DATA_ROOT=Path(sys.argv[1]);home=Path(sys.argv[2]);boundary=sys.argv[3]
import runpy
runpy.run_path(str(install.SOURCE_ROOT/'tests/installer_publication_fixture.py'))['bind_publication_paths'](install,install.DEFAULT_DATA_ROOT.parent/'publication')
replace=os.replace
def kill(source,destination):
    replace(source,destination)
    source,destination=Path(source),Path(destination)
    if (boundary=='sidecar' and source.name=='lattice.sqlite3-wal' or
        boundary=='main' and source==install.DEFAULT_DATA_ROOT/'lattice.sqlite3' or
        boundary=='installed' and destination==install.DEFAULT_DATA_ROOT/'lattice.sqlite3'):
        os.kill(os.getpid(),signal.SIGKILL)
os.replace=kill
with install.candidate_writer_exclusion():
    local.restore(install,home)
'''
    # WAL exists while this keeper is open; no live service owns these fixtures.
    with store._connect() as keeper:
        keeper.execute('PRAGMA wal_autocheckpoint=0')
        keeper.execute('BEGIN');keeper.execute('SELECT 1 FROM projects')
        result=subprocess.run([sys.executable,'-B','-c',code,str(store.config.data_root),str(home),boundary],capture_output=True,cwd=install.SOURCE_ROOT)
        assert result.returncode==-signal.SIGKILL,result.stderr
    state=json.loads((home/'restore.json').read_bytes())
    archive=Path(state['archive'])
    before={p.name:install.exact_sha256(p) for p in archive.iterdir()}
    with install.candidate_writer_exclusion():
        local.restore(install,home)
    assert all(install.exact_sha256(archive/name)==digest for name,digest in before.items())
    assert install.exact_sha256(store.config.database)==json.loads((home/'snapshot.json').read_bytes())['image_sha256']


def test_invalid_scheduled_configuration_never_stops_or_publishes(isolated,monkeypatch,tmp_path):
    store,target=isolated
    _prior,actions=publication_seams(monkeypatch,target,loaded=False)
    scheduled=json.loads((target/'scheduled-backup.json').read_bytes())
    (target/'scheduled-backup.json').chmod(0o600)
    (target/'scheduled-backup.json').write_text('{}')
    with pytest.raises((OSError,ValueError,RuntimeError,KeyError)):
        execute(target)
    assert actions==[]


def test_real_late_accepted_commit_survives_refused_handshake(isolated,monkeypatch):
    store,target=isolated
    _prior,actions=publication_seams(monkeypatch,target,loaded=False)
    original=install.PublicationPermit._run
    def late(self,descriptor,**kwargs):
        store.create_project(ProjectCreate(title='late-accepted-old-runtime'))
        return original(self,descriptor,**kwargs)
    monkeypatch.setattr(install.PublicationPermit,'_run',late)
    with pytest.raises(BaseException,match='database changed|restricted upgrade and recovery failed'):
        execute(target)
    with closing(sqlite3.connect(store.config.database)) as db:
        assert db.execute("SELECT title FROM projects WHERE title='late-accepted-old-runtime'").fetchone()
        assert db.execute('SELECT max(version) FROM schema_migrations').fetchone()[0]==16
    assert not any(action[0]=='start' for action in actions)


@pytest.mark.parametrize('corruption',['history','view'])
def test_current_corruption_never_publishes(isolated,monkeypatch,corruption):
    store,target=isolated
    _prior,actions=publication_seams(monkeypatch,target,loaded=False)
    with store._connect() as db:
        if corruption=='history':
            sql=db.execute("SELECT sql FROM sqlite_schema WHERE name='events_no_update'").fetchone()[0]
            db.execute('DROP TRIGGER events_no_update')
            db.execute("UPDATE events SET occurred_at='damaged' WHERE seq=1")
            db.execute(sql)
        else:
            db.create_function('lattice_replaying',0,lambda:1)
            db.execute("UPDATE projects SET title='untracked'")
        db.commit()
    with pytest.raises((OSError,RuntimeError),match='integrity|diverge'):
        execute(target)
    assert actions==[]


def test_alive_migration_child_excludes_recovery(isolated,tmp_path,monkeypatch):
    store,_target=isolated
    ready=tmp_path/'ready'
    code='''
import fcntl,os,sys,time
from pathlib import Path
fd=os.open(sys.argv[1],os.O_RDWR|os.O_CREAT,0o600)
fcntl.flock(fd,fcntl.LOCK_SH)
Path(sys.argv[2]).write_text('ready')
sys.stdin.read(1)
'''
    child=subprocess.Popen([sys.executable,'-B','-c',code,str(store.config.data_root/install.MAINTENANCE_WRITER_LOCK),str(ready)],stdin=subprocess.PIPE)
    import time
    deadline=time.monotonic()+5
    while not ready.exists() and time.monotonic()<deadline:
        time.sleep(0.01)
    try:
        assert ready.exists()
        monkeypatch.setattr(install,'MAINTENANCE_WRITER_WAIT_SECONDS',0)
        with pytest.raises(RuntimeError,match='candidate migration process still holds'):
            with install.candidate_writer_exclusion():
                pytest.fail('live child lost exclusion')
    finally:
        child.communicate(b'x',timeout=5)
    with install.candidate_writer_exclusion():
        pass


@pytest.mark.parametrize('fault',['missing-migration','alter-original','sequence'])
def test_independent_outcome_refuses_broken_child_result(isolated,monkeypatch,fault):
    store,target=isolated
    _prior,actions=publication_seams(monkeypatch,target,loaded=False)
    original=install.PublicationPermit._run
    def broken(self,descriptor,**kwargs):
        if fault=='missing-migration':
            return
        original(self,descriptor,**kwargs)
        with store._connect(set_journal_mode=False) as db:
            db.create_function('lattice_replaying',0,lambda:1)
            db.execute("UPDATE sqlite_sequence SET seq=seq+100 WHERE name='events'" if fault=='sequence' else
                "UPDATE external_operations SET actor='changed-by-bad-child'")
            db.commit()
    monkeypatch.setattr(install.PublicationPermit,'_run',broken)
    expected={'missing-migration':'schema differs','alter-original':'changed original rows: external_operations',
        'sequence':'sequence state differs'}[fault]
    with pytest.raises(install.RollbackSnapshotStale,match=expected):
        execute(target)
    assert not any(action[0]=='start' for action in actions)


def test_resume_binding_drift_refuses_without_second_copy(isolated,monkeypatch):
    store,target=isolated
    _prior,actions=publication_seams(monkeypatch,target,loaded=False)
    original=local.compare
    def refuse(*args,**kwargs):
        raise RuntimeError('planted interruption after durable copy')
    monkeypatch.setattr(local,'compare',refuse)
    with pytest.raises(RuntimeError,match='planted interruption'):
        execute(target)
    record=install.read_maintenance_record()
    assert record['phase']=='local-preparing'
    home=Path(record['local_rollback'])
    inode=(home/'lattice.sqlite3').stat().st_ino
    binding=json.loads((home/'binding.json').read_bytes())
    binding['candidate']='0'*64
    (home/'binding.json').write_text(json.dumps(binding))
    monkeypatch.setattr(local,'compare',original)
    with pytest.raises(install.MaintenanceRecoveryRefused,match='exact inputs changed'):
        execute(target)
    assert (home/'lattice.sqlite3').stat().st_ino==inode
    assert actions==[]


@pytest.mark.parametrize('phase', ['local-preparing', 'migrating'])
def test_retained_local_record_cannot_fall_through_to_general_route(isolated, monkeypatch, tmp_path, phase):
    store, target = isolated
    prior, actions = publication_seams(monkeypatch, target, loaded=False)
    home = tmp_path/'retained'
    home.mkdir()
    install.write_maintenance_record(phase=phase, prior=prior, snapshot=home, target=target,
        target_version='0.3.1', extra={'local_rollback': str(home)})
    if phase == 'local-preparing':
        with store._connect() as db:
            db.execute('CREATE INDEX changed_predecessor ON projects(title)')
    before = install.maintenance_record_path().read_bytes()
    monkeypatch.setattr(install, 'backup_before_upgrade', lambda: pytest.fail('retained local record entered general route'))
    with pytest.raises(install.MaintenanceRecoveryRefused, match='retained local'):
        execute(target)
    assert install.maintenance_record_path().read_bytes() == before
    assert actions == []


def test_completed_image_cannot_be_rebound_to_another_candidate(isolated, tmp_path):
    store, target = isolated
    home = tmp_path/'image'
    with install.upgrade_quiescence():
        local.capture(install, home, target)
    manifest = target/'runtime.json'
    manifest.write_bytes(manifest.read_bytes()+b' ')
    with pytest.raises(install.MaintenanceRecoveryRefused, match='candidate differs'):
        local.capture(install, home, target)


def test_retained_held_admission_can_resume_without_another_drain(isolated, monkeypatch):
    store, target = isolated
    _prior, actions = publication_seams(monkeypatch, target, loaded=False)
    from test_installer_publication import Endpoint
    client = Endpoint(store, target)
    monkeypatch.setattr(install, 'prepare_upgrade_admission', lambda target, prior:
        install.AdmissionHandover.prepare(client, prior=prior, snapshot=None, target=target))
    monkeypatch.setattr(install, 'installer_maintenance_client', lambda: client)
    compare = local.compare
    def interrupted(*args, **kwargs):
        raise RuntimeError('stop after copy under held admission')
    monkeypatch.setattr(local, 'compare', interrupted)
    with pytest.raises(RuntimeError, match='stop after copy'):
        execute(target)
    assert install.read_maintenance_record()['phase'] == 'local-preparing'
    assert client.maintenance_status()['phase'] == 'frozen'
    request_count = len(client.requests)
    monkeypatch.setattr(local, 'compare', compare)
    # Candidate endpoint dispatch is unnecessary to this resumption assertion.
    def released(_target, _version):
        record = install.read_maintenance_record()
        install.AdmissionHandover(client, record, _publication=True).transition('release')
    monkeypatch.setattr(install, 'release_publication_admission', released)
    execute(target)
    assert [r['action'] for r in client.requests[request_count:]] == ['release']
    assert client.maintenance_status()['phase'] == 'serving'
    assert not install.maintenance_record_path().exists()


def test_main_prepares_release_before_local_quiet_boundary(isolated, monkeypatch):
    store, target = isolated
    _prior, actions = publication_seams(monkeypatch, target, loaded=False)
    chronology = []
    def source():
        assert not actions
        store.create_project(ProjectCreate(title='accepted-during-release-check'))
        chronology.append('source')
        return 'fixed-revision'
    def build(revision):
        assert revision == 'fixed-revision' and chronology == ['source']
        chronology.append('build')
        return target
    monkeypatch.setattr(sys, 'argv', ['install.py'])
    monkeypatch.setattr(install, 'selected_scheduled_sources', lambda *args: None)
    monkeypatch.setattr(install, 'verify_source', source)
    monkeypatch.setattr(install, 'git_revision', lambda *args: 'fixed-revision')
    monkeypatch.setattr(install, 'install_runtime', build)
    monkeypatch.setattr(install, 'migrate_legacy_data', lambda *args: None)
    capture = local.capture
    def observe(i, home, candidate, *, writer_guarded=False):
        assert chronology == ['source', 'build'] and not actions
        assert writer_guarded
        chronology.append('quiet-copy')
        return capture(i, home, candidate, writer_guarded=writer_guarded)
    monkeypatch.setattr(local, 'capture', observe)
    install.main()
    assert chronology == ['source', 'build', 'quiet-copy']
    restarted = LatticeStore(store.config)
    restarted.create_project(ProjectCreate(title='accepted-after-publication'))
    with restarted._connect() as db:
        assert {r[0] for r in db.execute("SELECT title FROM projects WHERE title LIKE 'accepted-%'")} == {
            'accepted-during-release-check', 'accepted-after-publication'}


@pytest.mark.parametrize('stage', ['committed', 'launching', 'admitted'])
def test_actual_installer_parent_death_recovers_or_preserves_candidate_work(isolated, monkeypatch, tmp_path, stage):
    store, target = isolated
    prior, actions = publication_seams(monkeypatch, target, loaded=False)
    code = '''
import os,signal,sys
from pathlib import Path
from lattice import LatticeStore,LatticeConfig
from lattice.contracts import ProjectCreate
from ops import install
from ops import installer_local_rollback as local
root,target,stage=Path(sys.argv[1]),Path(sys.argv[2]),sys.argv[3]
install.DEFAULT_DATA_ROOT=root
import runpy
runpy.run_path(str(install.SOURCE_ROOT/'tests/installer_publication_fixture.py'))['bind_publication_paths'](install,install.DEFAULT_DATA_ROOT.parent/'publication')
install.AXISVI_ROOT=root/'axis'
install.installed_runtime_version=lambda _:'0.3.1'
prior=install.PublicationState(None,None,install.FileState(b'exact prior shim',0o700),None,None,False,False)
install.capture_publication_state=lambda:prior
install.unload_job=lambda _:None
install.install_links=lambda _:None
compare=local.compare
def observe(*args,**kwargs):
    if kwargs['migrated'] and stage=='committed':
        os.kill(os.getpid(),signal.SIGKILL)
    return compare(*args,**kwargs)
local.compare=observe
def start(_, **_settings):
    if stage=='admitted':
        LatticeStore(LatticeConfig(data_root=root,axisvi_root=None)).create_project(ProjectCreate(title='candidate-after-parent-loss'))
    os.kill(os.getpid(),signal.SIGKILL)
install.install_launchd=start
with install.maintenance_lock():
    install.perform_upgrade(target,rollback_snapshot=None,verify_candidate=install.default_candidate_verification,before_cutover=lambda:None)
'''
    result = subprocess.run([sys.executable, '-B', '-c', code, str(store.config.data_root), str(target), stage],
        cwd=install.SOURCE_ROOT, capture_output=True, timeout=45)
    (tmp_path/'parent.log').write_bytes(result.stdout+result.stderr)
    assert result.returncode == -signal.SIGKILL, result.stderr
    record = install.read_maintenance_record()
    assert record['phase'] == ('migrating' if stage == 'committed' else 'launching')
    home = Path(record['local_rollback'])
    command = (home/'canonical-command.json').read_bytes()
    def unhealthy(*args, **kwargs):
        raise RuntimeError('candidate unavailable after parent death')
    monkeypatch.setattr(install, 'verify_live_service', unhealthy)
    with install.maintenance_lock():
        if stage == 'admitted':
            with pytest.raises(install.MaintenanceRecoveryRefused, match='admitted work'):
                install.recover_maintenance()
            with closing(sqlite3.connect(store.config.database)) as db:
                assert db.execute("SELECT title FROM projects WHERE title='candidate-after-parent-loss'").fetchone()
                assert db.execute('SELECT max(version) FROM schema_migrations').fetchone()[0] == 17
            assert not (home/'restore.json').exists()
        else:
            assert install.recover_maintenance()
            assert install.exact_sha256(store.config.database) == json.loads((home/'snapshot.json').read_bytes())['image_sha256']
            assert not install.maintenance_record_path().exists()
    assert (home/'canonical-command.json').read_bytes() == command


def test_uncertain_migration_is_never_dispatched_twice(isolated, monkeypatch, tmp_path):
    from types import SimpleNamespace
    store, target = isolated
    home = tmp_path/'uncertain'
    home.mkdir()
    (home/'canonical-command.json').write_bytes(b'prior dispatch')
    permit = object.__new__(install.PublicationPermit)
    permit.home = home
    permit.limits = SimpleNamespace(seconds=10)
    monkeypatch.setattr(subprocess, 'Popen', lambda *a, **k: pytest.fail('duplicate uncertain migration'))
    with pytest.raises(install.MaintenanceRecoveryRefused, match='already dispatched'):
        permit._run(0, restricted=True)
    assert (home/'canonical-command.json').read_bytes() == b'prior dispatch'



def test_recover_only_reports_retained_preparation_without_claiming_completion(isolated, monkeypatch, tmp_path, capsys):
    store, target = isolated
    prior, actions = publication_seams(monkeypatch, target, loaded=False)
    home = tmp_path/'preparation'
    install.write_maintenance_record(phase='local-preparing', prior=prior, snapshot=home, target=target,
        target_version='0.3.1', extra={'local_rollback':str(home)})
    original = install.maintenance_record_path().read_bytes()
    monkeypatch.setattr(sys, 'argv', ['install.py','--recover'])
    install.main()
    assert 'preparation retained' in capsys.readouterr().out
    assert install.maintenance_record_path().read_bytes() == original
    assert actions == []


@pytest.mark.parametrize('boundary', ['sidecar', 'main', 'installed'])
def test_maintenance_recovery_resumes_interrupted_local_restore(isolated, monkeypatch, tmp_path, boundary):
    store, target = isolated
    prior, actions = publication_seams(monkeypatch, target, loaded=False)
    home = tmp_path/'image'
    with install.upgrade_quiescence():
        local.capture(install, home, target)
    store.create_project(ProjectCreate(title='failed-candidate'))
    code = """
import os,signal,sys
from pathlib import Path
from ops import install
from ops import installer_local_rollback as local
root,home,target=map(Path,sys.argv[1:4]);boundary=sys.argv[4]
install.DEFAULT_DATA_ROOT=root
import runpy
runpy.run_path(str(install.SOURCE_ROOT/'tests/installer_publication_fixture.py'))['bind_publication_paths'](install,install.DEFAULT_DATA_ROOT.parent/'publication')
prior=install.PublicationState(None,None,install.FileState(b'exact prior shim',0o700),None,None,False,False)
install.write_maintenance_record(phase='restoring',prior=prior,snapshot=home,target=target,target_version='0.3.1',extra={'local_rollback':str(home)})
replace=os.replace
def kill(source,destination):
    replace(source,destination)
    source,destination=Path(source),Path(destination)
    if (boundary=='sidecar' and source.name=='lattice.sqlite3-wal' or
        boundary=='main' and source==root/'lattice.sqlite3' or
        boundary=='installed' and destination==root/'lattice.sqlite3'):
        os.kill(os.getpid(),signal.SIGKILL)
os.replace=kill
with install.maintenance_lock(),install.candidate_writer_exclusion():
    local.restore(install,home)
"""
    with store._connect() as keeper:
        keeper.execute('PRAGMA wal_autocheckpoint=0')
        keeper.execute('BEGIN');keeper.execute('SELECT 1 FROM projects')
        result = subprocess.run([sys.executable,'-B','-c',code,str(store.config.data_root),str(home),str(target),boundary],
            capture_output=True,cwd=install.SOURCE_ROOT,timeout=30)
        assert result.returncode == -signal.SIGKILL, result.stderr
    archive = Path(json.loads((home/'restore.json').read_bytes())['archive'])
    original = {p.name:install.exact_sha256(p) for p in archive.iterdir()}
    with install.maintenance_lock():
        assert install.recover_maintenance()
    assert install.exact_sha256(store.config.database) == json.loads((home/'snapshot.json').read_bytes())['image_sha256']
    assert all(install.exact_sha256(archive/name)==digest for name,digest in original.items())
    assert not install.maintenance_record_path().exists()


# Fresh operators share only fixture paths and durable installer records. OS job
# publication is substituted; capture, permits, migration and recovery are real.
COPY_RECOVERY_WORKER = r'''
import json,os,signal,sys
from pathlib import Path
from ops import install
from ops import installer_local_rollback as local
root,target,mode=Path(sys.argv[1]),Path(sys.argv[2]),sys.argv[3]
install.DEFAULT_DATA_ROOT=root
import runpy
runpy.run_path(str(install.SOURCE_ROOT/'tests/installer_publication_fixture.py'))['bind_publication_paths'](install,install.DEFAULT_DATA_ROOT.parent/'publication')
install.AXISVI_ROOT=root.parent/'axis'
install.installed_runtime_version=lambda _:'0.3.1'
prior=install.PublicationState(None,None,install.FileState(b'exact prior shim',0o700),None,None,False,False)
install.capture_publication_state=lambda:prior
install.unload_job=lambda _:None
install.install_links=lambda _:None
install.restore_publication_state=lambda _:None
def unavailable(*args,**kwargs):
    raise RuntimeError('planted startup failure')
install.verify_live_service=unavailable if mode.startswith('restore-') or mode=='recover' else lambda *a,**k:None
install.install_launchd=unavailable if mode.startswith('restore-') else lambda _,**_settings:None
run=install.PublicationPermit._run
def dispatch(self,*args,**kwargs):
    if mode=='recover':
        raise AssertionError('recovery redispatched migration')
    with (root/'dispatches.jsonl').open('a') as out:
        out.write(json.dumps({'home':str(self.home)})+'\n')
    return run(self,*args,**kwargs)
install.PublicationPermit._run=dispatch
def die():
    os.kill(os.getpid(),signal.SIGKILL)
if mode=='restore-interrupt':
    # Substitute only the transport with an interrupted finite copy. Recovery
    # must preserve this real partial inode, whether normal transport clones
    # atomically or streams. Keep production staging and archive moves intact.
    from lattice import snapshot_capture
    copy=snapshot_capture.copy_extent
    def interrupt(source,destination,expected,check,**options):
        if 'restore' not in str(destination.name):
            return copy(source,destination,expected,check,**options)
        record=install.read_maintenance_record()
        home=Path(record['local_rollback'])
        archive=Path(json.loads((home/'restore.json').read_bytes())['archive'])
        (archive/'retained-evidence').write_bytes(b'never replace existing archive evidence')
        oracle={p.name:install.exact_sha256(p) for p in root.glob('lattice.sqlite3*')}
        (home/'copy-boundary-oracle.json').write_text(json.dumps(oracle))
        with source.open('rb') as incoming,destination.open('xb') as output:
            chunk=incoming.read(65536)
            assert len(chunk)==65536
            output.write(chunk);output.flush();os.fsync(output.fileno())
        die()
    snapshot_capture.copy_extent=interrupt
if mode=='capture-mid-copy':
    # Exercise a partial write by forcing the ordinary non-cloning fallback.
    local._clone_quiet_database=lambda *_:False
    # Observe the real Backup API batch boundary. Status is sampled for
    # operators and may legitimately coalesce all intermediate updates.
    import sqlite3
    connect=sqlite3.connect
    class InterruptedConnection(sqlite3.Connection):
        def backup(self,destination,**options):
            progress=options.get('progress')
            def interrupt(code,remaining,total):
                if progress is not None:
                    progress(code,remaining,total)
                if 768<=total-remaining<total:
                    die()
            return super().backup(destination,**dict(options,progress=interrupt))
    def interrupted_connect(*args,**kwargs):
        return connect(*args,**dict(kwargs,factory=InterruptedConnection))
    sqlite3.connect=interrupted_connect
if mode in ('capture-ready','restore-ready'):
    write=install.write_atomic
    def interrupt(path,*args,**kwargs):
        write(path,*args,**kwargs)
        if Path(path).name==mode+'.json':
            die()
    install.write_atomic=interrupt
if mode in ('capture-published','restore-published'):
    link=os.link
    def interrupt(source,destination,*args,**kwargs):
        link(source,destination,*args,**kwargs)
        if Path(destination).name==('restore.sqlite3' if mode.startswith('restore-') else 'lattice.sqlite3'):
            die()
    os.link=interrupt
if mode=='recover':
    sys.argv=['install.py','--recover']
    install.main()
else:
    with install.maintenance_lock():
        install.recover_maintenance()
        install.perform_upgrade(target,rollback_snapshot=None,verify_candidate=install.default_candidate_verification,before_cutover=lambda:None)
'''


def copy_operator(store, target, mode, tmp_path):
    result = subprocess.run([sys.executable, '-B', '-c', COPY_RECOVERY_WORKER,
        str(store.config.data_root), str(target), mode], cwd=install.SOURCE_ROOT,
        capture_output=True, timeout=60)
    (tmp_path/(mode+'.stdout')).write_bytes(result.stdout)
    (tmp_path/(mode+'.stderr')).write_bytes(result.stderr)
    return result


@pytest.mark.parametrize('boundary', ['interrupt','ready','published'])
def test_mid_restore_copy_recovers_in_fresh_ordinary_operator(isolated, tmp_path, boundary):
    store, target = isolated
    store.create_project(ProjectCreate(title='WAL-accepted-before-copy-death'))
    result = copy_operator(store, target, 'restore-'+boundary, tmp_path)
    assert result.returncode == -signal.SIGKILL, result.stderr
    record = install.read_maintenance_record()
    assert record['phase'] == 'restoring'
    home = Path(record['local_rollback'])
    image = (home/'lattice.sqlite3').read_bytes()
    manifest = (home/'snapshot.json').read_bytes()
    command = (home/'canonical-command.json').read_bytes()
    candidates = list((home/'restore-candidates').glob('*/restore.sqlite3'))
    if not candidates:  # The review74 baseline writes the partial at final path.
        candidates = [home/'restore.sqlite3']
    assert len(candidates) == 1
    partial = candidates[0].read_bytes()
    if boundary == 'interrupt':
        assert len(partial) == 65536 < len(image)
    else:
        assert partial == image
    inode = candidates[0].stat().st_ino
    archive = Path(json.loads((home/'restore.json').read_bytes())['archive'])
    retained = {p.name:p.read_bytes() for p in archive.iterdir()}
    oracle = (json.loads((home/'copy-boundary-oracle.json').read_bytes()) if boundary == 'interrupt'
        else {p.name:install.exact_sha256(p) for p in store.config.data_root.glob('lattice.sqlite3*')})
    result = copy_operator(store, target, 'recover', tmp_path)
    assert result.returncode == 0, result.stderr
    assert store.config.database.read_bytes() == image
    assert (home/'lattice.sqlite3').read_bytes() == image
    assert (home/'snapshot.json').read_bytes() == manifest
    assert (home/'canonical-command.json').read_bytes() == command
    assert candidates[0].read_bytes() == partial
    assert len(list((home/'restore-candidates').iterdir())) == (2 if boundary == 'interrupt' else 1)
    if boundary != 'interrupt':
        assert store.config.database.stat().st_ino == inode
    assert all((archive/name).read_bytes() == content for name,content in retained.items())
    assert all(install.exact_sha256(archive/name) == digest for name,digest in oracle.items())
    assert len((store.config.data_root/'dispatches.jsonl').read_text().splitlines()) == 1
    assert not install.maintenance_record_path().exists()
    with closing(sqlite3.connect(store.config.database)) as db:
        assert db.execute("SELECT title FROM projects WHERE title='WAL-accepted-before-copy-death'").fetchone()
        assert db.execute('SELECT max(version) FROM schema_migrations').fetchone()[0] == 16


@pytest.mark.parametrize('boundary', ['mid-copy', 'ready', 'published'])
def test_interrupted_capture_resumes_unfinished_unit_in_fresh_operator(isolated, tmp_path, boundary):
    store, target = isolated
    # More than three Backup API page batches, including on-disk partial pages.
    for index in range(180 if boundary == 'mid-copy' else 1):
        store.create_project(ProjectCreate(title='capture-payload-'+str(index), purpose='x'*20000))
    result = copy_operator(store, target, 'capture-'+boundary, tmp_path)
    assert result.returncode == -signal.SIGKILL, result.stderr
    record = install.read_maintenance_record()
    assert record['phase'] == 'local-preparing'
    home = Path(record['local_rollback'])
    assert not (home/'snapshot.json').exists()
    assert not (home/'canonical-command.json').exists()
    candidates = list((home/'capture-candidates').glob('*/lattice.sqlite3'))
    if not candidates:
        candidates = [home/'lattice.sqlite3']
    assert len(candidates) == 1
    retained = candidates[0].read_bytes()
    inode = candidates[0].stat().st_ino
    assert retained
    # Only unfinished copies may be reconstructed. A later accepted old-runtime
    # write is included in that new image; completed copies remain immutable.
    if boundary == 'mid-copy':
        store.create_project(ProjectCreate(title='accepted-after-copy-death'))
    expected = tmp_path/'independent-image.sqlite3'
    with closing(sqlite3.connect(store.config.database)) as source, closing(sqlite3.connect(expected)) as destination:
        source.backup(destination)
        assert destination.execute('PRAGMA journal_mode=DELETE').fetchone()[0] == 'delete'
    result = copy_operator(store, target, 'resume', tmp_path)
    assert result.returncode == 0, result.stderr
    assert candidates[0].read_bytes() == retained
    image = home/'lattice.sqlite3'
    actual = json.loads((home/'snapshot.json').read_bytes())
    assert actual['image_sha256'] == install.exact_sha256(image)
    if json.loads((home/'status.json').read_bytes())['capture_method'] == 'filesystem-clone':
        # The SQLite Backup API can normalize the header. Compare the schema,
        # sequence table and every row independently of that encoding.
        with closing(sqlite3.connect(image)) as captured, closing(sqlite3.connect(expected)) as reference:
            assert list(captured.iterdump()) == list(reference.iterdump())
    else:
        assert image.read_bytes() == expected.read_bytes()
    assert len((store.config.data_root/'dispatches.jsonl').read_text().splitlines()) == 1
    assert not install.maintenance_record_path().exists()
    if boundary != 'mid-copy':
        assert (home/'lattice.sqlite3').stat().st_ino == inode
        assert len(list((home/'capture-candidates').iterdir())) == 1
    else:
        assert len(list((home/'capture-candidates').iterdir())) == 2


@pytest.mark.parametrize('kind', ['capture','restore'])
def test_legacy_uncommitted_copy_is_retained_before_reconstruction(isolated, tmp_path, kind):
    store, target = isolated
    home = tmp_path/'legacy'
    home.mkdir()
    if kind == 'restore':
        with install.upgrade_quiescence():
            local.capture(install, home, target)
    image = home/('lattice.sqlite3' if kind == 'capture' else 'restore.sqlite3')
    image.write_bytes(b'legacy incomplete unit')
    journal = Path(str(image)+'-journal')
    journal.write_bytes(b'legacy incomplete journal')
    if kind == 'capture':
        with install.upgrade_quiescence():
            local.capture(install, home, target)
            local.compare(install, home, migrated=False)
    else:
        expected = (home/'lattice.sqlite3').read_bytes()
        with install.candidate_writer_exclusion():
            local.restore(install, home)
        assert store.config.database.read_bytes() == expected
    retained = [p for p in (home/(kind+'-candidates')).glob('*/'+image.name)
        if p.read_bytes() == b'legacy incomplete unit']
    assert len(retained) == 1
    assert Path(str(retained[0])+'-journal').read_bytes() == b'legacy incomplete journal'
    assert not journal.exists()


@pytest.mark.parametrize('kind', ['capture','restore'])
@pytest.mark.parametrize('fault', ['candidate-corruption','publication-collision'])
def test_ready_copy_refuses_corruption_or_colliding_publication(isolated, tmp_path, monkeypatch, kind, fault):
    store, target = isolated
    home = tmp_path/'ready'
    if kind == 'restore':
        with install.upgrade_quiescence():
            local.capture(install, home, target)
    def operation():
        if kind == 'capture':
            with install.upgrade_quiescence():
                local.capture(install, home, target)
        else:
            with install.candidate_writer_exclusion():
                local.restore(install, home)
    publish = local._publish_image
    def interrupted(*args):
        raise RuntimeError('stop after synchronized ready checkpoint')
    monkeypatch.setattr(local, '_publish_image', interrupted)
    with pytest.raises(RuntimeError, match='synchronized ready'):
        operation()
    ready = json.loads((home/(kind+'-ready.json')).read_bytes())
    candidate = home/ready['candidate']
    published = home/('lattice.sqlite3' if kind == 'capture' else 'restore.sqlite3')
    if fault == 'candidate-corruption':
        candidate.write_bytes(candidate.read_bytes()+b'corruption')
    else:
        published.write_bytes(b'existing publication must survive')
    original = store.config.database.read_bytes()
    retained = candidate.read_bytes()
    collision = published.read_bytes() if published.exists() else None
    monkeypatch.setattr(local, '_publish_image', publish)
    with pytest.raises(install.MaintenanceRecoveryRefused, match='binding differs'):
        operation()
    assert store.config.database.read_bytes() == original
    assert candidate.read_bytes() == retained
    assert (published.read_bytes() if published.exists() else None) == collision
    if kind == 'capture':
        assert not (home/'snapshot.json').exists()
    else:
        archive = Path(json.loads((home/'restore.json').read_bytes())['archive'])
        assert not list(archive.iterdir())
