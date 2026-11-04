"""Same-schema publication: real Store, one-use IPC, raw rows and local recovery."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import shutil
import signal
import subprocess
import sys
import time

import pytest

from lattice import LatticeStore
from lattice.contracts import ProjectCreate
from ops import install
from ops import installer_local_rollback as local
from test_restricted_upgrade import predecessor, open_restricted, rows, schema
from test_migration_permit import candidate
from test_installer_publication import publication_seams, Endpoint
from test_schema_history_upgrade import historical


@pytest.fixture
def current(predecessor, tmp_path):
    return open_restricted(predecessor, tmp_path)


@pytest.fixture
def isolated(current, candidate, monkeypatch, tmp_path):
    return isolate(current, candidate, monkeypatch, tmp_path)


def isolate(current, candidate, monkeypatch, tmp_path):
    shutil.copytree(install.SOURCE_ROOT/'workflow_packs', candidate/'package/workflow_packs')
    monkeypatch.setattr(install, 'DEFAULT_DATA_ROOT', current.config.data_root)
    monkeypatch.setattr(install, 'AXISVI_ROOT', tmp_path/'axis')
    for name in ('CURRENT_LINK', 'PREVIOUS_LINK', 'RUNTIME_ROOT', 'VERSIONS_ROOT', 'SHIM', 'LAUNCH_AGENTS', 'LOG_ROOT'):
        monkeypatch.setattr(install, name, tmp_path/'deployment'/name)
    monkeypatch.setattr(install, 'installed_runtime_version', lambda _: '0.3.1')
    from scheduled_fixture import prepare_schedule
    prepare_schedule(candidate, current.config.data_root, tmp_path/'scheduler')
    return current, candidate


def execute(target):
    return install.perform_upgrade(target, rollback_snapshot=None,
        verify_candidate=install.default_candidate_verification, before_cutover=lambda: None)


def test_current_schema_selects_local(isolated):
    assert local.selected(install), 'supported schema17 must select checked local publication'


def test_ordinary_entry_preserves_latest_work_without_archive_during_hold(isolated, monkeypatch):
    store, target = isolated
    _, actions = publication_seams(monkeypatch, target)
    client = Endpoint(store, target)
    monkeypatch.setattr(install, 'installer_maintenance_client', lambda: client)
    for name in ('backup_before_upgrade', 'qualify_candidate_migration', 'verify_candidate_backup'):
        monkeypatch.setattr(install, name, lambda *a: pytest.fail('archive work reached during local publication'))
    store.create_project(ProjectCreate(title='accepted-after-online-trial'))
    # Include real pending and completed operations from the predecessor fixture.
    before, declarations = rows(store), schema(store)
    saved = {}
    capture = local.capture
    def observe(i, home, target):
        assert client.maintenance_status()['phase'] == 'frozen'
        assert not actions
        saved['home'] = home
        saved['before'] = rows(store)  # Includes owned drain/freeze events.
        return capture(i, home, target)
    monkeypatch.setattr(local, 'capture', observe)
    execute(target)
    after = rows(store)
    for table in before.keys() - {'events', 'append_integrity', 'sqlite_sequence'}:
        assert before[table] == after[table], table
    assert schema(store) == declarations
    home = saved['home']
    assert home.is_relative_to(store.config.data_root/'backups')
    assert json.loads((home/'snapshot.json').read_bytes())['schema_version'] == 17
    assert [x['action'] for x in client.requests] == ['drain', 'freeze', 'release']
    assert client.maintenance_status()['phase'] == 'serving'
    assert any(a[0] == 'start' for a in actions)
    assert not install.maintenance_record_path().exists()
    assert LatticeStore(store.config).open_validation['mode'] == 'history-validated'
    assert len(before['external_operations']) == 2


def test_historical_schema17_ordinary_entry(historical, candidate, monkeypatch, tmp_path):
    current = open_restricted(historical, tmp_path)
    test_ordinary_entry_preserves_latest_work_without_archive_during_hold(
        isolate(current, candidate, monkeypatch, tmp_path), monkeypatch)


@pytest.mark.parametrize('fault', ['history', 'view', 'unknown-object', 'profile-missing', 'profile-drift'])
def test_corruption_or_incompatible_profiles_never_publish(isolated, monkeypatch, fault):
    store, target = isolated
    _, actions = publication_seams(monkeypatch, target, loaded=False)
    if fault.startswith('profile'):
        monkeypatch.setattr(install, 'prepare_upgrade_admission', lambda *a: pytest.fail('invalid state reached hold'))
    monkeypatch.setattr(install, 'backup_before_upgrade', lambda: (_ for _ in ()).throw(RuntimeError('unsupported object kept general route')))
    with store._connect() as db:
        if fault == 'history':
            sql = db.execute("SELECT sql FROM sqlite_schema WHERE name='events_no_update'").fetchone()[0]
            db.execute('DROP TRIGGER events_no_update')
            db.execute("UPDATE events SET occurred_at='damaged' WHERE seq=1")
            db.execute(sql)
        elif fault == 'view':
            db.create_function('lattice_replaying', 0, lambda: 1)
            db.execute("UPDATE projects SET title='untracked'")
        elif fault == 'unknown-object':
            db.execute('CREATE INDEX unsupported ON projects(title)')
        else:
            # Deliberately corrupted original profile with its unchanged schema
            # and tracked row history. Restore the exact immutability trigger.
            key = db.execute("SELECT profile_id FROM provider_profiles WHERE provider_code!='openai' LIMIT 1").fetchone()[0]
            trigger = 'provider_profiles_no_delete' if fault == 'profile-missing' else 'provider_profiles_no_update'
            sql = db.execute('SELECT sql FROM sqlite_schema WHERE name=?', (trigger,)).fetchone()[0]
            db.execute('DROP TRIGGER '+trigger)
            if fault == 'profile-missing':
                db.execute('DELETE FROM provider_profiles WHERE profile_id=?', (key,))
            else:
                db.execute("UPDATE provider_profiles SET definition_sha256=? WHERE profile_id=?", ('0'*64, key))
            db.execute(sql)
        db.commit()
    with pytest.raises((OSError, RuntimeError), match='integrity|diverge|unclassified|coverage|profile|unsupported'):
        execute(target)
    assert actions == []


def test_new_candidate_profile_refuses_before_hold(current, candidate, monkeypatch, tmp_path):
    from test_rehearsal_authority import add_candidate_profile
    add_candidate_profile(candidate)
    store, target = isolate(current, candidate, monkeypatch, tmp_path)
    _, actions = publication_seams(monkeypatch, target, loaded=False)
    monkeypatch.setattr(install, 'prepare_upgrade_admission', lambda *a: pytest.fail('profile addition reached hold'))
    with pytest.raises(OSError, match='candidate profile not admitted'):
        execute(target)
    assert actions == []


@pytest.mark.parametrize('fault', ['root', 'current_schema', 'target_schema', 'module', 'replay'])
def test_live_grant_is_exact_and_one_use(isolated, monkeypatch, fault):
    store, target = isolated
    _, actions = publication_seams(monkeypatch, target, loaded=False)
    before = rows(store)
    authorize = install.PublicationPermit.authorize
    def wrong(self, request, **kwargs):
        assert request['current_schema'] == request['target_schema'] == 17
        if fault == 'replay':
            authorize(self, request, **kwargs)
        else:
            request = dict(request, **{fault: 16 if fault.endswith('schema') else 'wrong'})
        return authorize(self, request, **kwargs)
    monkeypatch.setattr(install.PublicationPermit, 'authorize', wrong)
    with pytest.raises(install.RollbackSnapshotStale, match='wrong root/schema/candidate or was replayed'):
        execute(target)
    assert rows(store) == before
    assert not any(a[0] == 'start' for a in actions)


@pytest.mark.parametrize('candidate_work', [False, True])
def test_startup_failure_restores_only_without_admitted_work(isolated, monkeypatch, candidate_work):
    store, target = isolated
    publication_seams(monkeypatch, target, loaded=False)
    def start(_):
        if candidate_work:
            LatticeStore(store.config).create_project(ProjectCreate(title='candidate-accepted'))
        raise RuntimeError('planted startup failure')
    monkeypatch.setattr(install, 'install_launchd', start)
    monkeypatch.setattr(install, 'verify_live_service', lambda *a, **k: (_ for _ in ()).throw(RuntimeError('planted startup failure')))
    with pytest.raises(BaseException, match='planted startup failure|restricted upgrade and recovery failed'):
        execute(target)
    home = next((store.config.data_root/'backups/local-upgrades').iterdir())
    if candidate_work:
        with closing(sqlite3.connect(store.config.database)) as db:
            assert db.execute("SELECT 1 FROM projects WHERE title='candidate-accepted'").fetchone()
        assert install.read_maintenance_record()['phase'] == 'launching'
        assert not (home/'restore.json').exists()
    else:
        assert install.exact_sha256(store.config.database) == json.loads((home/'snapshot.json').read_bytes())['image_sha256']
        assert not install.maintenance_record_path().exists()


@pytest.mark.parametrize('stage', ['committed', 'launching', 'admitted'])
def test_parent_death_retains_state_and_recovery_never_redispatches(isolated, monkeypatch, tmp_path, stage):
    store, target = isolated
    result = copy_operator(store, target, stage, tmp_path)
    assert result.returncode == -signal.SIGKILL, result.stderr
    record = install.read_maintenance_record()
    assert record['phase'] == ('migrating' if stage == 'committed' else 'launching')
    home = Path(record['local_rollback'])
    command = (home/'canonical-command.json').read_bytes()
    result = copy_operator(store, target, 'recover', tmp_path)
    if stage == 'admitted':
        assert result.returncode != 0
        assert b'admitted work' in result.stderr
        with closing(sqlite3.connect(store.config.database)) as db:
            assert db.execute("SELECT 1 FROM projects WHERE title='candidate-after-parent-loss'").fetchone()
        assert not (home/'restore.json').exists()
    else:
        assert result.returncode == 0, result.stderr
        assert install.exact_sha256(store.config.database) == json.loads((home/'snapshot.json').read_bytes())['image_sha256']
        assert not install.maintenance_record_path().exists()
    assert (home/'canonical-command.json').read_bytes() == command
    assert len((store.config.data_root/'dispatches.jsonl').read_text().splitlines()) == 1


def copy_operator(store, target, mode, tmp_path):
    from test_installer_local_rollback import COPY_RECOVERY_WORKER
    # Reuse the real copy fault seam, with every deployment route bound before
    # executing it. No HOME changes or global parent import injection.
    code = COPY_RECOVERY_WORKER.replace('install.DEFAULT_DATA_ROOT=root', '''install.DEFAULT_DATA_ROOT=root
for name in ('CURRENT_LINK','PREVIOUS_LINK','RUNTIME_ROOT','VERSIONS_ROOT','SHIM','LAUNCH_AGENTS','LOG_ROOT'):
    setattr(install,name,root/'deployment'/name)''')
    code = code.replace("if mode=='recover':\n    sys.argv", '''
if mode=='committed':
    compare=local.compare
    def committed(*args,**kwargs):
        if kwargs['migrated']:
            die()
        return compare(*args,**kwargs)
    local.compare=committed
if mode in ('launching','admitted'):
    def start(_):
        if mode=='admitted':
            from lattice import LatticeStore,LatticeConfig
            from lattice.contracts import ProjectCreate
            LatticeStore(LatticeConfig(data_root=root,axisvi_root=None)).create_project(ProjectCreate(title='candidate-after-parent-loss'))
        die()
    install.install_launchd=start
if mode=='recover':
    sys.argv''')
    result = subprocess.run([sys.executable, '-B', '-c', code, str(store.config.data_root), str(target), mode],
        cwd=install.SOURCE_ROOT, capture_output=True, timeout=60)
    (tmp_path/(mode+'.stdout')).write_bytes(result.stdout)
    (tmp_path/(mode+'.stderr')).write_bytes(result.stderr)
    return result


@pytest.mark.parametrize('mode', ['capture-ready', 'restore-interrupt'])
def test_fresh_operator_resumes_exact_unfinished_copy(isolated, tmp_path, mode):
    store, target = isolated
    result = copy_operator(store, target, mode, tmp_path)
    assert result.returncode == -signal.SIGKILL, result.stderr
    record = install.read_maintenance_record()
    home = Path(record['local_rollback'])
    if mode == 'capture-ready':
        ready = json.loads((home/'capture-ready.json').read_bytes())
        candidate = home/ready['candidate']
        digest, inode = install.exact_sha256(candidate), candidate.stat().st_ino
        result = copy_operator(store, target, 'resume', tmp_path)
        assert result.returncode == 0, result.stderr
        assert install.exact_sha256(home/'lattice.sqlite3') == digest
        assert (home/'lattice.sqlite3').stat().st_ino == inode
    else:
        image = (home/'lattice.sqlite3').read_bytes()
        partial = next((home/'restore-candidates').glob('*/restore.sqlite3'))
        retained = partial.read_bytes()
        assert len(retained) == 65536 < len(image)
        command = (home/'canonical-command.json').read_bytes()
        result = copy_operator(store, target, 'recover', tmp_path)
        assert result.returncode == 0, result.stderr
        assert store.config.database.read_bytes() == image
        assert partial.read_bytes() == retained
        assert (home/'canonical-command.json').read_bytes() == command
    assert len((store.config.data_root/'dispatches.jsonl').read_text().splitlines()) == 1
    assert not install.maintenance_record_path().exists()


@pytest.mark.parametrize('fault', ['row', 'extra-event', 'declaration', 'no-open'])
def test_parent_oracle_rejects_wrong_child_outcome(isolated, monkeypatch, fault):
    store, target = isolated
    _, actions = publication_seams(monkeypatch, target, loaded=False)
    original = install.PublicationPermit._run
    def wrong(self, descriptor, **kwargs):
        if fault == 'no-open':
            return
        original(self, descriptor, **kwargs)
        with store._connect(set_journal_mode=False) as db:
            if fault == 'row':
                # Fully tracked accepted mutation: not merely a broken hash.
                db.execute("UPDATE projects SET title='wrong-but-tracked'")
            elif fault == 'extra-event':
                store._event(db, project_id=None, event_type='wrong', subject_type='wrong', subject_id='wrong', payload={})
            else:
                db.execute('DROP TRIGGER events_no_update')
                db.execute("CREATE TRIGGER events_no_update BEFORE UPDATE ON events BEGIN SELECT RAISE(ABORT,'different diagnostic'); END")
            db.commit()
    monkeypatch.setattr(install.PublicationPermit, '_run', wrong)
    with pytest.raises(install.RollbackSnapshotStale, match='changed original rows|unexpected additions|changed stored declarations'):
        execute(target)
    assert not any(a[0] == 'start' for a in actions)


def test_same_schema_guard_denies_unrelated_writes(isolated, monkeypatch):
    import lattice.restricted_upgrade as restricted
    store, _ = isolated
    before = rows(store)
    # Direct fixed transaction seam keeps the real authorizer; no IPC or
    # constructor is replaced in ordinary-entry tests above.
    with store._connect(set_journal_mode=False) as db:
        db.execute('BEGIN IMMEDIATE')
        original = store._record_open_contract
        def bad(conn, **kwargs):
            conn.execute("UPDATE projects SET title='forbidden'")
            original(conn, **kwargs)
        monkeypatch.setattr(store, '_record_open_contract', bad)
        with pytest.raises(sqlite3.DatabaseError, match='authorized'):
            restricted.reopen(store, db)
        db.rollback()
    assert rows(store) == before


def test_representative_quiet_interval_is_database_sized(isolated, monkeypatch, tmp_path):
    store, target = isolated
    for n in range(180):
        store.create_project(ProjectCreate(title=f'payload-{n}', purpose='x'*20000))
    _, actions = publication_seams(monkeypatch, target)
    client = Endpoint(store, target)
    monkeypatch.setattr(install, 'installer_maintenance_client', lambda: client)
    transition = install.AdmissionHandover.transition
    phases = {}
    def observed(self, action, **kwargs):
        phases[action+'-start'] = time.monotonic()
        value = transition(self, action, **kwargs)
        phases[action+'-end'] = time.monotonic()
        return value
    monkeypatch.setattr(install.AdmissionHandover, 'transition', observed)
    status = local.status
    def phase(i, home, name, **extra):
        phases[name] = time.monotonic()
        return status(i, home, name, **extra)
    monkeypatch.setattr(local, 'status', phase)
    execute(target)
    home = next((store.config.data_root/'backups/local-upgrades').iterdir())
    result = dict(database_image_bytes=(home/'lattice.sqlite3').stat().st_size,
        quiet_seconds=phases['release-end']-phases['drain-start'],
        frozen_seconds=phases['release-end']-phases['freeze-end'],
        copy_seconds=phases['local-image-complete']-phases['quiet-local-copy'],
        phases=phases, qualification='synthetic, substituted endpoints/jobs; not production timing')
    (tmp_path/'measurement.json').write_text(json.dumps(result, indent=2))
    assert result['database_image_bytes'] > 10*1024*1024
    assert result['quiet_seconds'] > 0


def test_completed_round_and_pending_request_admitted_after_online_trial_survive(isolated, monkeypatch):
    from lattice import Lattice
    from lattice.contracts import ProviderRoute
    from test_recoverable_conversations import create, admit, execute as execute_round, success
    store, target = isolated
    trial = store.state_digest()  # Old implementation evidence, never reused as currentness.
    project = store.create_project(ProjectCreate(title='post-trial conversation'))
    env = dict(store=store, lattice=Lattice(store), project=project,
        route=ProviderRoute(provider='openai', harness='codex', model='gpt-5.6-sol'))
    cs, identity = create(env)
    first = admit(env, cs, identity, 1)
    attempt = execute_round(env, cs, first['round_id'], 'first exact prompt after trial')
    success(store, attempt, 'accepted round result after trial')
    admit(env, cs, identity, 2)
    before, all_rows = cs.get(identity), rows(store)
    assert store.state_digest() != trial
    publication_seams(monkeypatch, target, loaded=False)
    execute(target)
    from lattice.conversations import ConversationStore
    after = ConversationStore(LatticeStore(store.config)).get(identity)
    # This API reports the global event head, which includes the mandatory
    # ordinary-open event. Conversation history and pending bytes stay exact.
    assert after == dict(before, event_cursor=before['event_cursor']+1)
    assert after['rounds'][0]['state'] == 'completed'
    assert after['rounds'][1]['state'] == 'queued'
    actual = rows(store)
    for table in all_rows:
        if table.startswith('conversation'):
            assert all_rows[table] == actual[table], table


@pytest.mark.parametrize('budget', ['deadline', 'spool'])
def test_early_copy_exhaustion_releases_unchanged_schema17_gate(isolated, monkeypatch, budget):
    from test_installer_recovery_budget import held_copy
    from lattice.migration_permit import PreparationDeferred
    from lattice.snapshot_index import SnapshotResourceRefusal
    store, target, prior, actions, client, seen = held_copy(isolated, monkeypatch, budget=budget)
    with install.maintenance_lock(), pytest.raises((PreparationDeferred, SnapshotResourceRefusal), match=budget):
        execute(target)
    assert seen and not install.maintenance_record_path().exists()
    assert client.maintenance_status()['phase'] == 'serving'
    assert not any(a[0] in ('stop', 'start') for a in actions)
    assert not (seen[0][1]/'canonical-command.json').exists()
    store.create_project(ProjectCreate(title='writable after bounded copy refusal'))


def test_late_accepted_commit_refuses_grant_without_losing_work(isolated, monkeypatch):
    store, target = isolated
    _, actions = publication_seams(monkeypatch, target, loaded=False)
    original = install.PublicationPermit._run
    def late(self, descriptor, **kwargs):
        store.create_project(ProjectCreate(title='late-accepted-old-runtime'))
        return original(self, descriptor, **kwargs)
    monkeypatch.setattr(install.PublicationPermit, '_run', late)
    with pytest.raises(BaseException, match='database changed|restricted upgrade and recovery failed'):
        execute(target)
    with closing(sqlite3.connect(store.config.database)) as db:
        assert db.execute("SELECT 1 FROM projects WHERE title='late-accepted-old-runtime'").fetchone()
    assert not any(a[0] == 'start' for a in actions)


def test_live_child_exclusion_unchanged(isolated, monkeypatch, tmp_path):
    from test_installer_local_rollback import test_alive_migration_child_excludes_recovery
    test_alive_migration_child_excludes_recovery(isolated, tmp_path, monkeypatch)

