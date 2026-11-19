"""Exact profile additions through ordinary local publication and real permits.

Only launchd/endpoint transport is substituted. SQLite, rollback images,
subprocess imports, writer grants and the independent old-row oracle are real.
"""
from contextlib import closing
import copy
import hashlib
import json
from pathlib import Path
import socket
import sqlite3
import threading
from types import SimpleNamespace

import pytest

from lattice import Lattice, LatticeConfig, LatticeStore
from lattice.canonical import canonical_bytes, sha256_bytes
from lattice.contracts import ProjectCreate, ProviderRoute
from lattice.execution.adapters import MODEL_ADDITIONS
from lattice.migration_permit import MigrationPermit
import lattice.store as store_module
import lattice.restricted_upgrade as restricted
from ops import install
from ops import installer_local_rollback as local
from test_migration_permit import candidate
from test_installer_publication import publication_seams
from test_restricted_upgrade import rows, schema
from test_external_withdrawal import submission, reserve

FIXTURE = json.loads((Path(__file__).parent/'fixtures/google_profiles83.json').read_bytes())


def old_google():
    profiles = {}
    for entry in FIXTURE:
        definition = entry['old_definition']
        profiles[entry['model']] = SimpleNamespace(profile_id=entry['old_profile_id'],
            provider_code=definition['provider_code'], harness=definition['harness'],
            model_code=entry['model'], definition=lambda d=definition: d)
    # The fixture changes eleven historical definitions. Later model families
    # are unchanged baseline rows, not additional transitions under this test.
    current = next(p for p in store_module.DEFAULT_ADAPTERS if p.provider_code == 'google')
    for model in current.supported_models:
        if model not in profiles:
            profiles[model] = current.select_model(model)
    return SimpleNamespace(provider_code='google', supported_models=tuple(profiles), select_model=profiles.__getitem__)


@pytest.fixture
def legacy(tmp_path, monkeypatch):
    config = LatticeConfig(data_root=tmp_path/'store', axisvi_root=None)
    adapters = (*[a for a in store_module.DEFAULT_ADAPTERS if a.provider_code != 'google'], old_google())
    admitted = store_module.admitted_provider_profiles
    with monkeypatch.context() as old:
        old.setattr(store_module, 'DEFAULT_ADAPTERS', adapters)
        # This fixture changes only the historical Google definitions. Current
        # additive cohorts belong to the unchanged baseline, not its delta.
        old.setattr(store_module, 'admitted_provider_profiles', lambda bases: admitted((*bases, *MODEL_ADDITIONS)))
        store = LatticeStore(config)
    store.create_project(ProjectCreate(title='accepted original'))
    store.record_provider_qualification(FIXTURE[0]['old_profile_id'], 'a'*64,
        {'fixture':'old-only'}, state='passed')
    env = dict(store=store, lattice=Lattice(store), route=ProviderRoute(
        provider='openai', harness='codex', model='gpt-5.6-sol'))
    reserve(env, submission(env, 'pending-exact-request'))
    env['lattice'].seal_execution_submission(submission(env, 'sealed-exact-request'))
    monkeypatch.setattr(install,'DEFAULT_DATA_ROOT',config.data_root)
    monkeypatch.setattr(install,'AXISVI_ROOT',tmp_path/'axis')
    monkeypatch.setattr(install,'installed_runtime_version',lambda _:'0.3.1')
    return store


@pytest.fixture
def ready(legacy, candidate, tmp_path):
    import shutil
    shutil.copytree(install.SOURCE_ROOT/'workflow_packs',candidate/'package/workflow_packs')
    from scheduled_fixture import prepare_schedule
    prepare_schedule(candidate, legacy.config.data_root, tmp_path/'schedule')
    return legacy,candidate


def delta(target):
    return local.check_candidate_profiles(install,target,allow_additions=True)


def opened(store, tmp_path, additions):
    """Real one-use Store handshake on an isolated root; no saved file grant."""
    parent, child = socket.socketpair()
    snapshot = tmp_path/'permit-snapshot'; snapshot.mkdir(exist_ok=True)
    (snapshot/'snapshot.json').write_bytes(b'{}')
    errors = []
    def approve():
        try:
            with parent:
                raw = bytearray()
                while not raw.endswith(b'\n'):
                    part = parent.recv(4096)
                    if not part:
                        return
                    raw.extend(part)
                request = json.loads(raw)
                assert request['current_schema'] == request['target_schema'] == 17
                parent.sendall(json.dumps(dict(approved=True,request=request,snapshot=str(snapshot),
                    manifest_sha256=hashlib.sha256(b'{}').hexdigest())).encode()+b'\n')
        except BaseException as err:
            errors.append(err)
    worker = threading.Thread(target=approve, daemon=True); worker.start()
    permit = MigrationPermit(child.fileno()); child.close()
    try:
        return LatticeStore(store.config,migration_permit=permit,restricted_migration=True,
            profile_additions=additions)
    finally:
        permit.socket.close(); worker.join(timeout=3)
        assert not worker.is_alive() and not errors


def test_exact_fixture_and_readonly_preflight(ready):
    store,target = ready
    before = rows(store)
    with pytest.raises(OSError,match='not admitted'):
        local.check_candidate_profiles(install,target)
    additions = delta(target)
    assert len(additions) == len(FIXTURE) == 11
    assert set(additions) == {e['new_profile_id'] for e in FIXTURE}
    for entry in FIXTURE:
        expected = entry['new_definition']
        assert additions[entry['new_profile_id']]['definition_json'] == canonical_bytes(expected).decode()
        assert additions[entry['new_profile_id']]['definition_sha256'] == sha256_bytes(canonical_bytes(expected))
        assert entry['new_profile_id'] != entry['old_profile_id']
    assert rows(store) == before
    assert not install.maintenance_record_path().exists()


def test_ordinary_installer_adds_exact_profiles_without_archive_pause(ready,monkeypatch):
    store,target = ready
    _prior,actions = publication_seams(monkeypatch,target,loaded=False)
    monkeypatch.setattr(install,'backup_before_upgrade',lambda:pytest.fail('archive capture must not run'))
    monkeypatch.setattr(install,'qualify_candidate_migration',lambda *_:pytest.fail('archive rehearsal must not run'))
    before = rows(store); before_schema = schema(store)
    install.perform_upgrade(target,rollback_snapshot=None,
        verify_candidate=install.default_candidate_verification,before_cutover=lambda:None)
    after = rows(store)
    for table in before.keys()-{'provider_profiles','events','ledger_changes','append_integrity','sqlite_sequence'}:
        assert after[table] == before[table],table
    for table, growth in {'events': 1, 'ledger_changes': 11, 'append_integrity': 12}.items():
        assert after[table][:-growth] == before[table]
    assert schema(store) == before_schema
    assert len(after['provider_profiles']) == len(before['provider_profiles'])+11
    assert all(row in after['provider_profiles'] for row in before['provider_profiles'])
    assert after['provider_qualifications'] == before['provider_qualifications']
    with store._connect() as db:
        assert db.execute('SELECT count(*) FROM provider_qualifications WHERE profile_id IN ('+
            ','.join('?' for _ in FIXTURE)+')',tuple(e['new_profile_id'] for e in FIXTURE)).fetchone()[0] == 0
    home = next((store.config.data_root/'backups/local-upgrades').iterdir())
    binding = json.loads((home/'binding.json').read_bytes())
    assert set(binding['profile_additions']) == {e['new_profile_id'] for e in FIXTURE}
    assert json.loads((home/'status.json').read_bytes())['phase'] == 'published'
    assert LatticeStore(store.config).open_validation['mode'] == 'history-validated'
    assert not install.maintenance_record_path().exists()
    assert any(a[0] == 'start' for a in actions)


@pytest.mark.parametrize('fault',['missing','extra','definition','wrong-id'])
def test_wrong_profile_grant_rolls_back_before_any_addition(ready,tmp_path,fault):
    store,target = ready
    additions = delta(target); bad = copy.deepcopy(additions)
    key = next(iter(bad))
    if fault == 'missing': bad.pop(key)
    elif fault == 'extra': bad['provider-profile:unrelated'] = bad[key]
    elif fault == 'definition': bad[key]['definition_json'] = '{}'
    else: bad[next(e['old_profile_id'] for e in FIXTURE)] = bad.pop(key)
    before,catalog = rows(store),schema(store)
    with pytest.raises(OSError,match='exact authorized candidate additions'):
        opened(store,tmp_path,bad)
    assert rows(store) == before and schema(store) == catalog


def test_conflicting_candidate_definition_refuses_before_admission(ready,monkeypatch):
    store,target = ready
    _prior, actions = publication_seams(monkeypatch, target)
    before = rows(store)
    catalog = install.candidate_provider_profile_catalog(target)
    with store._connect() as db:
        key = db.execute("SELECT profile_id FROM provider_profiles WHERE provider_code='openai' LIMIT 1").fetchone()[0]
    catalog[key]['definition_json'] = '{}'
    monkeypatch.setattr(install,'candidate_provider_profile_catalog',lambda _:catalog)
    monkeypatch.setattr(install,'prepare_upgrade_admission',lambda *_:pytest.fail('must refuse before hold'))
    with pytest.raises(OSError,match='not admitted or differs'):
        install.perform_upgrade(target,rollback_snapshot=None,
            verify_candidate=install.default_candidate_verification,before_cutover=lambda:None)
    assert rows(store) == before
    assert actions == []
    assert not install.maintenance_record_path().exists()


@pytest.mark.parametrize('fault',['missing-version','unknown-schema'])
def test_profile_transition_refuses_wrong_schema(ready,tmp_path,fault):
    store,target = ready; additions=delta(target)
    with store._connect() as db:
        if fault=='unknown-schema': db.execute('CREATE INDEX unrecognized ON projects(title)')
        else:
            db.execute('DROP TRIGGER schema_migrations_no_delete')
            db.execute('DELETE FROM schema_migrations WHERE version=15')
    before = rows(store); catalog=schema(store)
    with pytest.raises(OSError,match='unsupported|schema 17|migrations'):
        opened(store,tmp_path,additions)
    assert rows(store) == before and schema(store) == catalog


@pytest.mark.parametrize('fault',['unrelated-write','ddl','qualification'])
def test_profile_write_phase_still_denies_other_mutations(ready,tmp_path,monkeypatch,fault):
    store,target = ready; additions=delta(target); before=rows(store)
    register=LatticeStore._register_provider_profiles
    reached=[]
    def wrong(conn,*,admit=True):
        if admit:
            reached.append(fault)
            conn.execute({'unrelated-write':"INSERT INTO projects(project_id,title,purpose,created_at) VALUES('x','x','x','x')",
                'ddl':'CREATE TABLE unrelated(x)',
                'qualification':"INSERT INTO provider_qualifications SELECT * FROM provider_qualifications"}[fault])
        return register(conn,admit=admit)
    monkeypatch.setattr(LatticeStore,'_register_provider_profiles',staticmethod(wrong))
    with pytest.raises(sqlite3.DatabaseError,match='authorized'):
        opened(store,tmp_path,additions)
    assert reached == [fault]
    assert rows(store) == before


@pytest.mark.parametrize('fault',['missing','extra','alter','qualification'])
def test_independent_local_outcome_rejects_wrong_profile_result(ready,tmp_path,monkeypatch,fault):
    store,target = ready; additions=delta(target); home=tmp_path/'image'
    with install.upgrade_quiescence(): local.capture(install,home,target)
    if fault == 'missing':
        # A lying producer reports success without adding any required profiles.
        original=LatticeStore._register_provider_profiles
        monkeypatch.setattr(LatticeStore,'_register_provider_profiles',staticmethod(lambda conn,**kw:None))
        opened(store,tmp_path,additions)
        monkeypatch.setattr(LatticeStore,'_register_provider_profiles',staticmethod(original))
    else:
        opened(store,tmp_path,additions)
        with store._connect() as db:
            if fault=='extra':
                row=additions[next(iter(additions))]
                db.execute('INSERT INTO provider_profiles VALUES(?,?,?,?,?,?,?)',
                    ('provider-profile:unrelated',row['provider_code'],row['harness'],row['model_code'],row['definition_json'],row['definition_sha256'],'20261110T000000'))
            elif fault=='alter':
                db.execute('DROP TRIGGER provider_profiles_no_update')
                db.execute("UPDATE provider_profiles SET definition_json='{}' WHERE profile_id=?",(next(iter(additions)),))
                # Restore the exact schema, so only the row oracle can detect it.
                with closing(sqlite3.connect(home/'lattice.sqlite3')) as old:
                    definition=old.execute("SELECT sql FROM sqlite_schema WHERE name='provider_profiles_no_update'").fetchone()[0]
                db.execute(definition)
            else:
                db.execute('INSERT INTO provider_qualifications SELECT qualification_id||\'-copy\',?,binary_sha256,receipt_json,receipt_sha256,state,created_at FROM provider_qualifications', (next(iter(additions)),))
    with pytest.raises(install.RollbackSnapshotStale,match='profile addition|original rows'):
        local.compare(install,home,migrated=True,profile_additions=additions)


def test_no_permit_cannot_admit_profiles(legacy):
    with pytest.raises(TypeError,match='inherited MigrationPermit'):
        LatticeStore(legacy.config,profile_additions={})


def test_unchanged_profile_route_keeps_legacy_command(ready,tmp_path,monkeypatch):
    store,target = ready
    opened(store,tmp_path,delta(target))
    assert delta(target) == {}
    _prior,_actions=publication_seams(monkeypatch,target,loaded=False)
    install.perform_upgrade(target,rollback_snapshot=None,
        verify_candidate=install.default_candidate_verification,before_cutover=lambda:None)
    home=next((store.config.data_root/'backups/local-upgrades').iterdir())
    command=json.loads((home/'canonical-command.json').read_bytes())['command']
    assert 'profile_additions=' not in command[4]


@pytest.mark.parametrize('candidate_work',[False,True])
def test_failed_startup_restores_old_profiles_and_pending_requests(ready,monkeypatch,candidate_work):
    store,target=ready
    _prior,actions=publication_seams(monkeypatch,target,loaded=False)
    before=rows(store)
    def failed(*_a,**_kw):
        if candidate_work:
            LatticeStore(store.config).create_project(ProjectCreate(title='accepted candidate work'))
        raise RuntimeError('profile candidate startup failure')
    monkeypatch.setattr(install,'install_launchd',failed)
    monkeypatch.setattr(install,'verify_live_service',failed)
    with pytest.raises(BaseException,match='profile candidate startup failure|restricted upgrade and recovery failed'):
        install.perform_upgrade(target,rollback_snapshot=None,
            verify_candidate=install.default_candidate_verification,before_cutover=lambda:None)
    home=next((store.config.data_root/'backups/local-upgrades').iterdir())
    if candidate_work:
        with store._connect() as db:
            assert db.execute("SELECT title FROM projects WHERE title='accepted candidate work'").fetchone()
            assert db.execute('SELECT count(*) FROM provider_profiles').fetchone()[0] == len(before['provider_profiles'])+11
        assert rows(store)['external_operations']==before['external_operations']
        assert rows(store)['provider_qualifications']==before['provider_qualifications']
        assert install.read_maintenance_record()['phase']=='launching'
        assert not (home/'restore.json').exists()
    else:
        assert rows(store)==before
        assert json.loads((home/'restore.json').read_bytes())['phase']=='complete'
        assert not install.maintenance_record_path().exists()
        assert any(a[0]=='restore' for a in actions)


def test_lying_candidate_cannot_bypass_parent_outcome_oracle(legacy,candidate,tmp_path,monkeypatch):
    store,target=legacy,candidate
    _prior,actions=publication_seams(monkeypatch,target,loaded=False)
    before=rows(store)
    module=target/'package/lattice/store.py'
    source=module.read_text()
    needle='''        for base in admitted_provider_profiles(DEFAULT_ADAPTERS):
            for model in base.supported_models or (base.model_code,):'''
    assert source.count(needle)==1
    module.write_text(source.replace(needle,'''        if admit:
            return  # Planted successful child that omitted every new profile.
''' + needle))
    from lattice.runtime_attestation import tree_inventory
    manifest=target/'runtime.json'; value=json.loads(manifest.read_bytes())
    value['source_trees']['lattice']=tree_inventory(target/'package/lattice')
    manifest.write_bytes(canonical_bytes(value))
    import shutil
    shutil.copytree(install.SOURCE_ROOT/'workflow_packs',target/'package/workflow_packs')
    from scheduled_fixture import prepare_schedule
    prepare_schedule(target,store.config.data_root,tmp_path/'schedule')
    with pytest.raises(install.RollbackSnapshotStale,match='profile addition missing'):
        install.perform_upgrade(target,rollback_snapshot=None,
            verify_candidate=install.default_candidate_verification,before_cutover=lambda:None)
    home=next((store.config.data_root/'backups/local-upgrades').iterdir())
    assert json.loads((home/'canonical-process.json').read_bytes())['returncode']==0
    assert rows(store)==before
    assert not any(a[0]=='start' for a in actions)
    assert json.loads((home/'restore.json').read_bytes())['phase']=='complete'
