"""Affected installer orchestration and native small-store identity handover.

HTTP/launchd/startup are isolated doubles; SQLite and maintenance ledger paths
are real. No live service, installed root, provider or migration is invoked.
"""
from contextlib import nullcontext
import copy
import importlib.util
import json
import os
from pathlib import Path
import sqlite3
import sys
from types import SimpleNamespace
from unittest.mock import patch
import urllib.error
import pytest

from ops import install as i
from ops import installer_local_adoption as adoption
from ops import installer_local_rollback as local
from lattice import LatticeConfig, LatticeStore, maintenance
from lattice.client import LatticeClientError
from lattice.contracts import MaintenanceTransitionV1
from lattice.migration_permit import PreparationLimits, preparation_scope


@pytest.fixture
def native(tmp_path, monkeypatch):
    root = tmp_path/'data'
    store = LatticeStore(LatticeConfig(data_root=root, axisvi_root=None))
    m = maintenance.Maintenance(store)
    serving = m.status()
    common = dict(maintenance_id='installer-fixture', owner='lattice-installer', reason='fixture', identity=serving['identity'])
    drain = m.transition(MaintenanceTransitionV1(action='drain', expected_event_id=serving['event_id'], **common))
    frozen = m.transition(MaintenanceTransitionV1(action='freeze', expected_event_id=drain['event_id'], **common))
    home = tmp_path/'local'; home.mkdir()
    image = home/'lattice.sqlite3'
    with sqlite3.connect(store.config.database) as db, sqlite3.connect(image) as out:
        db.backup(out)
    prior = SimpleNamespace(current_target=Path('/runtime/prior'), service_loaded=True, linux=None,
                            publication_mode='service-only-preserve-backup')
    prior_wire = dict(preserved_backup={'fixture':'exact'}, publication_mode=prior.publication_mode)
    record = dict(phase='restored', publication_mode=prior.publication_mode, prior=prior_wire,
                  snapshot=str(home),local_rollback=str(home),migration_evidence=str(home),
                  target='/runtime/candidate', target_version='x', pid=1, started_at='fixture',
                  admission=dict(event_id=frozen['event_id'], identity=serving['identity'], initial_event_id=serving['event_id'],
                                 maintenance_id=common['maintenance_id'],owner=common['owner'],phase='frozen',pending_request=None))
    record_path = tmp_path/'maintenance.json'
    def write(path, raw, mode=0o600):
        path.parent.mkdir(parents=True,exist_ok=True)
        staged=path.with_suffix('.pending'); staged.write_bytes(raw); staged.replace(path)
    for name, value in dict(DEFAULT_DATA_ROOT=root, write_atomic=write, maintenance_record_path=lambda:record_path,
            read_maintenance_record=lambda:json.loads(record_path.read_bytes()), decode_publication_state=lambda _:prior,
            recapture_publication_state=lambda _:prior, verify_preserved_backup=lambda _:None,
            candidate_writer_exclusion=nullcontext, rollback_section=nullcontext, upgrade_quiescence=nullcontext,
            installed_runtime_version=lambda _:'x', sync_directory=lambda _:None).items():
        monkeypatch.setattr(i,name,value)
    adoption.save(i,record_path,record)
    digest=adoption.sha(image)
    adoption.save(i,home/'snapshot.json',dict(contract_version=local.CONTRACT,source=str(root.resolve()),schema_version=17,
                                          image_sha256=digest,candidate_manifest_sha256='candidate'))
    adoption.save(i,home/'binding.json',dict(candidate='candidate',preserved_backup=prior_wire['preserved_backup'],
                                          publication_mode=prior.publication_mode,source={}))
    replacement=root/'replacement.sqlite3'
    with sqlite3.connect(image) as db,sqlite3.connect(replacement) as out: db.backup(out)
    with store._connect() as db: db.execute('PRAGMA wal_checkpoint(TRUNCATE)')
    replacement.replace(store.config.database)
    adoption.save(i,home/'restore.json',dict(phase='complete',image_sha256=digest))
    calls=[]
    class Client:
        fail_response=False
        def maintenance_status(self): return m.status()
        def maintenance_transition(self, request):
            calls.append('release')
            result=m.transition(MaintenanceTransitionV1.model_validate(request))
            result=m.finish_recovery(result['event_id'])
            if self.fail_response:
                self.fail_response=False
                raise RuntimeError('lost release response')
            return result
    client=Client()
    monkeypatch.setattr(i,'installer_maintenance_client',lambda:client)
    def held(target, version):
        calls.append(('endpoint',target.name))
        return client
    monkeypatch.setattr(i,'wait_publication_endpoint',held)
    def ready(runtime,version,**kw):
        assert m.status()['phase']=='serving'
        assert m.status()['identity_matches'] is True
        calls.append(('ready',runtime))
    monkeypatch.setattr(i,'verify_live_service',ready)
    monkeypatch.setattr(i,'clear_maintenance_record',lambda:calls.append('clear'))
    with preparation_scope(PreparationLimits(seconds=120),independent=True):
        yield store,m,home,prior,client,calls,record_path


def count_adoptions(store):
    with store._connect() as db:
        return db.execute("SELECT count(*) FROM events WHERE json_extract(payload_json,'$.restore_adoption.kind')='verified-local-upgrade-rollback' AND json_extract(payload_json,'$.phase')='frozen'").fetchone()[0]


def test_actual_restored_recovery_adopts_before_release(native):
    store,m,home,prior,client,calls,record_path=native
    assert m.status()['identity_matches'] is False
    assert i._recover_maintenance() is True
    assert count_adoptions(store)==1
    assert calls.index('release')<calls.index(('ready','prior'))<calls.index('clear')
    assert (home/'identity-adoption/intent.json').exists()
    assert json.loads(record_path.read_bytes())['local_rollback_adoption']['source_identity'] != m.status()['identity']


@pytest.mark.parametrize('boundary',['after_commit','after_reconcile','lost_release','after_release_before_ready'])
def test_replacement_operator_resumes_actual_recovery(native,monkeypatch,boundary):
    store,m,home,prior,client,calls,record_path=native
    original=adoption.adopt
    def fault(point):
        if point==boundary: raise RuntimeError('interrupted adoption')
    if boundary in ('after_commit','after_reconcile'):
        monkeypatch.setattr(adoption,'adopt',lambda *a,**kw:original(*a,**kw,fault=fault))
    elif boundary=='lost_release':
        client.fail_response=True
    else:
        def failed_ready(*a,**kw): raise RuntimeError('interrupted readiness')
        monkeypatch.setattr(i,'verify_live_service',failed_ready)
    with pytest.raises(RuntimeError): i._recover_maintenance()
    assert count_adoptions(store)==1
    monkeypatch.setattr(adoption,'adopt',original)
    def ready(*a,**kw):
        assert m.status()['phase']=='serving' and m.status()['identity_matches']
        calls.append(('ready','prior'))
    monkeypatch.setattr(i,'verify_live_service',ready)
    if m.status()['phase']=='serving':
        with store.transaction() as db:
            store._event(db,project_id=None,event_type='legitimate-after-release',subject_type='fixture',subject_id='new',payload={})
    # Completed comparison and restore must never be replayed after append.
    monkeypatch.setattr(local,'compare',lambda *a,**kw:pytest.fail('comparison repeated after adoption commit'))
    monkeypatch.setattr(i,'restore_upgrade_database',lambda *a:pytest.fail('restoration repeated'))
    assert i._recover_maintenance() is True
    assert count_adoptions(store)==1 and calls.count('release')==1 and 'clear' in calls


def test_foreign_rows_stop_automatic_release(native):
    store,m,home,prior,client,calls,record_path=native
    with store.transaction(_maintenance_control=True) as db:
        store._event(db,project_id=None,event_type='foreign',subject_type='fixture',subject_id='wrong',payload={})
    with pytest.raises(RuntimeError,match='changed original rows'): i._recover_maintenance()
    assert count_adoptions(store)==0 and 'release' not in calls and 'clear' not in calls


def test_protected_rollback_restores_then_adopts_then_releases(native,monkeypatch):
    store,m,home,prior,client,calls,record_path=native
    monkeypatch.setattr(i,'stop_publication_jobs',lambda _:calls.append('stop-service'))
    monkeypatch.setattr(i,'restore_publication_state',lambda _:calls.append('restore-controls'))
    monkeypatch.setattr(i,'restore_upgrade_database',lambda _:calls.append('restore-db'))
    # Fixture already models the completed native exact-image restore. Exercise
    # the orchestration that must run immediately after that boundary.
    def phase(**kw):
        record=json.loads(record_path.read_bytes()); record['phase']=kw['phase']
        adoption.save(i,record_path,record)
    monkeypatch.setattr(i,'write_maintenance_record',phase)
    i.protected_rollback(prior=prior,snapshot=home,target=Path('/runtime/candidate'),started=False,
                         baseline_heads=None,record=True,exclude_writers=True)
    assert count_adoptions(store)==1
    assert calls.index('restore-db')<calls.index('restore-controls')<calls.index('release')<calls.index(('ready','prior'))


def test_launching_recovery_releases_before_readiness(native,monkeypatch):
    store,m,home,prior,client,calls,record_path=native
    # Candidate publication keeps its inode: this fixture's adopted identity is
    # reconciled first, then exercise launching on that exact native hold.
    adoption.reconcile(i)
    record=json.loads(record_path.read_bytes()); record['phase']='launching';adoption.save(i,record_path,record)
    assert i._recover_maintenance() is True
    assert ('endpoint','candidate') in calls
    assert calls.index('release')<calls.index(('ready','candidate'))<calls.index('clear')


def test_publication_orders_endpoint_release_full_readiness(monkeypatch):
    calls=[]; record={'phase':'launching','admission':{'fixture':'owner'}}
    prior=SimpleNamespace(publication_mode='service-only-preserve-backup', service_plist=None, linux=None)
    for name,value in dict(verify_preserved_backup=lambda _:None,installed_runtime_version=lambda _:'x',
            read_maintenance_record=lambda:record,write_maintenance_record=lambda **kw:None,
            install_links=lambda _:calls.append('links'),install_launchd=lambda *a,**kw:calls.append('launch'),
            release_publication_admission=lambda *a:calls.append('release'),verify_live_service=lambda *a:calls.append('ready'),
            clear_maintenance_record=lambda:calls.append('clear'),migrate_database_for_publication=lambda *a,**kw:None).items():
        monkeypatch.setattr(i,name,value)
    i.publish_runtime(Path('/runtime/candidate'),prior=prior,record=True)
    assert calls==['links','launch','release','ready','clear']


@pytest.mark.parametrize('case',['late-held','running-release','wrong-runtime','wrong-port','failed-startup','http500','timeout'])
def test_actual_publication_endpoint_budget_and_identity(monkeypatch,tmp_path,case):
    import lattice.outport
    monkeypatch.setattr(lattice.outport,'resolve_lattice_service',lambda _:SimpleNamespace(port=9010))
    monkeypatch.setattr(i,'import_source_modules',lambda:None)
    monkeypatch.setattr(i,'DEFAULT_DATA_ROOT',tmp_path)
    clock=[0.0]
    monkeypatch.setattr(adoption.time,'monotonic',lambda:clock[0])
    monkeypatch.setattr(adoption.time,'sleep',lambda n:clock.__setitem__(0,clock[0]+n))
    class Client:
        def _request(self,*a,**kw):
            if case=='http500':
                try: raise urllib.error.HTTPError('local-fixture',500,'fixture',None,None)
                except urllib.error.HTTPError as cause: raise LatticeClientError('http fixture') from cause
            if case=='timeout' or (case=='late-held' and clock[0]<75): raise LatticeClientError('not yet listening')
            return dict(runtime_id='wrong' if case=='wrong-runtime' else 'candidate',version='x',
                        port=99 if case=='wrong-port' else 9010,data_root=str(tmp_path),
                        startup_recovery={'state':'failed' if case=='failed-startup' else 'running' if case=='running-release' and clock[0]<2 else 'held'},
                        startup_recovery_failures=[],conversation_ready=False,durable_run_ready=False)
    client=Client();monkeypatch.setattr(i,'installer_maintenance_client',lambda:client)
    if case in ('late-held','running-release'):
        assert i.wait_publication_endpoint(Path('/runtime/candidate'),'x') is client
        assert clock[0]==(75 if case=='late-held' else 2)
    else:
        with pytest.raises((RuntimeError,LatticeClientError)): i.wait_publication_endpoint(Path('/runtime/candidate'),'x')
        assert clock[0]==(300 if case=='timeout' else 0)


def test_restored_retry_keeps_original_snapshot_and_adoption_intent(native,monkeypatch):
    store,m,home,prior,client,calls,record_path=native
    before=json.loads(record_path.read_bytes())
    monkeypatch.setattr(i,'stop_publication_jobs',lambda _:None)
    monkeypatch.setattr(i,'restore_publication_state',lambda _:None)
    monkeypatch.setattr(i,'write_maintenance_record',lambda **kw:pytest.fail('restored retry rewrote retained snapshot'))
    i.protected_rollback(prior=prior,snapshot=None,target=Path('/runtime/candidate'),started=False,
                         baseline_heads=None,record=True,exclude_writers=True)
    after=json.loads(record_path.read_bytes())
    assert after['snapshot']==before['snapshot']==str(home)
    assert count_adoptions(store)==1


def test_backup_drift_prevents_automatic_release(native,monkeypatch):
    store,m,home,prior,client,calls,record_path=native
    def drift(_): raise RuntimeError('backup drift')
    monkeypatch.setattr(i,'verify_preserved_backup',drift)
    with pytest.raises(RuntimeError,match='backup drift'): i._recover_maintenance()
    assert count_adoptions(store)==0 and 'release' not in calls and 'clear' not in calls


def test_full_readiness_still_rejects_held_service(monkeypatch,tmp_path):
    import lattice.outport
    monkeypatch.setattr(lattice.outport,'resolve_lattice_service',lambda _:SimpleNamespace(port=9010))
    monkeypatch.setattr(i,'import_source_modules',lambda:None)
    monkeypatch.setattr(i,'DEFAULT_DATA_ROOT',tmp_path)
    clock=[0.0]
    monkeypatch.setattr(i.time,'monotonic',lambda:clock[0])
    monkeypatch.setattr(i.time,'sleep',lambda n:clock.__setitem__(0,clock[0]+n))
    class Reply:
        def __enter__(self): return self
        def __exit__(self,*a): pass
        def read(self): return json.dumps(dict(status='ok',runtime_id='candidate',version='x',port=9010,data_root=str(tmp_path),
                                             conversation_ready=False,durable_run_ready=False,startup_recovery_failures=[])).encode()
    monkeypatch.setattr(i.urllib.request,'urlopen',lambda *a,**kw:Reply())
    with pytest.raises(RuntimeError,match='did not become healthy'): i.verify_live_service('candidate','x',timeout_seconds=1)


def test_paired_local_recovery_uses_same_adoption_boundary(native):
    store,m,home,prior,client,calls,record_path=native
    prior.publication_mode='paired'
    record=json.loads(record_path.read_bytes())
    record['publication_mode']='paired'
    record['prior'].update(publication_mode='paired',preserved_backup=None)
    adoption.save(i,record_path,record)
    binding=json.loads((home/'binding.json').read_bytes())
    binding.update(publication_mode='paired',preserved_backup=None)
    adoption.save(i,home/'binding.json',binding)
    assert i._recover_maintenance() is True
    assert count_adoptions(store)==1 and m.status()['identity_matches']
    assert calls.index('release')<calls.index(('ready','prior'))<calls.index('clear')
