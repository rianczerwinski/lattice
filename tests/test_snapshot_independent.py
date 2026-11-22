"""Real frozen captures, independent planted bytes and fully rebound faults.

All constructor inputs are generated inside pytest temporary roots. The portable
schema16 builder binds its exact historical grammar; no retained /tmp seed or
external source checkout is required.
"""
from contextlib import closing
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import shutil
import sys

import pytest

from lattice import snapshot, snapshot_capture
from lattice.canonical import canonical_bytes
from lattice.run_protocol import MAX_WORKER_EVENT_BYTES
from ops import verify_snapshot_v5 as independent

FROZEN = Path(snapshot_capture.__file__).resolve().parents[1]


def fixture_helpers():
    # The frozen producer fixtures admit real Store data and retain planted raw
    # bytes. They never decide what the independent validator should accept.
    sys.path.insert(0, str(FROZEN/'tests'))
    try:
        spec = importlib.util.spec_from_file_location('frozen_active_fixture', FROZEN/'tests/test_snapshot_active.py')
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module
    finally:
        sys.path.pop(0)


def h(raw):
    return hashlib.sha256(raw).hexdigest()


def read_rows(root, name):
    return [json.loads(x) for x in (root/name).read_bytes().splitlines()]


def write_rows(root, name, rows):
    raw = b''.join(canonical_bytes(x)+b'\n' for x in rows)
    (root/name).write_bytes(raw)
    return {'path':name,'encoding':'canonical-jsonl-v1','sha256':h(raw),'byte_count':len(raw),'item_count':len(rows)}


def rebind(root, *, streams=None):
    """Repair all outer bindings; semantic faults must survive intact."""
    manifest = json.loads((root/'snapshot.json').read_bytes())
    for name,rows in (streams or {}).items():
        manifest['streams'][name] = write_rows(root,name,rows)
    database = (root/'lattice.sqlite3').read_bytes()
    manifest['database'].update(sha256=h(database),byte_count=len(database))
    manifest['generated_object']['sources'][0]['sha256'] = h(database)
    inventory = []
    for path in sorted(root.rglob('*')):
        if path.is_file() and path.name not in ('snapshot.json','inventory.jsonl'):
            raw = path.read_bytes()
            inventory.append({'path':path.relative_to(root).as_posix(),'sha256':h(raw),'byte_count':len(raw),'mode':path.stat().st_mode & 0o7777})
    manifest['inventory'] = write_rows(root,'inventory.jsonl',inventory)
    manifest['generated_object']['sources'][1]['sha256'] = manifest['inventory']['sha256']
    (root/'snapshot.json').write_bytes(canonical_bytes(manifest))
    # Assert the malicious fixture actually satisfies its outer descriptors.
    assert manifest['generated_object']['sources'][0]['sha256'] == h(database)
    assert manifest['generated_object']['sources'][1]['sha256'] == h((root/'inventory.jsonl').read_bytes())
    return manifest


def mutate_database(root, mutation):
    with closing(sqlite3.connect(root/'lattice.sqlite3')) as db:
        db.create_function('lattice_replaying',0,lambda:1)
        db.create_function('lattice_stamp',0,lambda:'20261026T000000')
        db.create_function('lattice_integrity_hash',-1,lambda *args:h(canonical_bytes(list(args))))
        mutation(db)
        db.commit()
    rebind(root)


def census(root):
    return {p.relative_to(root).as_posix():(h(p.read_bytes()),p.stat().st_mode & 0o7777) for p in root.rglob('*') if p.is_file()}


@pytest.mark.oracle
@pytest.mark.parametrize('field', ['binding', 'checkpoint_artifact_id', 'attempt_number', 'started_at', 'contract_version'])
def test_rebound_launch_control_matches_immutable_attempt(lattice_env, field):
    attempt, _, _, _ = fixture_helpers().durable(lattice_env)
    root = snapshot.create_online_snapshot(lattice_env['config'].data_root, reason='launch-binding')
    admissions = read_rows(root, 'admissions.jsonl')
    member = next(x for x in admissions if x['kind']=='attempt' and x['id']==attempt['attempt_id'])
    control = next(x for x in member['membership']['controls'] if x['name']=='launch.json')
    old = control['content_ref'][13:]
    launch = json.loads(raw_cas(root,control))
    launch[field] = {'wrong':'executor'} if field=='binding' else 99 if field=='attempt_number' else 'wrong-selected-checkpoint'
    raw = canonical_bytes(launch)
    control.update(put_cas(root,raw))
    projection = next(x for x in admissions if x['kind']=='control' and x['id']==attempt['attempt_id'] and x['name']=='launch.json')['projection']
    (root/projection['path']).write_bytes(raw)
    projection.update(sha256=h(raw),byte_count=len(raw))
    def change(db):
        rechain(db)
        encoded=canonical_bytes(member['membership'])
        db.execute('UPDATE events SET payload_json=?,payload_sha256=? WHERE seq=?',(encoded.decode(),h(encoded),member['membership_seq']))
        rechain(db)
    mutate_database(root,change)
    retained=read_rows(root,'retained.jsonl')
    retained.append({'kind':'file','role':'diagnostic-interval','path':'blobs/'+h(raw)[:2]+'/'+h(raw),'sha256':h(raw),'byte_count':len(raw)})
    recovery=[x for x in read_rows(root,'recovery.jsonl') if x['sha256']!=old]+[{'sha256':h(raw)}]
    rebind(root,streams={'admissions.jsonl':admissions,'retained.jsonl':retained,'recovery.jsonl':recovery})
    with pytest.raises(independent.SnapshotValidationError,match='launch control disagrees with admitted attempt'):
        independent.verify_snapshot_v5(root)


@pytest.mark.oracle
def test_initial_plan_survives_real_unit_progress(lattice_env):
    from lattice.contracts import RunUnitResultV1
    store=lattice_env['store']
    attempt,_,_,_=fixture_helpers().durable(lattice_env)
    store.finish_run_unit(attempt['run_id'],attempt['attempt_id'],'one',RunUnitResultV1(state='completed',output_sha256=h(b'done')))
    store.start_run_unit(attempt['run_id'],attempt['attempt_id'],'two')
    root=snapshot.create_online_snapshot(store.config.data_root,reason='initial-plan-after-progress')
    assert independent.verify_snapshot_v5(root)['capture_verified']


@pytest.mark.oracle
@pytest.mark.parametrize('kind',['nested-slot','nested-journal-leaf','direct-missing-leaf'])
def test_native_reference_types_follow_real_consumers(lattice_env,tmp_path,kind):
    store=lattice_env['store']
    opaque=store.blobs.put(b'opaque evidence, never JSON proof metadata')
    ref='lattice:blob/'+opaque
    if kind=='nested-slot':
        slot={'user_text':ref}
    else:
        proof={'first':{'request':ref if kind=='direct-missing-leaf' else {'user_text':ref}}}
        slot='lattice:blob/'+store.blobs.put(canonical_bytes(proof))
    with store._connect() as db:
        profile=db.execute('SELECT profile_id FROM provider_profiles LIMIT 1').fetchone()[0]
    store.record_provider_qualification(profile,'b'*64,{'contract_version':'ConversationRecoveryQualification/1.0','evidence_refs':{'completed':slot}},state='failed')
    root=snapshot.create_online_snapshot(store.config.data_root,reason='typed-qualification')
    if kind=='direct-missing-leaf':
        path=root/'blobs'/opaque[:2]/opaque
        path.rename(tmp_path/'held-native-leaf')
        rebind(root,streams={'recovery.jsonl':[x for x in read_rows(root,'recovery.jsonl') if x['sha256']!=opaque],
                            'retained.jsonl':[x for x in read_rows(root,'retained.jsonl') if x['path']!=path.relative_to(root).as_posix()]})
        with pytest.raises(independent.SnapshotValidationError,match='required CAS missing'):
            independent.verify_snapshot_v5(root)
    else:
        before=census(root)
        assert independent.verify_snapshot_v5(root)['capture_verified']
        assert census(root)==before


@pytest.fixture
def withdrawn(lattice_env):
    if independent.SCHEMA_VERSION not in (17, 18):
        pytest.skip('withdrawal construction requires the schema17/18 Store contract')
    from lattice.contracts import ExecutionSubmissionV1
    store=lattice_env['store']
    value=ExecutionSubmissionV1(external_project_key='independent.withdrawal',operation_key='never-executed',
        idempotency_key='independent:withdrawn',actor='fixture',prompt='Exact never-executed request',route=lattice_env['route'])
    request=value.model_dump(mode='json')
    sha=h(canonical_bytes(request))
    store.reserve_external_submission(request,sha)
    result=store.withdraw_external_submission(value.external_project_key,value.operation_key,expected_request_sha256=sha,
        reason='Explicit fixture disposition',authority={'kind':'operator','boundary':'authenticated-local-operator'})
    assert result['state']=='withdrawn' and result['invocation_id'] is None
    pending=value.model_copy(update={'operation_key':'still-reserved','idempotency_key':'independent:reserved'})
    store.reserve_external_submission(pending.model_dump(mode='json'),h(canonical_bytes(pending.model_dump(mode='json'))))
    root=snapshot.create_online_snapshot(store.config.data_root,reason='withdrawal-independent')
    return root,result['receipt']


@pytest.mark.oracle
def test_withdrawn_is_never_executed_across_restore_capture_chain(withdrawn,tmp_path,monkeypatch):
    root,receipt=withdrawn
    before=census(root)
    one=tmp_path/'withdraw-one'
    snapshot.restore_snapshot(root,one)
    second=snapshot.create_online_snapshot(one,reason='withdrawal-inherited')
    two=tmp_path/'withdraw-two'
    snapshot.restore_snapshot(second,two)
    from lattice.store import LatticeStore
    def forbidden(*args,**kwargs): raise AssertionError('producer withdrawal truth called')
    monkeypatch.setattr(LatticeStore,'external_submission_identity',forbidden)
    monkeypatch.setattr(LatticeStore,'withdraw_external_submission',forbidden)
    for saved in (root,second):
        result=independent.verify_snapshot_v5(saved)
        assert result['capture_verified'] and not result['restore_verified']
        assert result['schema_version']==independent.SCHEMA_VERSION and result['withdrawn_external_operations']==1
        assert json.loads((saved/'snapshot.json').read_bytes())['active_work']=={'attempts':0,'runs':0,'commands':0,'imports':0,'leases':0}
    result=check_restored(two)
    assert result['restore_verified'] and not result['capture_verified']
    assert result['receipt_count']==2 and result['withdrawn_external_operations']==1
    with closing(sqlite3.connect(two/'lattice.sqlite3')) as db:
        assert db.execute('SELECT count(*) FROM invocations').fetchone()[0]==0
        assert db.execute('SELECT count(*) FROM external_operations WHERE state=\'reserved\'').fetchone()[0]==1
    assert census(root)==before


@pytest.mark.oracle
@pytest.mark.parametrize('fault,reason',[
    ('request','request identity'),('receipt','receipt identity'),('fence','fence receipt'),
    ('missing_fence','lifecycle/fence order'),('reservation','reservation identity'),
    ('execution','admitted execution evidence'),('row_state','orphan receipt/fence'),
    ('future','unsupported schema'),('check','schema CHECK/definition'),
])
def test_rebound_withdrawal_faults_are_semantic(withdrawn,fault,reason):
    root,receipt=withdrawn
    if fault in ('request','row_state'):
        values={'actor':'forged actor'} if fault=='request' else {'state':'reserved'}
        forge_publication_row(root,'external_operations',"operation_key='never-executed'",values)
        rows=read_rows(root,'admissions.jsonl')
        with closing(sqlite3.connect(root/'lattice.sqlite3')) as db:
            db.row_factory=sqlite3.Row
            actual=dict(db.execute("SELECT * FROM external_operations WHERE operation_key='never-executed'").fetchone())
        for row in rows:
            if row['kind']=='state' and row['table']=='external_operations' and row['key']['operation_key']=='never-executed':
                row.update(row_sha256=h(canonical_bytes(actual)),state=actual['state'])
        rebind(root,streams={'admissions.jsonl':rows})
    else:
        def change(db):
            rechain(db)
            if fault=='future':
                db.execute("INSERT INTO schema_migrations VALUES(19,'20261026T000000')")
            elif fault=='check':
                sql=db.execute("SELECT sql FROM sqlite_master WHERE name='external_operations'").fetchone()[0]
                db.execute(sql.replace('external_operations','external_operations_other',1).replace("'withdrawn'","'withdrawn','unknown-state'"))
                db.execute('INSERT INTO external_operations_other SELECT * FROM external_operations')
                db.execute('DROP TABLE external_operations')
                db.execute('ALTER TABLE external_operations_other RENAME TO external_operations')
            elif fault=='execution':
                # Correctly chain a forged invocation event; absence checks must
                # reject it without needing a successful/active invocation row.
                seq=db.execute('SELECT max(seq)+1 FROM events').fetchone()[0]
                db.execute("INSERT INTO events VALUES(?,? ,NULL,'invocation.sealed','invocation',?,'{}',?,'20261026T000000')",(seq,'evt_planted',receipt['invocation_id'],h(b'{}')))
                db.execute("INSERT INTO append_integrity(stream,source_seq,prev_sha256,entry_sha256,created_at) VALUES('event',?,?,?,'20261026T000000')",(seq,'0'*64,'0'*64))
            else:
                kind={'receipt':'execution-submission.withdrawn','fence':'execution-submission.withdrawal-fence','missing_fence':'execution-submission.withdrawal-fence','reservation':'execution-submission.reserved'}[fault]
                seq,raw=db.execute('SELECT seq,payload_json FROM events WHERE event_type=?',(kind,)).fetchone()
                body=json.loads(raw)
                if fault=='missing_fence': db.execute("UPDATE events SET event_type='planted.missing-fence' WHERE seq=?",(seq,))
                else:
                    body['actor' if fault=='reservation' else 'batch_identity']='wrong-native-identity'
                    if 'receipt_sha256' in body: body['receipt_sha256']=h(canonical_bytes({k:v for k,v in body.items() if k!='receipt_sha256'}))
                    raw=canonical_bytes(body)
                    db.execute('UPDATE events SET payload_json=?,payload_sha256=? WHERE seq=?',(raw.decode(),h(raw),seq))
            rechain(db)
        mutate_database(root,change)
    with pytest.raises(independent.SnapshotValidationError,match=reason):
        independent.verify_snapshot_v5(root)


@pytest.mark.oracle
def test_current_reads_exact_schema16_and_preserves_migration_rows(tmp_path):
    if independent.SCHEMA_VERSION not in (17, 18):
        pytest.skip('cross-version reader requires the schema17/18 bridge')
    source = tmp_path/'schema16-seed'
    command = [sys.executable, str(FROZEN/'tests/fixtures/schema16_seed.py'), str(source)]
    env = {**os.environ, 'PYTHONPATH': str(FROZEN), 'PYTHONDONTWRITEBYTECODE': '1'}
    (tmp_path/'schema16-builder-command.json').write_text(json.dumps(command) + '\n')
    completed = subprocess.run(command, cwd=FROZEN, env=env, capture_output=True, text=True, timeout=180)
    (tmp_path/'schema16-builder.log').write_text(completed.stdout + completed.stderr)
    assert completed.returncode == 0, completed.stdout + completed.stderr
    provenance = json.loads((source/'fixture-provenance.json').read_bytes())
    assert provenance['restore_publications'] == 2
    # Read exact retained generations; mutate only private destination copies.
    before=census(source)
    old_snapshot=next((source/'data/backups').glob('*/snapshot.json')).parent
    assert independent.verify_snapshot_v5(old_snapshot)['schema_version']==16
    assert check_restored(source/'restore-two')['schema_version']==16
    destination=tmp_path/'migrated'
    shutil.copytree(source/'restore-two',destination)
    from lattice import LatticeConfig,LatticeStore
    with closing(sqlite3.connect(destination/'lattice.sqlite3')) as db:
        original=[tuple(x) for x in db.execute('SELECT * FROM external_operations')]
        ledger=[tuple(x) for x in db.execute('SELECT * FROM ledger_changes ORDER BY seq')]
        assert original, 'cross-version preservation requires nonempty original external rows'
    LatticeStore(LatticeConfig(data_root=destination,axisvi_root=None))
    with closing(sqlite3.connect(destination/'lattice.sqlite3')) as db:
        assert [tuple(x) for x in db.execute('SELECT * FROM external_operations')]==original
        assert [tuple(x) for x in db.execute('SELECT * FROM ledger_changes ORDER BY seq')]==ledger
    saved=snapshot.create_online_snapshot(destination,reason='mixed-16-17-history')
    result=independent.verify_snapshot_v5(saved)
    assert result['schema_version']==independent.SCHEMA_VERSION and result['receipt_count']==2
    final=tmp_path/'mixed-restored'
    snapshot.restore_snapshot(saved,final)
    assert check_restored(final)['receipt_count']==3
    assert census(source)==before


def check_restored(root):
    # These test destinations are constructor-sealed standalone images, never
    # live stores. Runtime callers instead supply their own pinned RO handle.
    with closing(sqlite3.connect((root/'lattice.sqlite3').as_uri()+'?mode=ro&immutable=1',uri=True)) as db:
        db.execute('BEGIN')
        return independent.verify_historical_restore(db,root/'blobs',pointer=(root/'acceptance/historical-restore.json').read_bytes())


@pytest.fixture(scope='module')
def restored_seed(tmp_path_factory):
    from lattice import LatticeConfig,LatticeStore,Lattice
    from lattice.conversation_contracts import ConversationCreate,ConversationSend,ConversationSteer
    from lattice.conversations import ConversationStore
    from lattice.conversation_service import ConversationService
    from lattice.contracts import RunUnitResultV1,ProjectCreate,RoleCreate,RoleSessionCreate,ProviderRoute,ExecutionSubmissionV1
    helper=fixture_helpers()
    tmp_path=tmp_path_factory.mktemp('historical-seed')
    config=LatticeConfig(data_root=tmp_path/'data',axisvi_root=None)
    store=LatticeStore(config)
    project=store.create_project(ProjectCreate(title='Independent historical restore',purpose='Planted restore evidence'))
    role=store.create_role(project['project_id'],RoleCreate(name='operator',instructions='Use supplied context',authority_limits=[]))
    session=store.create_role_session(RoleSessionCreate(project_id=project['project_id'],role_id=role['role_id'],label='independent'))
    env={'config':config,'store':store,'lattice':Lattice(store),'project':project,'role':role,'session':session,'route':ProviderRoute(provider='openai',model='gpt-5.6-sol',harness='codex',effort='high')}
    external=ExecutionSubmissionV1(external_project_key='independent.migration',operation_key='retained-reservation',
        idempotency_key='independent:migration',actor='fixture',prompt='Exact reservation survives table rebuild',route=env['route'])
    request=external.model_dump(mode='json')
    store.reserve_external_submission(request,h(canonical_bytes(request)))
    conversations=ConversationStore(env['store'])
    conversation=conversations.create(ConversationCreate(project_id=env['project']['project_id'],title='independent history',owning_task_ref='task:independent',route=env['route'],idempotency_key='independent-history-create'))
    identity=conversation['conversation_id']
    conversations.send(identity,ConversationSend(expected_revision=1,idempotency_key='independent-complete-send',prompt='Completed exact round'))
    invocation=ConversationService(env['store']).seal(identity)
    completed=env['store'].create_attempt(invocation['invocation_id'],'independent-completed-attempt','synthetic-boot',2**31)
    env['store'].mark_attempt_running(completed['attempt_id'])
    env['store'].finish_successful_attempt(completed['attempt_id'],response='Immutable completed result λ',artifacts=[],journal_path='synthetic-completed',runtime_receipt={})
    conversations.send(identity,ConversationSend(expected_revision=conversations.get(identity)['revision'],idempotency_key='independent-pending-send',prompt='Exact pending request λ'))
    conversations.steer(identity,ConversationSteer(expected_revision=conversations.get(identity)['revision'],idempotency_key='independent-steering',content='Exact retained correction λ'))
    pa,_,_,_=helper.provider(env)
    ra,_,_,_=helper.durable(env)
    env['store'].finish_run_unit(ra['run_id'],ra['attempt_id'],'one',RunUnitResultV1(state='completed',output_sha256=h(b'completed-one')))
    env['store'].start_run_unit(ra['run_id'],ra['attempt_id'],'two')
    first=snapshot.create_online_snapshot(env['config'].data_root,reason='independent-first')
    one=tmp_path/'restore-one'
    snapshot.restore_snapshot(first,one)
    config=LatticeConfig(data_root=one,axisvi_root=None)
    store=LatticeStore(config)
    second_env={**env,'config':config,'store':store,'lattice':Lattice(store)}
    second_attempt,_,_,_=helper.durable(second_env,label='independent-second-active',empty=True)
    second=snapshot.create_online_snapshot(one,reason='independent-second')
    two=tmp_path/'restore-two'
    snapshot.restore_snapshot(second,two)
    return {'first':first,'second':second,'one':one,'two':two,'provider':pa,'durable':ra,'second_attempt':second_attempt,'conversation':identity}


@pytest.fixture
def restore_chain(restored_seed,tmp_path):
    result=dict(restored_seed)
    for name in ('first','second','one','two'):
        result[name]=tmp_path/name
        shutil.copytree(restored_seed[name],result[name])
    return result


@pytest.mark.oracle
def test_real_historical_chain_independent_and_source_immutable(restore_chain,monkeypatch):
    from lattice import historical_restore,recovery_references
    chain=restore_chain
    roots=[chain[x] for x in ('first','second','one','two')]
    before=[census(root) for root in roots]
    def forbidden(*args,**kwargs):
        raise AssertionError('constructor truth called by independent restore validator')
    for module,names in ((historical_restore,('check_boundary','iter_receipt_references','receipt_blob_dependencies')),
                         (snapshot,('verify_snapshot',)),(snapshot_capture,('admission_rows','verify_online_snapshot')),
                         (recovery_references,('iter_referenced_blob_digests','referenced_blob_digests'))):
        for name in names: monkeypatch.setattr(module,name,forbidden)
    for _ in range(2):
        result=check_restored(chain['two'])
        assert result['restore_verified'] and result['capture_verified'] is False
        assert result['receipt_count']==2 and result['through_seq']>0
        assert len(result['destination_rows_sha256'])==64
        captured=independent.verify_snapshot_v5(chain['second'])
        assert captured['capture_verified'] and captured['restore_verified'] is False
        assert captured['receipt_count']==1 and captured['inherited_receipts_verified']
    assert [census(root) for root in roots]==before


def put_cas(root,raw):
    descriptor={'content_ref':'lattice:blob/'+h(raw),'byte_count':len(raw)}
    path=root/'blobs'/h(raw)[:2]/h(raw)
    path.parent.mkdir(parents=True,exist_ok=True)
    path.write_bytes(raw)
    return descriptor


def raw_cas(root,descriptor):
    ref=descriptor['content_ref'][13:]
    return (root/'blobs'/ref[:2]/ref).read_bytes()


def rechain(db):
    # Test-only construction: recompute every append hash after an intentional
    # semantic fault. A stale enclosing digest cannot kill these mutants.
    for name, in db.execute("SELECT name FROM sqlite_master WHERE type='trigger' AND tbl_name IN ('events','ledger_changes','append_integrity')").fetchall():
        db.execute('DROP TRIGGER "'+name+'"')
    columns={'event':('events',('seq','event_id','project_id','event_type','subject_type','subject_id','payload_json','payload_sha256','occurred_at')),
             'ledger-change':('ledger_changes',('seq','change_id','table_name','operation','primary_key_json','row_json','occurred_at'))}
    previous='0'*64
    for seq,kind,source in db.execute('SELECT seq,stream,source_seq FROM append_integrity ORDER BY seq').fetchall():
        table,names=columns[kind]
        values=db.execute('SELECT '+','.join(names)+' FROM '+table+' WHERE seq=?',(source,)).fetchone()
        value=h(canonical_bytes([kind,previous,*values]))
        db.execute('UPDATE append_integrity SET prev_sha256=?,entry_sha256=? WHERE seq=?',(previous,value,seq))
        previous=value


def forge_receipt(root,change):
    pointer_path=root/'acceptance/historical-restore.json'
    reference=json.loads(pointer_path.read_bytes())
    body=json.loads(raw_cas(root,reference))
    change(body)
    body['generated_object']['sources']=[{'ref':body['sources'][name]['content_ref'],'revision':None,'sha256':body['sources'][name]['content_ref'][13:]} for name in independent.RESTORE_SOURCES if name in body['sources']]
    new=put_cas(root,canonical_bytes(body))
    reference.update(new)
    raw=canonical_bytes({k:v for k,v in reference.items() if k!='event_seq'})
    with closing(sqlite3.connect(root/'lattice.sqlite3')) as db:
        rechain(db)
        db.execute('UPDATE events SET payload_json=?,payload_sha256=? WHERE seq=?',(raw.decode(),h(raw),reference['event_seq']))
        rechain(db)
        db.commit()
    pointer_path.write_bytes(canonical_bytes(reference))
    assert json.loads(raw_cas(root,reference))==body


def forge_publication_row(root,table,where,values):
    with closing(sqlite3.connect(root/'lattice.sqlite3')) as db:
        db.create_function('lattice_replaying',0,lambda:1)
        db.create_function('lattice_stamp',0,lambda:'20261026T000000')
        db.create_function('lattice_integrity_hash',-1,lambda *args:h(canonical_bytes(list(args))))
        rechain(db)
        for name, in db.execute("SELECT name FROM sqlite_master WHERE type='trigger' AND tbl_name=?",(table,)).fetchall():
            db.execute('DROP TRIGGER "'+name+'"')
        db.execute('UPDATE '+table+' SET '+','.join(k+'=?' for k in values)+' WHERE '+where,tuple(values.values()))
        for seq,raw in db.execute('SELECT seq,row_json FROM ledger_changes WHERE table_name=? AND row_json IS NOT NULL ORDER BY seq DESC',(table,)).fetchall():
            row=json.loads(raw)
            # The fixture picks one uniquely targeted final publication image.
            keys=[r[1] for r in db.execute('PRAGMA table_info('+table+')') if r[5]]
            actual=db.execute('SELECT '+','.join(keys)+' FROM '+table+' WHERE '+where).fetchone()
            if tuple(row[k] for k in keys)==actual:
                row.update(values)
                db.execute('UPDATE ledger_changes SET row_json=? WHERE seq=?',(canonical_bytes(row).decode(),seq))
                break
        else: raise AssertionError('fault did not reach a publication row')
        rechain(db)
        db.commit()


def forge_later_row(root,table,where,values):
    """Keep the original prefix exact, append a real tracked wrong mutation."""
    with closing(sqlite3.connect(root/'lattice.sqlite3')) as db:
        db.create_function('lattice_replaying',0,lambda:0)
        db.create_function('lattice_stamp',0,lambda:'20261026T000000')
        db.create_function('lattice_integrity_hash',-1,lambda *args:h(canonical_bytes(list(args))))
        for name, in db.execute("SELECT name FROM sqlite_master WHERE type='trigger' AND tbl_name=?",(table,)).fetchall():
            if not name.startswith('ledger_'): db.execute('DROP TRIGGER "'+name+'"')
        db.execute('UPDATE '+table+' SET '+','.join(k+'=?' for k in values)+' WHERE '+where,tuple(values.values()))
        db.commit()


@pytest.mark.oracle
@pytest.mark.parametrize('fault,reason',[
    ('missing_source','No such file'),('rebound_manifest','snapshot identity/schema'),
    ('omitted_ancestor','ancestor order/membership'),('duplicate_ancestor','ancestor order/membership'),
    ('cycle_ancestor','ancestor order/membership'),('cursor','finite event cursor'),
    ('future_tail','admission descriptor'),('detachment','detachment changes original row'),
    ('reactivate','detachment changes original row'),('pending','pending/completed record changed'),
    ('completed_result','pending/completed record changed'),('steering','pending/completed record changed'),
    ('event_envelope','event envelope differs'),('source_view','current-view differs'),
])
def test_rebound_historical_faults_reach_semantic_checks(restore_chain,tmp_path,fault,reason):
    root=restore_chain['two']
    pointer=json.loads((root/'acceptance/historical-restore.json').read_bytes())
    body=json.loads(raw_cas(root,pointer))
    if fault=='missing_source':
        descriptor=body['sources']['database']
        ref=descriptor['content_ref'][13:]
        (root/'blobs'/ref[:2]/ref).rename(tmp_path/'held-receipt-source')
    elif fault=='event_envelope':
        with closing(sqlite3.connect(root/'lattice.sqlite3')) as db:
            rechain(db)
            db.execute("UPDATE events SET subject_type='wrong-receipt-authority' WHERE seq=?",(pointer['event_seq'],))
            rechain(db)
            db.commit()
    elif fault=='source_view':
        def change(body):
            source=tmp_path/'wrong-source.sqlite3'
            source.write_bytes(raw_cas(root,body['sources']['database']))
            with closing(sqlite3.connect(source)) as db:
                db.create_function('lattice_replaying',0,lambda:1)
                db.create_function('lattice_stamp',0,lambda:'20261026T000000')
                db.create_function('lattice_integrity_hash',-1,lambda *args:h(canonical_bytes(list(args))))
                db.execute("UPDATE projects SET title='rebound false source view'")
                db.commit()
            raw=source.read_bytes()
            body['sources']['database']=put_cas(root,raw)
            manifest=json.loads(raw_cas(root,body['sources']['manifest']))
            manifest['database'].update(sha256=h(raw),byte_count=len(raw))
            manifest['generated_object']['sources'][0]['sha256']=h(raw)
            body['sources']['manifest']=put_cas(root,canonical_bytes(manifest))
        forge_receipt(root,change)
    elif fault=='rebound_manifest':
        def change(body):
            manifest=json.loads(raw_cas(root,body['sources']['manifest']))
            manifest['generated_object']['artifact_id']='artifact:00000000-0000-0000-0000-000000000000'
            body['sources']['manifest']=put_cas(root,canonical_bytes(manifest))
        forge_receipt(root,change)
    elif fault in ('omitted_ancestor','duplicate_ancestor','cycle_ancestor'):
        def change(body):
            rows=[json.loads(x) for x in raw_cas(root,body['sources']['ancestors']).splitlines()]
            assert len(rows)==1
            if fault=='omitted_ancestor': rows=[]
            elif fault=='duplicate_ancestor': rows=rows*2
            else: rows=[pointer]
            body['sources']['ancestors']={**put_cas(root,b''.join(canonical_bytes(x)+b'\n' for x in rows)),'item_count':len(rows)}
        forge_receipt(root,change)
    elif fault=='cursor':
        forge_receipt(root,lambda body:body.update(through_seq=body['through_seq']+1))
    elif fault=='future_tail':
        def change(body):
            # Mutate the oldest source's accepted-prefix summary, then bind
            # its manifest and receipt. The validator must reconstruct prefix
            # truth from source events/CAS, never retained raw diagnostic bytes.
            rows=[json.loads(x) for x in raw_cas(root,body['sources']['admissions']).splitlines()]
            row=next(x for x in rows if x['kind']=='channel' and x['channel']=='worker')
            row['admitted_bytes']+=10
            row['projection'].update(byte_count=row['admitted_bytes'],sha256=h(b'future tail'))
            raw=b''.join(canonical_bytes(x)+b'\n' for x in rows)
            body['sources']['admissions']={**put_cas(root,raw),'item_count':len(rows)}
            manifest=json.loads(raw_cas(root,body['sources']['manifest']))
            manifest['streams']['admissions.jsonl'].update(sha256=h(raw),byte_count=len(raw),item_count=len(rows))
            body['sources']['manifest']=put_cas(root,canonical_bytes(manifest))
        forge_receipt(root,change)
    elif fault=='detachment':
        attempt=restore_chain['second_attempt']['attempt_id']
        forge_publication_row(root,'run_attempts',"attempt_id='"+attempt+"'",{'error_text':'wrong historical detachment'})
    elif fault=='reactivate':
        attempt=restore_chain['provider']['attempt_id']
        forge_publication_row(root,'attempts',"attempt_id='"+attempt+"'",{'state':'running'})
    elif fault=='pending':
        forge_later_row(root,'conversation_rounds',"state='needs_attention'",{'request_json':'{"prompt":"rebound pending request"}'})
    elif fault=='completed_result':
        forge_later_row(root,'conversation_rounds',"state='completed'",{'checkpoint_id':None})
    else:
        forge_later_row(root,'conversation_steering','1=1',{'content':'rebound correction'})
    with pytest.raises(independent.SnapshotValidationError,match=reason):
        check_restored(root)


@pytest.mark.oracle
def test_reordered_ancestor_identity_refuses(restore_chain,tmp_path):
    third=snapshot.create_online_snapshot(restore_chain['two'],reason='independent-third')
    destination=tmp_path/'restore-three'
    snapshot.restore_snapshot(third,destination)
    assert check_restored(destination)['receipt_count']==3
    def change(body):
        rows=[json.loads(x) for x in raw_cas(destination,body['sources']['ancestors']).splitlines()]
        assert len(rows)==2
        rows.reverse()
        body['sources']['ancestors']={**put_cas(destination,b''.join(canonical_bytes(x)+b'\n' for x in rows)),'item_count':len(rows)}
    forge_receipt(destination,change)
    with pytest.raises(independent.SnapshotValidationError,match='ancestor order/membership'):
        check_restored(destination)


@pytest.mark.contract
def test_restore_input_boundaries_and_spool_cleanup(restore_chain,tmp_path,monkeypatch):
    root=restore_chain['two']
    before=census(root)
    pointer=(root/'acceptance/historical-restore.json').read_bytes()
    spool=tmp_path/'validator-spool'
    spool.mkdir()
    with closing(sqlite3.connect((root/'lattice.sqlite3').as_uri()+'?mode=ro&immutable=1',uri=True)) as db:
        with pytest.raises(independent.SnapshotValidationError,match='caller-pinned'):
            independent.verify_historical_restore(db,root/'blobs',pointer=pointer)
        db.execute('BEGIN')
        with pytest.raises(independent.SnapshotValidationError,match='resource limit'):
            independent.verify_historical_restore(db,root/'blobs',pointer=pointer,limits=independent.ValidationLimits(document_bytes=128),spool_directory=spool)
        assert list(spool.iterdir())==[]
        rebound=json.loads(pointer)
        rebound['artifact_id']='artifact:00000000-0000-0000-0000-000000000000'
        with pytest.raises(independent.SnapshotValidationError,match='pointer missing/rebound'):
            independent.verify_historical_restore(db,root/'blobs',pointer=canonical_bytes(rebound))
        monkeypatch.setattr(independent,'SCHEMA_VERSION',19)
        with pytest.raises(independent.SnapshotValidationError,match='limited to schemas 16, 17 and 18'):
            independent.verify_historical_restore(db,root/'blobs',pointer=pointer)
    assert census(root)==before


@pytest.fixture
def captured(lattice_env):
    helper = fixture_helpers()
    provider = helper.provider(lattice_env)
    durable = helper.durable(lattice_env)
    empty_provider = helper.provider(lattice_env,label='empty',empty=True)
    empty_durable = helper.durable(lattice_env,label='empty-durable',empty=True)
    root = snapshot.create_online_snapshot(lattice_env['config'].data_root,reason='independent-v5')
    return root,provider,durable,empty_provider,empty_durable


@pytest.mark.oracle
def test_real_capture_independent_no_shared_certifiers_read_only(captured,monkeypatch):
    root,provider,durable,*_ = captured
    before = census(root)
    def forbidden(*args,**kwargs):
        raise AssertionError('shared truth implementation called')
    monkeypatch.setattr(snapshot,'verify_snapshot',forbidden)
    monkeypatch.setattr(snapshot_capture,'verify_online_snapshot',forbidden)
    monkeypatch.setattr(snapshot_capture,'admission_rows',forbidden)
    monkeypatch.setattr(snapshot_capture,'historical_state_rows',forbidden)
    import lattice.recovery_references as refs
    monkeypatch.setattr(refs,'iter_referenced_blob_digests',forbidden)
    monkeypatch.setattr(refs,'referenced_blob_digests',forbidden)
    from lattice.store import LatticeStore
    monkeypatch.setattr(LatticeStore,'_verify_integrity_chain',forbidden)
    monkeypatch.setattr(LatticeStore,'_verify_current_views_against_change_ledger',forbidden)
    for _ in range(2):
        result = independent.verify_snapshot_v5(root)
        assert result['capture_verified'] and result['restore_verified'] is False
        assert result['admission_row_count'] > 0 and result['required_object_count'] > 0
        assert result['receipt_extension_inputs']
    assert census(root) == before
    for attempt,_,expected,_ in (provider,durable):
        namespace = 'provider' if attempt == provider[0] else 'durable'
        for channel,raw in expected.items():
            assert (root/'recovery-journals'/namespace/attempt['attempt_id']/'channels'/(h(channel.encode())+'.log')).read_bytes() == raw


@pytest.mark.oracle
@pytest.mark.parametrize('fault,reason',[
    ('current_view','current-view differs'),('append','append source/hash'),
    ('missing_object','required CAS missing'),('truncated_prefix','admission descriptor'),
    ('substituted_prefix','admission descriptor'),('future_tail','canonical projection'),
    ('sequence_gap','worker sequence'),('migration','migration history'),
    ('undeclared_channel','undeclared/wrong-role'),('sidecar_identity','sidecar source'),
])
def test_fully_rebound_fault_reaches_independent_claim(captured,tmp_path,fault,reason):
    root,provider,durable,*_ = captured
    admissions = read_rows(root,'admissions.jsonl')
    if fault == 'current_view':
        mutate_database(root,lambda db:db.execute("UPDATE projects SET title='validly rebound false view'"))
    elif fault == 'append':
        def corrupt(db):
            db.execute('DROP TRIGGER append_integrity_no_update')
            db.execute("UPDATE append_integrity SET entry_sha256=? WHERE seq=(SELECT max(seq) FROM append_integrity)",('f'*64,))
        mutate_database(root,corrupt)
    elif fault == 'migration':
        mutate_database(root,lambda db:db.execute("INSERT INTO schema_migrations VALUES(0,'20261026T000000')"))
    elif fault == 'missing_object':
        raw = provider[2]['stdout']
        ref = h(raw)
        path = root/'blobs'/ref[:2]/ref
        path.rename(tmp_path/'held-required-object')
        retained = [x for x in read_rows(root,'retained.jsonl') if x['path'] != path.relative_to(root).as_posix()]
        recovery = [x for x in read_rows(root,'recovery.jsonl') if x['sha256'] != ref]
        rebind(root,streams={'retained.jsonl':retained,'recovery.jsonl':recovery})
    elif fault in ('truncated_prefix','substituted_prefix'):
        row = next(x for x in admissions if x['kind'] == 'chunk' and x['channel'] == 'stdout')
        if fault == 'truncated_prefix':
            admissions.remove(row)
        else:
            row['receipt']['content_ref'] = 'lattice:blob/' + h(b'future wrong bytes')
        rebind(root,streams={'admissions.jsonl':admissions})
    elif fault == 'future_tail':
        row = next(x for x in admissions if x['kind']=='channel' and x['id']==provider[0]['attempt_id'] and x['channel']=='stdout')
        raw = provider[2]['stdout'] + b'FUTURE RAW TAIL'
        (root/row['projection']['path']).write_bytes(raw)
        row['projection'].update(sha256=h(raw),byte_count=len(raw))
        row['admitted_bytes'] = len(raw)
        rebind(root,streams={'admissions.jsonl':admissions})
    else:
        # Rehash the entire append chain so admission checks, not stale hashes,
        # must reject deliberately inconsistent accepted receipts.
        def corrupt_receipt(db):
            for trigger, in db.execute("SELECT name FROM sqlite_master WHERE type='trigger' AND tbl_name IN ('events','append_integrity')").fetchall():
                db.execute('DROP TRIGGER "'+trigger+'"')
            kind = 'durable-run-attempt.worker-admitted' if fault == 'sequence_gap' else 'attempt.chunk'
            identity = durable[0]['attempt_id'] if fault == 'sequence_gap' else provider[0]['attempt_id']
            rows = db.execute('SELECT seq,payload_json FROM events WHERE event_type=? AND subject_id=? ORDER BY seq',(kind,identity)).fetchall()
            seq,raw = next((s,r) for s,r in rows if fault != 'sidecar_identity' or json.loads(r)['channel'].startswith('sidecar:'))
            value = json.loads(raw)
            if fault == 'sequence_gap': value['worker_sequence']=2
            elif fault == 'undeclared_channel': value['channel']='undeclared'
            else: value['source']={'device':-1,'inode':42}
            raw = canonical_bytes(value)
            db.execute('UPDATE events SET payload_json=?,payload_sha256=? WHERE seq=?',(raw.decode(),h(raw),seq))
            chain_columns={'event':('events',('seq','event_id','project_id','event_type','subject_type','subject_id','payload_json','payload_sha256','occurred_at')),'ledger-change':('ledger_changes',('seq','change_id','table_name','operation','primary_key_json','row_json','occurred_at'))}
            previous='0'*64
            for aseq,stream,source in db.execute('SELECT seq,stream,source_seq FROM append_integrity ORDER BY seq').fetchall():
                table,columns=chain_columns[stream]
                values=db.execute('SELECT '+','.join(columns)+' FROM '+table+' WHERE seq=?',(source,)).fetchone()
                expected=h(canonical_bytes([stream,previous,*values]))
                db.execute('UPDATE append_integrity SET prev_sha256=?,entry_sha256=? WHERE seq=?',(previous,expected,aseq))
                previous=expected
        mutate_database(root,corrupt_receipt)
        # Keep the admission copy of the altered receipt consistent with SQLite.
        with closing(sqlite3.connect(root/'lattice.sqlite3')) as db:
            for row in admissions:
                if row['kind']=='chunk':
                    row['receipt']=json.loads(db.execute('SELECT payload_json FROM events WHERE seq=?',(row['event_seq'],)).fetchone()[0])
        rebind(root,streams={'admissions.jsonl':admissions})
    with pytest.raises(independent.SnapshotValidationError,match=reason):
        independent.verify_snapshot_v5(root)


@pytest.mark.contract
def test_resource_limits_are_visible_and_spool_is_scoped(captured,tmp_path):
    root,*_=captured
    before=census(root)
    spool=tmp_path/'private-spool'
    spool.mkdir()
    with pytest.raises(independent.SnapshotValidationError,match='resource limit'):
        independent.verify_snapshot_v5(root,limits=independent.ValidationLimits(document_bytes=128),spool_directory=spool)
    assert list(spool.iterdir()) == []
    assert census(root) == before


@pytest.mark.contract
@pytest.mark.parametrize('extra',[0,1])
def test_worker_body_limit_plus_lf_at_full_independent_boundary(lattice_env,extra):
    helper=fixture_helpers()
    attempt,_,_,_=helper.durable(lattice_env,label='exact-frame',empty=True)
    root=snapshot.create_online_snapshot(lattice_env['config'].data_root,reason='exact-frame-base')
    base={'contract_version':'DurableRunWorkerEvent/1.0','event_type':'resource','sequence':1,'monotonic_ns':1,'metrics':{'x':''}}
    base['metrics']['x']='a'*(MAX_WORKER_EVENT_BYTES-len(canonical_bytes(base))+extra)
    raw=canonical_bytes(base)+b'\n'
    assert len(raw) == MAX_WORKER_EVENT_BYTES+1+extra
    store=lattice_env['store']
    ref=store.blobs.put(raw)
    evidence={'attempt_id':attempt['attempt_id'],'content_ref':'lattice:blob/'+ref,'byte_count':len(raw),'worker_sequence':1,'raw_offset':0}
    if extra == 0:
        # Real Store admission, including semantic resource-event validation.
        store.record_run_progress_event(attempt['attempt_id'],kind='resource',payload={'worker_sequence':1,'monotonic_ns':1,'metrics':base['metrics']},evidence=evidence)
    else:
        # Deliberately forge a chain-consistent invalid receipt. The real
        # admission refuses this frame; independent capture validation must too.
        from lattice.store import LatticeConflict
        with pytest.raises((LatticeConflict,ValueError)):
            store.record_run_progress_event(attempt['attempt_id'],kind='resource',payload={'worker_sequence':1,'monotonic_ns':1,'metrics':base['metrics']},evidence=evidence)
        store.record_event(project_id=lattice_env['project']['project_id'],event_type='durable-run-attempt.worker-admitted',subject_type='durable-run-attempt',subject_id=attempt['attempt_id'],payload={**evidence,'contract_version':'RunWorkerAdmission/1.0','event_type':'resource','result':'planted-invalid'})
    # The frozen capture has a separately owned exact-limit false refusal.
    # Extend its ordinary valid candidate independently from the real sealed
    # Store, without patching its constructor or sharing its interpreter.
    with store._connect() as source, closing(sqlite3.connect(root/'lattice.sqlite3')) as target:
        source.backup(target)
        target.execute('PRAGMA journal_mode=DELETE')
        event_seq,payload=target.execute("SELECT seq,payload_json FROM events WHERE event_type='durable-run-attempt.worker-admitted' AND subject_id=?",(attempt['attempt_id'],)).fetchone()
        ceiling=target.execute('SELECT max(seq) FROM events').fetchone()[0]
    receipt=json.loads(payload)
    blob=root/'blobs'/ref[:2]/ref
    blob.parent.mkdir(exist_ok=True,parents=True)
    blob.write_bytes(raw)
    blob.chmod(0o600)
    admissions=[]
    for row in read_rows(root,'admissions.jsonl'):
        if 'through_seq' in row: row['through_seq']=ceiling
        if row['kind']=='channel' and row['channel']=='worker':
            admissions.append({'kind':'chunk','table':'run_attempts','id':attempt['attempt_id'],'channel':'worker','event_seq':event_seq,'offset':0,'receipt':receipt})
            (root/row['projection']['path']).write_bytes(raw)
            row['projection'].update(sha256=ref,byte_count=len(raw))
            row.update(admitted_bytes=len(raw),worker_sequence=1,raw_end=len(raw))
        if row['kind']=='attempt-boundary':
            row['stream_prefixes']['worker']=len(raw)
            row['worker_event_count']=1
        admissions.append(row)
    retained=read_rows(root,'retained.jsonl')
    retained.append({'path':blob.relative_to(root).as_posix(),'kind':'file','role':'diagnostic-interval','sha256':ref,'byte_count':len(raw),'source_identity':[str(x) for x in (blob.stat().st_dev,blob.stat().st_ino,len(raw),blob.stat().st_mtime_ns,blob.stat().st_ctime_ns)],'observed_at':'20261026T000000','completed_at':'20261026T000000'})
    recovery=read_rows(root,'recovery.jsonl')+[{'sha256':ref}]
    rebind(root,streams={'admissions.jsonl':admissions,'retained.jsonl':retained,'recovery.jsonl':recovery})
    if extra:
        with pytest.raises(independent.SnapshotValidationError,match='worker frame body/LF bound'):
            independent.verify_snapshot_v5(root)
    else:
        before=census(root)
        assert independent.verify_snapshot_v5(root)['capture_verified']
        assert census(root)==before


@pytest.fixture(scope='module')
def clock_capture(tmp_path_factory):
    from lattice import LatticeConfig, LatticeStore
    root = tmp_path_factory.mktemp('clock-capture')
    config = LatticeConfig(data_root=root/'data', axisvi_root=None)
    LatticeStore(config)
    saved = snapshot.create_online_snapshot(config.data_root, reason='independent-seal-clock')
    assert independent.verify_snapshot_v5(saved)['capture_verified']
    return saved


@pytest.mark.contract
def test_packaged_and_legacy_callables_share_identity():
    from lattice import snapshot_verification as packaged
    assert independent is packaged
    for name in ('verify_snapshot_v5', 'verify_historical_restore', 'ValidationLimits', 'SnapshotValidationError'):
        assert getattr(independent, name) is getattr(packaged, name)
    assert packaged.verify_snapshot_v5.__module__ == 'lattice.snapshot_verification'


@pytest.mark.oracle
@pytest.mark.parametrize('epoch,utc', [(1, '19700101T000001Z+00'),
                                     (1700000000.875, '20231114T221320Z+00')])
def test_seal_clock_exact_utc_and_basis(clock_capture, tmp_path, epoch, utc):
    root = tmp_path/'capture'
    shutil.copytree(clock_capture, root)
    before = census(clock_capture)
    manifest = json.loads((root/'snapshot.json').read_bytes())
    manifest['capture'].update(sealed_epoch=epoch, sealed_at_utc=utc,
        sealed_at='19000101T000000', sealed_clock_basis='planted clock basis; no age guarantee')
    raw = canonical_bytes(manifest)
    (root/'snapshot.json').write_bytes(raw)
    result = independent.verify_snapshot_v5(root)
    assert result['sealed_epoch'] == epoch and result['sealed_at_utc'] == utc
    assert result['sealed_at'] == '19000101T000000'
    assert result['sealed_clock_basis'] == result['age_basis'] == 'planted clock basis; no age guarantee'
    assert result['seal_clock_status'] == 'epoch-utc-consistent'
    assert result['manifest_sha256'] == h(raw)
    assert census(clock_capture) == before


@pytest.mark.oracle
@pytest.mark.parametrize('fault', ['missing_epoch', 'missing_utc', 'null_epoch', 'null_utc',
    'zero', 'negative', 'bool', 'text_epoch', 'overflow', 'utc_mismatch', 'offset', 'fractional_utc'])
def test_seal_clock_only_faults_rejected(clock_capture, tmp_path, fault):
    root = tmp_path/'capture'
    shutil.copytree(clock_capture, root)
    manifest = json.loads((root/'snapshot.json').read_bytes())
    capture = manifest['capture']
    capture.update(sealed_epoch=1700000000.875, sealed_at_utc='20231114T221320Z+00')
    if fault == 'missing_epoch': capture.pop('sealed_epoch')
    elif fault == 'missing_utc': capture.pop('sealed_at_utc')
    elif fault == 'null_epoch': capture['sealed_epoch'] = None
    elif fault == 'null_utc': capture['sealed_at_utc'] = None
    elif fault in ('zero', 'negative', 'bool', 'text_epoch', 'overflow'):
        capture['sealed_epoch'] = {'zero': 0, 'negative': -1, 'bool': True, 'text_epoch': '1700000000', 'overflow': 1e100}[fault]
    else:
        capture['sealed_at_utc'] = {'utc_mismatch': '20231114T221321Z+00',
            'offset': '20231114T221320Z+01', 'fractional_utc': '20231114T221320.875Z+00'}[fault]
    # Only capture clock claims change; all database/stream/outer bindings stay valid.
    (root/'snapshot.json').write_bytes(canonical_bytes(manifest))
    with pytest.raises(independent.SnapshotValidationError, match='seal epoch/UTC'):
        independent.verify_snapshot_v5(root)


@pytest.mark.oracle
@pytest.mark.parametrize('epoch', [float('nan'), float('inf'), float('-inf'), 10**1000])
def test_seal_clock_nonfinite_and_unrepresentable_refuse(epoch):
    # Nonfinite numbers cannot enter canonical manifests; exercise the independent
    # clock predicate too, without weakening the JSON boundary to reach it.
    with pytest.raises(independent.SnapshotValidationError, match='seal epoch/UTC'):
        independent.capture_clock({'sealed_epoch': epoch, 'sealed_at_utc': '20231114T221320Z+00'})


@pytest.mark.contract
@pytest.mark.parametrize('basis', [None, 'retained historical local clock'])
def test_legacy_seal_keeps_bytes_and_unknown_age(clock_capture, tmp_path, basis):
    root = tmp_path/'legacy'
    shutil.copytree(clock_capture, root)
    manifest = json.loads((root/'snapshot.json').read_bytes())
    capture = manifest['capture']
    capture.pop('sealed_epoch')
    capture.pop('sealed_at_utc')
    if basis is None: capture.pop('sealed_clock_basis')
    else: capture['sealed_clock_basis'] = basis
    capture['sealed_at'] = '20200101T120000'
    (root/'snapshot.json').write_bytes(canonical_bytes(manifest))
    before = census(root)
    result = independent.verify_snapshot_v5(root)
    assert result['sealed_epoch'] is None and result['sealed_at_utc'] is None
    assert result['seal_clock_status'] == 'legacy-unknown'
    assert result['age_basis'] == 'legacy local timestamp; epoch/timezone unknown'
    assert result['sealed_clock_basis'] == basis and result['sealed_at'] == '20200101T120000'
    assert census(root) == before


@pytest.mark.oracle
def test_schema16_builder_rejects_unbound_grammar(tmp_path, monkeypatch):
    from lattice import store
    spec = importlib.util.spec_from_file_location('schema16_fixture', FROZEN/'tests/fixtures/schema16_seed.py')
    builder = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(builder)
    monkeypatch.setattr(store, 'DDL', store.DDL + '\n-- unexpected grammar')
    with pytest.raises(RuntimeError, match='grammar differs from retained provenance'):
        builder.build(tmp_path/'must-not-be-built')
    assert not (tmp_path/'must-not-be-built').exists()


@pytest.mark.contract
def test_compatibility_cli_capture_restore_and_failure(clock_capture, tmp_path):
    script = FROZEN/'ops/verify_snapshot_v5.py'
    env = {**os.environ, 'PYTHONPATH': str(FROZEN), 'PYTHONDONTWRITEBYTECODE': '1'}
    destination = tmp_path/'restored'
    snapshot.restore_snapshot(clock_capture, destination)
    cases = [('capture', str(clock_capture)), ('restore', str(destination/'lattice.sqlite3'),
        '--blobs', str(destination/'blobs'), '--pointer', str(destination/'acceptance/historical-restore.json'))]
    before = census(destination)
    for args in cases:
        result = subprocess.run([sys.executable, str(script), *args], cwd=tmp_path,
            env=env, capture_output=True, text=True, timeout=30)
        assert result.returncode == 0, result.stderr
        findings = json.loads(result.stdout)
        assert findings['capture_verified'] == (args[0] == 'capture')
        assert findings['restore_verified'] == (args[0] == 'restore')
    assert census(destination) == before
    bad = subprocess.run([sys.executable, str(script), 'capture', str(tmp_path/'absent')],
        cwd=tmp_path, env=env, capture_output=True, text=True, timeout=30)
    assert bad.returncode == 1 and 'snapshot root redirected/missing' in bad.stderr


@pytest.mark.oracle
@pytest.mark.parametrize('kind', ['mismatch', 'legacy', 'consistent'])
def test_inherited_source_clock_checks_and_findings(clock_capture, tmp_path, kind):
    root = tmp_path/'restore'
    snapshot.restore_snapshot(clock_capture, root)
    def change(body):
        manifest = json.loads(raw_cas(root, body['sources']['manifest']))
        capture = manifest['capture']
        if kind == 'legacy':
            capture.pop('sealed_epoch')
            capture.pop('sealed_at_utc')
        else:
            capture.update(sealed_epoch=1700000000.875, sealed_at_utc='20231114T221320Z+00')
            if kind == 'mismatch': capture['sealed_at_utc'] = '20231114T221321Z+00'
        body['sources']['manifest'] = put_cas(root, canonical_bytes(manifest))
    forge_receipt(root, change)
    if kind == 'mismatch':
        with pytest.raises(independent.SnapshotValidationError, match='seal epoch/UTC differs'):
            check_restored(root)
    else:
        findings = check_restored(root)
        assert findings['restore_verified'] and not findings['capture_verified']
        clock = findings['latest_source_clock']
        assert clock['seal_clock_status'] == ('legacy-unknown' if kind == 'legacy' else 'epoch-utc-consistent')
        assert clock['sealed_epoch'] == (None if kind == 'legacy' else 1700000000.875)


@pytest.mark.oracle
@pytest.mark.parametrize('fault', [None, 'unobserved', 'rebound-content'])
def test_historical_ancestry_from_observed_bytes_and_scoped_borrows(restore_chain, tmp_path, fault):
    from contextlib import contextmanager
    from tempfile import TemporaryDirectory

    from lattice import diagnostics
    from lattice.recovery_references import iter_referenced_blob_digests
    from lattice.snapshot_verification import ObservedRecoveryCAS

    root = restore_chain['two']
    baseline = check_restored(root)
    with closing(sqlite3.connect((root/'lattice.sqlite3').as_uri()+'?mode=ro', uri=True)) as db:
        db.execute('BEGIN')
        baseline_references = list(iter_referenced_blob_digests(db, root/'blobs', spool_directory=tmp_path))
    assert len(baseline_references) > 0
    pointer = (root/'acceptance/historical-restore.json').read_bytes()
    current_receipt = json.loads(pointer)['content_ref'].removeprefix('lattice:blob/')
    archived = tmp_path/'fixture-archive-contents'
    (root/'blobs').rename(archived)
    observed = {}
    for path in archived.glob('*/*'):
        raw = path.read_bytes()
        observed[path.name] = (h(raw), len(raw))
    if fault == 'unobserved':
        observed.pop(current_receipt)

    active = set()
    requested = set()

    @contextmanager
    def borrow(sha):
        requested.add(sha)
        with TemporaryDirectory(dir=tmp_path, prefix='cas-lease-') as home:
            member = Path(home)/'borrowed'
            raw = (archived/sha[:2]/sha).read_bytes()
            if fault == 'rebound-content' and sha == current_receipt:
                body = json.loads(raw)
                body['proof_limit'] = 'different explanatory text'
                raw = canonical_bytes(body)
            member.write_bytes(raw)
            active.add(member)
            try:
                yield member
            finally:
                active.remove(member)

    cas = ObservedRecoveryCAS(observed.get, borrow)
    with closing(sqlite3.connect((root/'lattice.sqlite3').as_uri()+'?mode=ro&immutable=1', uri=True)) as db:
        db.execute('BEGIN')
        if fault is None:
            result = independent.verify_historical_restore(db, root/'blobs', pointer=pointer, cas=cas)
            assert result == baseline
            assert result['receipt_count'] == 2
            with closing(iter_referenced_blob_digests(db, root/'blobs', spool_directory=tmp_path, cas=cas)) as refs:
                assert list(refs) == baseline_references
            with closing(sqlite3.connect(':memory:')) as census:
                assert diagnostics._historical_journals(db, tmp_path/'no-local-data-root', census,
                                                        cas=cas, pointer_bytes=pointer)
            assert set(observed) - requested  # Opaque objects need no individual download.
        else:
            error = {'unobserved': 'missing from completed byte evidence',
                     'rebound-content': 'borrowed historical receipt CAS bytes differ'}[fault]
            with pytest.raises(independent.SnapshotValidationError, match=error):
                independent.verify_historical_restore(db, root/'blobs', pointer=pointer, cas=cas)
    assert not active
    assert not (root/'blobs').exists()
