"""Native fixture checkpoints and independently rejected semantic omissions."""
import hashlib
import json
from pathlib import Path
import sqlite3

import pytest

from lattice import snapshot, snapshot_capture, snapshot_verification
from lattice.repository_backup import RepositoryBackups
from lattice.repository_checkpoint import Checkpoints
from lattice import repository_online as online
from lattice.snapshot_repository import Repository, RepositoryLimits
from ops.source_verification import native_restic
from conftest import completed_invocation
from test_snapshot_active import provider
from test_snapshot_restore_boundary import pending
from test_snapshot_online import rewrite_stream


def test_online_native_reuse_interruption_and_source_free_recovery(lattice_env,tmp_path,monkeypatch):
    def checkpoint(phase, **values):
        with (tmp_path/'composition-assertions.jsonl').open('a') as log:
            log.write(json.dumps({'phase':phase,**values})+'\n')
    env = lattice_env
    completed_invocation(env,'Old exact question','Old exact completed answer')
    conversation,sent = pending(env)
    attempt,journal,prefixes,controls = provider(env)
    root = env['config'].data_root
    diagnostic = root/'model-runs/version'
    diagnostic.write_bytes(b'first')
    saved = snapshot.create_online_snapshot(root,reason='native-online-baseline')
    repo = Repository.initialize(tmp_path/'repo',tmp_path/'kit',tmp_path/'control',
        binary=native_restic(),
        limits=RepositoryLimits(batch_bytes=8*1024*1024,large_file_bytes=32*1024*1024,command_seconds=45,min_free_bytes=1024))
    backend = Checkpoints(repo)
    try:
        baseline = RepositoryBackups(backend).import_snapshot('baseline',saved)
        old_digest = hashlib.sha256(b'Old exact completed answer').hexdigest()
        old_name = 'blobs/'+old_digest[:2]+'/'+old_digest
        old_leaf = backend.lookup(backend.load(baseline['snapshot'])['namespace'],old_name)
        assert old_leaf is not None
        # Old opaque payload is unavailable in the source and may not be read
        # from the native backend. Only its exact prior certificate can work.
        (root/old_name).rename(tmp_path/'opaque-source-unavailable')
        old_stat = diagnostic.stat()
        diagnostic.write_bytes(b'other')
        import os
        os.utime(diagnostic,ns=(old_stat.st_atime_ns,old_stat.st_mtime_ns))
        completed_invocation(env,'New exact question','New exact completed answer')
        ceiling = env['store'].latest_event_seq()
        real_seal = online._Capture.seal
        advanced = []
        def after_seal(self):
            real_seal(self)
            if not advanced:
                env['store'].record_event(project_id=env['project']['project_id'],event_type='fixture.after-seal',
                    subject_type='fixture',subject_id='excluded',payload={'after':'seal'})
                advanced.append(True)
        monkeypatch.setattr(online._Capture,'seal',after_seal)
        real_dump = repo.dump
        def forbid_old(snapshot,relative,**kwargs):
            assert relative != old_leaf['member'], 'opaque old payload was read'
            return real_dump(snapshot,relative,**kwargs)
        monkeypatch.setattr(repo,'dump',forbid_old)
        selected = (repo.control/'selected.json').read_bytes()
        def interrupt(phase,unit):
            if phase == 'before-root' and unit == 'warm':
                raise InterruptedError('planted after completed native admissions')
        repo.fault = interrupt
        limits = snapshot_capture.CaptureLimits(deadline_seconds=300)
        with pytest.raises(InterruptedError,match='completed native'):
            online.create_repository_capture(backend,'warm',root,baseline=baseline['snapshot'],reason='online',limits=limits)
        receipts = {p:p.read_bytes() for p in repo.control.glob('batch-warm-*/receipt.json')}
        assert receipts and (repo.control/'selected.json').read_bytes() == selected
        frozen_root = (repo.control/'checkpoint-warm/checkpoint.json').read_bytes()
        repo.fault = None
        result = online.create_repository_capture(backend,'warm',root,baseline=baseline['snapshot'],reason='online',limits=limits)
        assert all(p.read_bytes()==raw for p,raw in receipts.items())
        assert (repo.control/'checkpoint-warm/checkpoint.json').read_bytes() == frozen_root
        body = backend.load(result['snapshot'])
        assert body['parent'] == baseline['snapshot']
        assert backend.lookup(body['namespace'],old_name) == old_leaf
        assert body['semantic_qualification']['source_conclusion']['through_seq'] == ceiling
        assert env['store'].latest_event_seq() > ceiling
        home = repo.control/'online-warm'
        staging = Path(json.loads((home/'capture.json').read_bytes())['staging'])
        assert not (staging/old_name).exists()
        assert (staging/'model-runs/version').read_bytes() == b'other'
        assert body['semantic_qualification']['source_conclusion']['admission_row_count'] > 0
        # Drop a real accepted stdout chunk, rebound stream/inventory/manifest
        # hashes, and run the independent oracle over the same sparse boundary.
        import shutil
        bad = tmp_path/'omitted-admission'
        shutil.copytree(staging,bad)
        rows = [json.loads(line) for line in (bad/'admissions.jsonl').read_bytes().splitlines()]
        removed = [r for r in rows if r.get('kind')=='chunk' and r.get('channel')=='stdout']
        assert removed
        rewrite_stream(bad,'admissions.jsonl',[r for r in rows if r not in removed])
        inherited = online._Inherited(backend,baseline['snapshot'],home,snapshot_verification.ValidationLimits())
        try:
            with pytest.raises(OSError,match='admission descriptor disagrees'):
                snapshot_verification.verify_snapshot_v5(bad,inherited_cas=inherited,repository_baseline=(backend,baseline['snapshot']))
        finally:
            inherited.db.close()
        # A producer-forged opaque identity cannot be laundered through the
        # sparse verifier, even when the CAS address and all outer hashes look valid.
        with pytest.raises(OSError,match='certificate differs from independent baseline'):
            snapshot_verification.verify_snapshot_v5(staging,
                inherited_cas={old_name:(old_digest,old_leaf['byte_count']+1,0o600)},
                repository_baseline=(backend,baseline['snapshot']))
        checkpoint('warm-and-semantic-rejections', baseline=baseline['snapshot'], warm=result['snapshot'])
        # Actual entrypoint: a current diagnostic cannot become a deletion by
        # omitting it from the proposed complete membership after validation.
        previous = backend.selected()
        real_deletions = online._exact_deletions
        def omit_current(current, inherited, membership):
            membership.db.execute("DELETE FROM membership WHERE path='model-runs/version'")
            return real_deletions(current,inherited,membership)
        with monkeypatch.context() as fault:
            fault.setattr(online,'_exact_deletions',omit_current)
            with pytest.raises(OSError,match='membership omits or changes retained census'):
                online.create_repository_capture(backend,'omittedcurrent',root,baseline=result['snapshot'],reason='omission',limits=limits)
        assert backend.selected() == previous
        checkpoint('actual-current-member-omission-rejected')
        # Actual entrypoint: a forged cached semantic root cannot authorize
        # inheritance even with a self-consistent checkpoint binding.
        from lattice.canonical import canonical_bytes
        forged = json.loads(canonical_bytes(body))
        forged['semantic_qualification']['extra'] = 'untrusted caller assertion'
        backend.db.execute('UPDATE roots SET raw=? WHERE snapshot=?',(canonical_bytes(forged),result['snapshot']))
        try:
            with pytest.raises(OSError,match='cached root differs from exact native'):
                online.create_repository_capture(backend,'forgedauthority',root,baseline=result['snapshot'],reason='forgery',limits=limits)
        finally:
            backend.db.execute('UPDATE roots SET raw=? WHERE snapshot=?',(canonical_bytes(body),result['snapshot']))
        assert backend.selected() == previous
        checkpoint('actual-forged-authority-rejected')
        # A disappeared diagnostic is explicitly removed from the next root.
        diagnostic.rename(tmp_path/'diagnostic-removal-held')
        removed_result = online.create_repository_capture(backend,'removed',root,baseline=result['snapshot'],reason='deletion',limits=limits)
        removed_body = backend.load(removed_result['snapshot'])
        assert removed_body['parent'] == result['snapshot']
        assert backend.lookup(removed_body['namespace'],'model-runs/version') is None
        assert backend.lookup(body['namespace'],'model-runs/version') is not None
        assert backend.lookup(removed_body['namespace'],old_name) == old_leaf
        assert (repo.control/'checkpoint-warm/checkpoint.json').read_bytes() == frozen_root
        checkpoint('exact-removal-published', removed=removed_result['snapshot'], original_epoch=old_leaf['verified_epoch'])
        # Whole-source/catalog loss: fresh controls reconstruct from native roots.
        monkeypatch.setattr(repo,'dump',real_dump)
        saved.rename(tmp_path/'old-backup-unavailable')
        root.rename(tmp_path/'source-unavailable')
        fresh_repo = Repository(repo.path,repo.kit,tmp_path/'fresh-control',limits=repo.limits)
        fresh = Checkpoints(fresh_repo)
        try:
            restored = RepositoryBackups(fresh).restore(result['snapshot'],tmp_path/'raw',tmp_path/'detached')
            assert restored['lattice_detachment_verified'] and restored['conclusion']['restore_verified']
            assert (tmp_path/'raw'/old_name).read_bytes() == b'Old exact completed answer'
            assert (tmp_path/'raw/model-runs/version').read_bytes() == b'other'
            assert (tmp_path/'raw/admissions.jsonl').read_bytes() == (staging/'admissions.jsonl').read_bytes()
            with sqlite3.connect(tmp_path/'raw/lattice.sqlite3') as db:
                assert db.execute('SELECT count(*) FROM conversations WHERE conversation_id=?',(conversation,)).fetchone() == (1,)
                assert db.execute("SELECT count(*) FROM events WHERE event_type='fixture.after-seal'").fetchone() == (0,)
            with sqlite3.connect(tmp_path/'detached/lattice.sqlite3') as db:
                assert db.execute('SELECT state FROM attempts WHERE attempt_id=?',(attempt['attempt_id'],)).fetchone()[0] != 'running'
            admissions = [json.loads(line) for line in (tmp_path/'raw/admissions.jsonl').read_bytes().splitlines()]
            stdout = next(r['projection']['path'] for r in admissions if r.get('kind')=='channel' and r.get('id')==attempt['attempt_id'] and r.get('channel')=='stdout')
            assert (tmp_path/'raw'/stdout).read_bytes() == prefixes['stdout']
            checkpoint('old-root-source-free-recovery', snapshot=result['snapshot'])
            # A separate fresh catalog reconstructs the removal root without
            # borrowing the first restore's reconstructed cache.
            newer_repo = Repository(repo.path,repo.kit,tmp_path/'newer-control',limits=repo.limits)
            newer = Checkpoints(newer_repo)
            try:
                recovered = RepositoryBackups(newer).restore(removed_result['snapshot'],tmp_path/'new-raw',tmp_path/'new-detached')
                assert recovered['lattice_detachment_verified'] and recovered['conclusion']['restore_verified']
                assert not (tmp_path/'new-raw/model-runs/version').exists()
                assert (tmp_path/'new-raw'/old_name).read_bytes() == b'Old exact completed answer'
                assert newer.lookup(newer.load(removed_result['snapshot'])['namespace'],old_name) == old_leaf
                assert newer.load(result['snapshot']) == body
                checkpoint('new-root-source-free-recovery', snapshot=removed_result['snapshot'])
            finally:
                newer.close()
        finally:
            fresh.close()
    finally:
        backend.close()


def test_inheritance_seam_refuses_mutable_certificate(lattice_env,tmp_path):
    saved = snapshot.create_online_snapshot(lattice_env['config'].data_root,reason='invalid-certificate')
    with pytest.raises(OSError,match='independent repository baseline required'):
        snapshot_verification.verify_snapshot_v5(saved,inherited_cas={'model-runs/log':('a'*64,1,0o600)})


def test_native_baseline_authority_rejects_catalog_and_intent_forgeries(tmp_path,monkeypatch):
    from lattice.canonical import canonical_bytes
    payload = tmp_path/'opaque'
    payload.write_bytes(b'opaque prior bytes')
    digest = hashlib.sha256(payload.read_bytes()).hexdigest()
    repo = Repository.initialize(tmp_path/'repo',tmp_path/'kit',tmp_path/'control',
        binary=native_restic(),
        limits=RepositoryLimits(command_seconds=45,min_free_bytes=1024))
    store = Checkpoints(repo)
    try:
        def qualification(body):
            return {'contract_version':'LatticeRepositorySemantics/1.0',
                'validation_binding':{'checkpoint_sha256':hashlib.sha256(canonical_bytes(body)).hexdigest()}}
        first = store.publish('first',[('opaque',payload,digest,payload.stat().st_size)],
            expected={'opaque':(digest,payload.stat().st_size)},qualify=qualification)
        second = store.publish('second',[],baseline=first['snapshot'],
            expected={'opaque':(digest,payload.stat().st_size)},qualify=qualification)
        native = second['snapshot']
        body = store.load(native)
        leaf = store.lookup(body['namespace'],'opaque')
        real_dump,real_run = repo.dump,repo.run
        def metadata_only(snapshot,member,**kwargs):
            assert member != leaf['member'], 'authority check read old opaque payload'
            return real_dump(snapshot,member,**kwargs)
        monkeypatch.setattr(repo,'dump',metadata_only)
        assert snapshot_verification.verified_repository_baseline(store,native) == body
        # A forged cached root with a self-consistent semantic hash is still
        # unauthorized: only the exact native checkpoint can grant inheritance.
        forged = json.loads(canonical_bytes(body))
        forged['semantic_qualification']['extra'] = 'producer assertion'
        store.db.execute('UPDATE roots SET raw=? WHERE snapshot=?',(canonical_bytes(forged),native))
        with pytest.raises(OSError,match='cached root differs from exact native'):
            snapshot_verification.verified_repository_baseline(store,native)
        store.db.execute('UPDATE roots SET raw=? WHERE snapshot=?',(canonical_bytes(body),native))
        store.db.execute('UPDATE locations SET verified=verified+1 WHERE snapshot=? AND member=?',(leaf['snapshot'],leaf['member']))
        with pytest.raises(OSError,match='catalog/native member binding differs'):
            snapshot_verification.verified_repository_baseline(store,native)
        store.db.execute('UPDATE locations SET verified=? WHERE snapshot=? AND member=?',(leaf['verified_epoch'],leaf['snapshot'],leaf['member']))
        wrong = tmp_path/'wrong-native-intent.json'
        intent = json.loads(real_dump(leaf['snapshot'],'batch.json').read_bytes())
        intent['files'][leaf['member']]['byte_count'] += 1
        wrong.write_bytes(canonical_bytes(intent))
        def wrong_intent(snapshot,member,**kwargs):
            if snapshot == leaf['snapshot'] and member == 'batch.json':
                return wrong
            return metadata_only(snapshot,member,**kwargs)
        monkeypatch.setattr(repo,'dump',wrong_intent)
        with pytest.raises(OSError,match='native batch intent differs'):
            snapshot_verification.verified_repository_baseline(store,native)
        monkeypatch.setattr(repo,'dump',metadata_only)
        def missing_ancestor(arguments, **kwargs):
            result = real_run(arguments, **kwargs)
            if arguments == ['snapshots', '--json', '--tag', 'lattice-purpose:data']:
                missing = tmp_path/'native-listing-missing-ancestor.json'
                missing.write_text(json.dumps([r for r in json.loads(result.read_bytes()) if r['id'] != first['snapshot']]))
                return missing
            return result
        monkeypatch.setattr(repo,'run',missing_ancestor)
        with pytest.raises(OSError,match='ancestor missing'):
            snapshot_verification.verified_repository_baseline(store,native)
        monkeypatch.setattr(repo,'run',real_run)
        # A native root can carry a stale/misbound semantic claim. Native
        # storage alone cannot turn it into valid sparse reuse authority.
        bad = store.publish('badqualification',[],baseline=native,
            expected={'opaque':(digest,payload.stat().st_size)},
            qualify=lambda body:{'contract_version':'LatticeRepositorySemantics/1.0',
                'validation_binding':{'checkpoint_sha256':'0'*64}})
        with pytest.raises(OSError,match='semantic qualification checkpoint binding differs'):
            snapshot_verification.verified_repository_baseline(store,bad['snapshot'])
    finally:
        store.close()


def test_exact_removals_require_complete_census_and_recovery_closure():
    from types import SimpleNamespace
    from lattice.repository_backup import _Membership
    with sqlite3.connect(':memory:') as census, sqlite3.connect(':memory:') as inherited, sqlite3.connect(':memory:') as expected:
        census.execute('CREATE TABLE files(path TEXT,kind TEXT,sha256 TEXT,byte_count INTEGER,completed_at TEXT)')
        inherited.execute('CREATE TABLE baseline_leaves(path TEXT PRIMARY KEY,leaf_sha256 TEXT)')
        expected.execute('CREATE TABLE membership(path TEXT PRIMARY KEY,digest TEXT,size INTEGER)')
        flags = dict.fromkeys(('census_done','refs_done','copy_completed_at','repository_ready'),True)
        current = SimpleNamespace(db=census,get=flags.get)
        old = SimpleNamespace(db=inherited)
        membership = _Membership(expected)
        # A required blob survives live absence through the completed closure;
        # an unrelated disappeared diagnostic alone becomes an exact removal.
        inherited.executemany('INSERT INTO baseline_leaves VALUES(?,?)',[
            ('blobs/aa/'+'a'*64,'1'*64),('model-runs/removed','2'*64),('snapshot.json','3'*64)])
        census.execute('INSERT INTO files VALUES(?,?,?,?,?)',('blobs/aa/'+'a'*64,'file','a'*64,10,'retained'))
        expected.executemany('INSERT INTO membership VALUES(?,?,?)',[
            ('blobs/aa/'+'a'*64,'a'*64,10),('snapshot.json','b'*64,20)])
        assert list(online._exact_deletions(current,old,membership)) == [('model-runs/removed','2'*64)]
        # Removing a current member from producer metadata must not make it a
        # deletion: the retained census independently observes its continued role.
        expected.execute("DELETE FROM membership WHERE path LIKE 'blobs/%'")
        with pytest.raises(OSError,match='membership omits or changes retained census'):
            list(online._exact_deletions(current,old,membership))
        expected.execute('INSERT INTO membership VALUES(?,?,?)',('blobs/aa/'+'a'*64,'a'*64,10))
        census.execute('UPDATE files SET completed_at=NULL')
        with pytest.raises(OSError,match='unfinished retained file'):
            list(online._exact_deletions(current,old,membership))
        census.execute("UPDATE files SET completed_at='retained'")
        flags['census_done'] = False
        with pytest.raises(OSError,match='complete retained census and recovery closure'):
            list(online._exact_deletions(current,old,membership))


@pytest.mark.parametrize('baseline,current_file,directories',[
    ('model-runs/node','model-runs/node/child',['model-runs/node']),
    ('model-runs/node/child','model-runs/node',[]),
    ('model-runs/node',None,['model-runs/node']),
])
def test_census_join_prefix_replacement_and_empty_directory(baseline,current_file,directories):
    from types import SimpleNamespace
    from lattice.canonical import canonical_bytes
    from lattice.repository_backup import _Membership
    leaf = {'path':baseline,'sha256':'a'*64,'byte_count':1,'snapshot':'b'*64,'member':'o_'+'a'*64,'verified_epoch':123.0}
    exact_leaf = hashlib.sha256(canonical_bytes(leaf)).hexdigest()
    with sqlite3.connect(':memory:') as census, sqlite3.connect(':memory:') as old, sqlite3.connect(':memory:') as expected:
        census.execute('CREATE TABLE files(path TEXT,kind TEXT,sha256 TEXT,byte_count INTEGER,completed_at TEXT)')
        old.execute('CREATE TABLE baseline_leaves(path TEXT PRIMARY KEY,leaf_sha256 TEXT)')
        old.execute('INSERT INTO baseline_leaves VALUES(?,?)',(baseline,exact_leaf))
        expected.execute('CREATE TABLE membership(path TEXT PRIMARY KEY,digest TEXT,size INTEGER)')
        for name in directories:
            census.execute('INSERT INTO files VALUES(?,?,?,?,?)',(name,'directory',None,None,None))
        if current_file:
            census.execute('INSERT INTO files VALUES(?,?,?,?,?)',(current_file,'file','c'*64,2,'retained'))
            expected.execute('INSERT INTO membership VALUES(?,?,?)',(current_file,'c'*64,2))
        current = SimpleNamespace(db=census,get=lambda key:True)
        assert list(online._exact_deletions(current,SimpleNamespace(db=old),_Membership(expected))) == [(baseline,exact_leaf)]
