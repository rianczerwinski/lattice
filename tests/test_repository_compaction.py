"""Parent-free recovery; planted bytes and Backup/5 supply independent truth."""
from contextlib import closing
import json
import sqlite3

import pytest

from lattice import snapshot
from lattice.canonical import canonical_bytes
from lattice.repository_backup import RepositoryBackups
from lattice.repository_checkpoint import Checkpoints
from lattice.repository_verification import verify_namespace
from lattice.snapshot_repository import Repository, document, sha
from lattice.snapshot_verification import verified_repository_baseline
from test_snapshot_repository import repo, observation, oracle
from test_repository_backup import backend


def history(store, tmp_path):
    obsolete = observation(tmp_path,'obsolete',b'retired logical member')
    first = store.publish('old',[obsolete],expected=oracle([obsolete]))
    live = observation(tmp_path,'live',b'exact completed round and pending request')
    expected = oracle([obsolete,live])
    second = store.publish('middle',[live],baseline=first['snapshot'],expected=expected)
    old_leaf = store.lookup(second['namespace'],'obsolete')
    third = store.publish('current',[],deletions=[('obsolete',sha(canonical_bytes(old_leaf)))],
        baseline=second['snapshot'],expected=oracle([live]))
    return (first,second,third), live, old_leaf


def test_parent_free_exact_cover_and_source_free_restore(repo,tmp_path):
    with closing(Checkpoints(repo)) as store:
        roots, live, old_leaf = history(store,tmp_path)
        selected = (repo.control/'selected.json').read_bytes()
        leaf = store.lookup(roots[-1]['namespace'],'live')
        result = store.compact('compact',roots[-1]['snapshot'],expected=oracle([live]))
        body = store.load(result['snapshot'])
        assert body['parent'] is None and body['parent_sha256'] is None
        assert body['namespace'] == roots[-1]['namespace']
        assert store.lookup(body['namespace'],'live') == leaf
        assert old_leaf['snapshot'] not in {r['snapshot'] for r in body['batches']}
        assert body['semantic_qualification'] is None
        assert result['lattice_semantics_verified'] is False
        assert result['selection_updated'] is False and result['retirement_authorized'] is False
        assert (repo.control/'selected.json').read_bytes() == selected
        # Existing bytes are retained; exact local snapshot paths are hidden
        # only in this disposable native fixture. No forget/prune runs.
        for n, root in enumerate(roots):
            (repo.path/'snapshots'/root['snapshot']).rename(tmp_path/('hidden-root-'+str(n)))
    with closing(Checkpoints(Repository(repo.path,repo.kit,tmp_path/'fresh',limits=repo.limits))) as fresh:
        loaded = fresh.load(result['snapshot'])
        verify_namespace(fresh,loaded,expected=oracle([live]))
        fresh.restore(result['snapshot'],tmp_path/'raw')
        assert (tmp_path/'raw/live').read_bytes() == b'exact completed round and pending request'
        assert not (tmp_path/'raw/obsolete').exists()


def test_empty_parent_free_namespace_is_valid_storage_only(repo):
    with closing(Checkpoints(repo)) as store:
        first = store.publish('empty',[],expected={})
        result = store.compact('emptycompact',first['snapshot'],expected={})
        body = store.load(result['snapshot'])
        assert body['parent'] is None and body['namespace'] is None and body['batches'] == []
        assert not result['lattice_semantics_verified']
        assert store.selected() == first['snapshot']
        with pytest.raises(OSError,match='lacks independent semantic qualification'):
            RepositoryBackups(store).compact('notabackup',first['snapshot'])


def test_mixed_live_and_dead_payload_batch_remains_whole(repo,tmp_path):
    with closing(Checkpoints(repo)) as store:
        dead = observation(tmp_path,'dead',b'dead member')
        live = observation(tmp_path,'live',b'live member')
        first = store.publish('mixed',[dead,live],expected=oracle([dead,live]))
        leaf = store.lookup(first['namespace'],'live')
        removed = store.lookup(first['namespace'],'dead')
        assert leaf['snapshot'] == removed['snapshot'], 'fixture must share a native payload batch'
        current = store.publish('mixedcurrent',[],baseline=first['snapshot'],
            deletions=[('dead',sha(canonical_bytes(removed)))],expected=oracle([live]))
        result = store.compact('mixedcompact',current['snapshot'],expected=oracle([live]))
        body = store.load(result['snapshot'])
        assert leaf['snapshot'] in {receipt['snapshot'] for receipt in body['batches']}
        assert store.lookup(body['namespace'],'dead') is None
        assert repo.dump(removed['snapshot'],removed['member']).read_bytes() == b'dead member'


@pytest.mark.parametrize('mutation',['missing-node-cover','renewed-epoch','extra-member','stale-qualification'])
def test_false_compaction_refuses_before_root_admission(repo,tmp_path,monkeypatch,mutation):
    with closing(Checkpoints(repo)) as store:
        roots, live, _ = history(store,tmp_path)
        selected = (repo.control/'selected.json').read_bytes()
        expected = oracle([live])
        kwargs = {}
        if mutation in ('missing-node-cover','renewed-epoch'):
            original = store._parent_free_cover
            def wrong(previous,state):
                cover = original(previous,state)
                if mutation == 'renewed-epoch':
                    return [{**r,'verified_epoch':r['verified_epoch']+1000} for r in cover]
                # Retain the exact live payload batch; omit node-only providers.
                leaf = store.lookup(previous['namespace'],'live')
                reduced = [r for r in cover if r['snapshot'] == leaf['snapshot']]
                assert len(reduced) < len(cover), 'fixture must separate payload and node providers'
                return reduced
            monkeypatch.setattr(store,'_parent_free_cover',wrong)
        elif mutation == 'extra-member':
            expected = {**expected,'omitted-proof':(sha(b'absent'),6)}
        else:
            kwargs['qualify'] = lambda body: {'contract_version':'LatticeRepositorySemantics/1.0',
                'validation_binding':{'checkpoint_sha256':'0'*64}}
        messages = {'missing-node-cover':'node batch dependency missing','renewed-epoch':'receipt binding/verification epoch',
                    'extra-member':'independent expected membership','stale-qualification':'semantic qualification checkpoint binding'}
        with pytest.raises(OSError,match=messages[mutation]):
            store.compact('rejected',roots[-1]['snapshot'],expected=expected,**kwargs)
        assert not (repo.control/'batch-rejected-root/intent.json').exists()
        assert (repo.control/'selected.json').read_bytes() == selected


@pytest.mark.parametrize('boundary',['before-root','native-ack'])
def test_compaction_root_interruption_reconciles_exact_unit(repo,tmp_path,monkeypatch,boundary):
    with closing(Checkpoints(repo)) as store:
        roots, live, _ = history(store,tmp_path)
        selected = (repo.control/'selected.json').read_bytes()
        def stop(phase,unit):
            if phase == boundary and (phase == 'before-root' or unit == 'retry-root'):
                raise InterruptedError('retained compaction boundary')
        repo.fault = stop
        with pytest.raises(InterruptedError,match='retained compaction boundary'):
            store.compact('retry',roots[-1]['snapshot'],expected=oracle([live]))
        home = repo.control/'checkpoint-retry'
        root_bytes = (home/'checkpoint.json').read_bytes()
        request_bytes = (home/'request.json').read_bytes()
        before = {r['id'] for r in repo.snapshots('lattice-purpose:data')}
        assert (repo.control/'selected.json').read_bytes() == selected
        repo.fault = None
        backups = []
        run = repo.run
        def observe(argv,**kwargs):
            if argv[0] == 'backup':
                backups.append(argv)
            return run(argv,**kwargs)
        monkeypatch.setattr(repo,'run',observe)
        result = store.compact('retry',roots[-1]['snapshot'],expected=oracle([live]))
        assert (home/'checkpoint.json').read_bytes() == root_bytes
        assert (home/'request.json').read_bytes() == request_bytes
        after = {r['id'] for r in repo.snapshots('lattice-purpose:data')}
        assert len(backups) == (1 if boundary == 'before-root' else 0)
        assert after-before == ({result['snapshot']} if boundary == 'before-root' else set())
        assert store.selected() == roots[-1]['snapshot']


def test_compaction_refuses_source_selection_and_request_drift(repo,tmp_path):
    with closing(Checkpoints(repo)) as store:
        roots, live, _ = history(store,tmp_path)
        with pytest.raises(OSError,match='not the selected'):
            store.compact('wrongsource',roots[0]['snapshot'],expected=oracle([live]))
        first = store.compact('fixed',roots[-1]['snapshot'],expected=oracle([live]))
        selected = (repo.control/'selected.json').read_bytes()
        with pytest.raises(OSError,match='resume binding differs'):
            store.compact('fixed',roots[-1]['snapshot'],expected={})
        assert store.load(first['snapshot'])['parent'] is None
        assert (repo.control/'selected.json').read_bytes() == selected


def test_backup5_compaction_preserves_history_and_resumes_raw_units(lattice_env,tmp_path,backend,monkeypatch):
    from conftest import completed_invocation
    from test_snapshot_restore_boundary import pending
    completed = completed_invocation(lattice_env,'Exact completed request','Exact completed answer')
    conversation, sent = pending(lattice_env)
    with lattice_env['store']._connect() as db:
        pending_request = db.execute('SELECT request_json,request_sha256 FROM conversation_rounds WHERE round_id=?',
                                    (sent['round_id'],)).fetchone()
    saved = snapshot.create_online_snapshot(lattice_env['config'].data_root,reason='parent-free-fixture')
    api = RepositoryBackups(backend)
    original = api.import_snapshot('qualified',saved)
    previous = backend.load(original['snapshot'])
    original_leaves = list(backend.entries(previous['namespace']))
    selected = (backend.repo.control/'selected.json').read_bytes()
    saved.rename(tmp_path/'loose-backup-unavailable')
    lattice_env['config'].data_root.rename(tmp_path/'live-source-unavailable')
    def stop(phase,unit):
        if phase == 'restore-unit':
            raise InterruptedError('one raw unit durable')
    backend.repo.fault = stop
    with pytest.raises(InterruptedError,match='one raw unit durable'):
        api.compact('qualifiedcompact',original['snapshot'])
    operation = backend.repo.control/'semantic-compact-qualifiedcompact/.raw.repository-restore'
    assert document(operation/'status.json')['complete_units'] == 1
    with sqlite3.connect(operation/'state.sqlite3') as db:
        _, raw = db.execute('SELECT path,raw FROM completed').fetchone()
    completed_row = json.loads(raw)
    backend.repo.fault = None
    # Catalog loss does not discard the raw materializer's independent receipts.
    backend.close()
    (backend.repo.control/'catalog.sqlite3').rename(tmp_path/'original-catalog-retained')
    with closing(Checkpoints(backend.repo)) as resumed:
        dump = resumed.repo.dump
        def no_repeat(native,member,**kwargs):
            assert (native,member) != (completed_row[1],completed_row[2]), 'completed raw payload downloaded again'
            return dump(native,member,**kwargs)
        with monkeypatch.context() as patch:
            patch.setattr(resumed.repo,'dump',no_repeat)
            result = RepositoryBackups(resumed).compact('qualifiedcompact',original['snapshot'])
        candidate = verified_repository_baseline(resumed,result['snapshot'])
        assert candidate['namespace'] == previous['namespace']
        assert sorted(resumed.entries(candidate['namespace']),key=lambda e:e['path']) == sorted(original_leaves,key=lambda e:e['path'])
        proof = candidate['semantic_qualification']
        assert proof != previous['semantic_qualification']
        assert proof['source_conclusion'] == previous['semantic_qualification']['source_conclusion']
        assert proof['validation_binding']['checkpoint_sha256'] == sha(canonical_bytes({**candidate,'semantic_qualification':None}))
        assert candidate['parent'] is None
        assert (resumed.repo.control/'selected.json').read_bytes() == selected
    (backend.repo.path/'snapshots'/original['snapshot']).rename(tmp_path/'source-native-root-retained')
    with closing(Checkpoints(Repository(backend.repo.path,backend.repo.kit,tmp_path/'offline',limits=backend.repo.limits))) as fresh:
        recovery = RepositoryBackups(fresh).restore(result['snapshot'],tmp_path/'raw-recovered',tmp_path/'detached')
        assert recovery['lattice_detachment_verified'] is True
        assert recovery['conclusion']['restore_verified'] is True
        with sqlite3.connect(tmp_path/'detached/lattice.sqlite3') as db:
            assert db.execute('SELECT count(*) FROM conversations WHERE conversation_id=?',(conversation,)).fetchone()[0] == 1
            assert db.execute('SELECT count(*) FROM invocations WHERE invocation_id=?',(completed['invocation_id'],)).fetchone()[0] == 1
            restored_request = db.execute('SELECT request_json,request_sha256,state FROM conversation_rounds WHERE round_id=?',
                                          (sent['round_id'],)).fetchone()
            assert restored_request[:2] == tuple(pending_request)
            assert restored_request[2] == 'needs_attention'
