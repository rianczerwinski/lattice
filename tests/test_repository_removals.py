"""Exact checkpoint removals, against complete planted namespace truth.

Native fixtures retain every snapshot/object; source withdrawal uses renames.
"""
from pathlib import Path
import json
import shutil
import sqlite3

import pytest

from lattice.canonical import canonical_bytes
from lattice.repository_checkpoint import Checkpoints
from lattice.repository_verification import verify_namespace
from lattice.snapshot_repository import Repository, RepositoryLimits, document, sha


@pytest.fixture
def repo(tmp_path):
    binary = Path('/opt/homebrew/bin/restic')
    if not binary.is_file():
        pytest.fail('native removals require /opt/homebrew/bin/restic')
    return Repository.initialize(tmp_path/'repository', tmp_path/'kit', tmp_path/'control', binary=binary,
                                 limits=RepositoryLimits(command_seconds=30, min_free_bytes=1024))


def observation(tmp_path, name, raw):
    path = tmp_path / ('source-' + sha(name.encode()))
    path.write_bytes(raw)
    return name, path, sha(raw), len(raw)


def oracle(rows):
    return {name:(digest, size) for name, _, digest, size in rows}


def deletion(store, root, name):
    return name, sha(canonical_bytes(store.lookup(root, name)))


def restored(store, native, destination):
    store.restore(native, destination)
    return {p.relative_to(destination).as_posix():(sha(p.read_bytes()), p.stat().st_size)
            for p in destination.rglob('*') if p.is_file()}


@pytest.mark.oracle
def test_removal_retains_singleton_internal_depth_and_old_nodes():
    # Collision in the first two path-hash nibbles forces internal singletons.
    store = object.__new__(Checkpoints)
    store.db = sqlite3.connect(':memory:')
    store.db.executescript('CREATE TABLE nodes(digest TEXT PRIMARY KEY,raw BLOB); CREATE TABLE pending(job TEXT,digest TEXT,PRIMARY KEY(job,digest));')
    groups = {}
    for i in range(10000):
        name = 'history/' + str(i)
        group = groups.setdefault(sha(name.encode())[:2], [])
        group.append(name)
        if len(group) == 3:
            names = group
            break
    entries = [{'path':n,'sha256':sha(n.encode()),'byte_count':len(n),'snapshot':'1'*64,
                'member':'o_'+sha(n.encode()),'verified_epoch':1} for n in names]
    root = None
    for entry in entries:
        root = store.replace('base', root, entry)
    original = root
    root = store.remove('remove', root, names[0])
    root = store.remove('remove', root, names[1])
    node = store.node(root)
    for depth in range(2):
        assert set(node) == {'children'} and len(node['children']) == 1
        node = store.node(next(iter(node['children'].values())))
    assert store.lookup(root, names[2]) == entries[2]
    assert list(store.entries(original)) and sorted(store.entries(original), key=lambda e:e['path']) == sorted(entries,key=lambda e:e['path'])
    # A new replacement must still route through those original depths.
    root = store.replace('replacement',root,entries[0])
    assert store.lookup(root,names[0]) == entries[0]
    assert store.lookup(root,names[2]) == entries[2]
    root = store.remove('last',root,names[0])
    assert store.remove('last',root,names[2]) is None
    with pytest.raises(OSError, match='target missing'):
        store.remove('missing',original,'not-in-baseline')
    store.close()


@pytest.mark.oracle
def test_native_exact_removals_prefix_replacements_and_source_free_roots(repo, tmp_path, monkeypatch):
    store = Checkpoints(repo)
    inputs = [observation(tmp_path,'a',b'file becomes directory'),
              observation(tmp_path,'keep',b'inherited immutable bytes'),
              observation(tmp_path,'retained.jsonl',b'{"path":"empty","kind":"directory"}\n')]
    expected = oracle(inputs)
    base = store.publish('base', inputs, expected=expected)
    baseline_bytes = repo.dump(base['snapshot'],'checkpoint.json').read_bytes()
    selected_bytes = (repo.control/'selected.json').read_bytes()
    target = deletion(store,base['namespace'],'a')
    calls = []
    real_admit = repo.admit
    def observed_admit(*args, **kwargs):
        calls.append(args[0])
        return real_admit(*args, **kwargs)
    monkeypatch.setattr(repo,'admit',observed_admit)
    # Each refusal must occur before native admission and leave prior selection.
    invalid = [
        ('nobaseline',[],[target],None,{}),
        ('nooracle',[],[target],base['snapshot'],None),
        ('wrong',[],[('a','0'*64)],base['snapshot'],{}),
        ('missing',[],[('missing',target[1])],base['snapshot'],{}),
        ('duplicate',[],[target,target],base['snapshot'],{}),
        ('overlap',[inputs[0]],[target],base['snapshot'],expected),
        ('dupchange',[inputs[0],inputs[0]],[],base['snapshot'],expected),
        ('badpath',[],[('../a',target[1])],base['snapshot'],{}),
    ]
    for job, changes, removals, baseline, wanted in invalid:
        with pytest.raises((OSError,ValueError)):
            store.publish(job,changes,deletions=removals,baseline=baseline,expected=wanted)
        assert calls == []
        assert (repo.control/'selected.json').read_bytes() == selected_bytes
    # Failure/interrupted census cannot create a request or admit a partial list.
    def partial_census():
        yield inputs[0]
        raise OSError('census incomplete')
    with pytest.raises(OSError, match='census incomplete'):
        store.publish('partialcensus',partial_census(),baseline=base['snapshot'],expected=expected)
    assert not (repo.control/'checkpoint-partialcensus'/'request.json').exists()
    assert calls == []
    update = [observation(tmp_path,'a/b',b'child')]
    next_expected = {k:v for k,v in expected.items() if k!='a'} | oracle(update)
    # Implicit recursive/prefix removal is forbidden. Omission is not deletion.
    with pytest.raises(OSError, match='prefix conflict'):
        store.publish('implicit',update,baseline=base['snapshot'],expected=next_expected)
    assert (repo.control/'selected.json').read_bytes() == selected_bytes
    next_root = store.publish('forward',update,deletions=[target],baseline=base['snapshot'],expected=next_expected)
    assert store.lookup(next_root['namespace'],'a') is None
    assert store.lookup(next_root['namespace'],'keep') == store.lookup(base['namespace'],'keep')
    # The directory observation remains an ordinary control object, not tombstone.
    assert store.lookup(next_root['namespace'],'retained.jsonl') == store.lookup(base['namespace'],'retained.jsonl')
    reverse_changes = [observation(tmp_path,'a',b'restored parent file')]
    reverse_expected = {k:v for k,v in next_expected.items() if k!='a/b'} | oracle(reverse_changes)
    reverse = store.publish('reverse',reverse_changes,deletions=[deletion(store,next_root['namespace'],'a/b')],
                            baseline=next_root['snapshot'],expected=reverse_expected)
    # An intentionally broken remover is caught by independent complete truth.
    kept = deletion(store,reverse['namespace'],'keep')
    before_falsifier = (repo.control/'selected.json').read_bytes()
    with monkeypatch.context() as patch:
        patch.setattr(store,'remove',lambda job,root,name,depth=0:root)
        with pytest.raises(OSError, match='independent expected membership'):
            store.publish('ignoredremoval',[],deletions=[kept],baseline=reverse['snapshot'],
                          expected={k:v for k,v in reverse_expected.items() if k!='keep'})
    assert (repo.control/'selected.json').read_bytes() == before_falsifier
    # Deletion-only and last-leaf checkpoints share prior native ancestry.
    remove_all_but_control = [deletion(store,reverse['namespace'],name) for name in ('keep','a')]
    control_expected = {'retained.jsonl':expected['retained.jsonl']}
    control = store.publish('onlycontrol',[],deletions=remove_all_but_control,baseline=reverse['snapshot'],expected=control_expected)
    assert control['metrics']['admitted_files'] >= 1
    empty = store.publish('lastleaf',[],deletions=[deletion(store,control['namespace'],'retained.jsonl')],
                          baseline=control['snapshot'],expected={})
    assert empty['namespace'] is None
    assert store.load(empty['snapshot'])['repository_qualification']['file_count'] == 0
    # Both roots recover with only repository+kit; original sources/catalog absent.
    for _, source, _, _ in inputs+update+reverse_changes:
        if source.exists():
            source.rename(source.with_name(source.name+'-unavailable'))
    store.close()
    repo.control.rename(tmp_path/'original-controls-unavailable')
    shutil.copytree(repo.kit,tmp_path/'independent-kit')
    fresh_repo = Repository(repo.path,tmp_path/'independent-kit',tmp_path/'fresh-control',limits=repo.limits)
    fresh = Checkpoints(fresh_repo)
    assert restored(fresh,base['snapshot'],tmp_path/'old-root') == expected
    assert restored(fresh,next_root['snapshot'],tmp_path/'new-root') == next_expected
    assert restored(fresh,reverse['snapshot'],tmp_path/'reverse-root') == reverse_expected
    assert restored(fresh,empty['snapshot'],tmp_path/'empty-root') == {}
    assert fresh_repo.dump(base['snapshot'],'checkpoint.json').read_bytes() == baseline_bytes
    # A rebound inherited location/epoch is not authority; the oracle rejects it.
    body = fresh.load(next_root['snapshot'])
    leaf = fresh.lookup(body['namespace'],'keep')
    forged = dict(leaf, verified_epoch=leaf['verified_epoch']+1)
    forged_root = fresh.put_node('forgery',{'leaf':forged})
    fresh.db.execute('INSERT INTO locations VALUES(?,?,?,?,?)',(forged_root,body['batches'][0]['snapshot'],'n_'+forged_root,len(canonical_bytes({'leaf':forged})),leaf['verified_epoch']))
    rebound = dict(body, namespace=forged_root)
    with pytest.raises(OSError, match='binding/verification epoch differs'):
        verify_namespace(fresh,rebound)
    with pytest.raises(OSError, match='independent expected membership'):
        verify_namespace(fresh,body,expected={**next_expected,'omitted-current':(sha(b'lost'),4)})
    # Parent hash and native ancestor checks remain mandatory after removal.
    with pytest.raises(OSError, match='parent binding differs'):
        verify_namespace(fresh,dict(body,parent_sha256='0'*64))
    (repo.path/'snapshots'/base['snapshot']).rename(tmp_path/'retained-missing-ancestor')
    with pytest.raises(OSError, match='ancestor missing'):
        verify_namespace(fresh,body)
    fresh.close()


@pytest.mark.oracle
@pytest.mark.parametrize('boundary',['before-root','root-native-ack'])
def test_removal_exact_restart_binding_and_native_ack_reconciliation(repo,tmp_path,boundary):
    store = Checkpoints(repo)
    inputs = [observation(tmp_path,n,raw) for n,raw in [('gone',b'old'),('keep',b'unchanged'),('second',b'also remove')]]
    base = store.publish('base',inputs,expected=oracle(inputs))
    removals = [deletion(store,base['namespace'],name) for name in ('gone','second')]
    changes = [observation(tmp_path,'new',b'newly admitted')]
    expected = {'keep':oracle(inputs)['keep']} | oracle(changes)
    before_selected = (repo.control/'selected.json').read_bytes()
    qualification = {'contract_version':'PlantedQualification/1.0','proof_sha256':sha(b'exact independent conclusion')}
    def fault(phase,unit):
        if (boundary=='before-root' and phase=='before-root') or (boundary=='root-native-ack' and phase=='native-ack' and unit=='next-root'):
            raise InterruptedError('planted root interruption')
    repo.fault=fault
    with pytest.raises(InterruptedError,match='root interruption'):
        store.publish('next',changes,deletions=removals,baseline=base['snapshot'],expected=expected,qualify=lambda body:qualification)
    home = repo.control/'checkpoint-next'
    request_bytes=(home/'request.json').read_bytes()
    root_bytes=(home/'checkpoint.json').read_bytes()
    with sqlite3.connect(home/'state.sqlite3') as retained:
        assert retained.execute('SELECT * FROM deletions ORDER BY path').fetchall() == sorted(removals)
    completed = {p.name:(p/'receipt.json').read_bytes() for p in repo.control.glob('batch-next-*') if (p/'receipt.json').exists()}
    root_intent = document(repo.control/'batch-next-root'/'intent.json') if boundary=='root-native-ack' else None
    ack_snapshots=repo.snapshots('lattice-unit:'+sha(canonical_bytes(root_intent))) if root_intent else []
    assert len(ack_snapshots)==(1 if root_intent else 0)
    assert (repo.control/'selected.json').read_bytes()==before_selected
    repo.fault=None
    commands=repo.commands
    # Removing, adding or altering an operation changes immutable intent.
    invalid = [([],removals,expected), (changes,removals[:1],expected),
               (changes,[removals[0],('second','0'*64)],expected),
               (changes,removals+[deletion(store,base['namespace'],'keep')],expected),
               (changes+[('extra',tmp_path/'absent',sha(b'extra'),5)],removals,expected),
               (changes,removals,{**expected,'phantom':(sha(b'absent'),6)})]
    for changed,deleted,wanted in invalid:
        with pytest.raises(OSError,match='binding differs|baseline leaf differs'):
            store.publish('next',changed,deletions=deleted,baseline=base['snapshot'],expected=wanted,qualify=lambda body:qualification)
        assert repo.commands==commands
        assert (home/'request.json').read_bytes()==request_bytes
        assert (repo.control/'selected.json').read_bytes()==before_selected
    # Exact input order is canonicalized; all sources can now disappear.
    for _,source,_,_ in inputs+changes:
        source.rename(source.with_name(source.name+'-unavailable'))
    store.close()
    reopened=Repository(repo.path,repo.kit,repo.control,limits=repo.limits)
    resumed_store=Checkpoints(reopened)
    native_before={i['id'] for i in reopened.snapshots('lattice-purpose:data')}
    resumed=resumed_store.publish('next',list(reversed(changes)),deletions=list(reversed(removals)),baseline=base['snapshot'],expected=expected,qualify=lambda body:qualification)
    native_after={i['id'] for i in reopened.snapshots('lattice-purpose:data')}
    assert (home/'request.json').read_bytes()==request_bytes
    assert (home/'checkpoint.json').read_bytes()==root_bytes
    assert resumed_store.load(resumed['snapshot'])['semantic_qualification']==qualification
    for name,raw in completed.items():
        assert (reopened.control/name/'receipt.json').read_bytes()==raw
    if root_intent:
        assert resumed['snapshot']==ack_snapshots[0]['id']
        assert native_after==native_before
    else:
        assert native_after-native_before=={resumed['snapshot']}
    assert restored(resumed_store,resumed['snapshot'],tmp_path/'resumed-root')==expected
    (tmp_path/'retry-observation.json').write_text(json.dumps({'boundary':boundary,'completed_batches':sorted(completed),'native_before':sorted(native_before),'native_after':sorted(native_after),'snapshot':resumed['snapshot']},indent=2)+'\n')
    resumed_store.close()


@pytest.mark.contract
def test_publication_uses_once_spooled_membership_and_enforces_spool_bound(tmp_path, monkeypatch):
    from contextlib import nullcontext
    from types import SimpleNamespace
    from lattice import repository_verification

    repo = SimpleNamespace(control=tmp_path, repository_id='1'*64, limits=RepositoryLimits(),
                           check=lambda:None, locked=nullcontext, operation=nullcontext, _operation=None, commands=0, command_seconds=0,
                           metrics={}, fault=None)
    def unexpected_admission(*args, **kwargs):
        raise AssertionError('no native dispatch permitted in spool check')
    repo.admit = unexpected_admission
    store = Checkpoints(repo, catalog_bytes=65536)
    class ChangingOracle:
        calls = 0
        def items(self):
            self.calls += 1
            return {}.items() if self.calls == 1 else {'phantom':(sha(b'lost'),4)}.items()
    oracle_input = ChangingOracle()
    observations = []
    def observe(store, body, *, expected):
        observations.append(dict(expected.items()))
        assert dict(expected.items()) == {}, 'validation must use the exact bound oracle'
        return {'namespace_consistent':True, 'repository_integrity':{'state':'healthy'}}
    monkeypatch.setattr(repository_verification,'verify_namespace',observe)
    def stop(phase, job):
        raise InterruptedError('spooled oracle reached validation')
    repo.fault = stop
    with pytest.raises(InterruptedError,match='spooled oracle'):
        store.publish('spooled',[],expected=oracle_input)
    assert observations == [{}] and oracle_input.calls == 1
    assert store.selected() is None
    class LargeOracle:
        def items(self):
            return (('member/'+str(n),(sha(str(n).encode()),1)) for n in range(10000))
    with pytest.raises(sqlite3.DatabaseError,match='full'):
        store.publish('bounded',[],expected=LargeOracle())
    assert not (tmp_path/'checkpoint-bounded/request.json').exists()
    assert store.selected() is None
    store.close()


@pytest.mark.oracle
def test_native_multiple_descendants_explicit_removal_and_final_empty_root(repo, tmp_path, monkeypatch):
    store = Checkpoints(repo)
    rows = [observation(tmp_path,'a',b'parent'), observation(tmp_path,'keep',b'inherited')]
    original = oracle(rows)
    base = store.publish('parent',rows,expected=original)
    children = [observation(tmp_path,'a/b',b'first'),observation(tmp_path,'a/c',b'second')]
    wanted = {'keep':original['keep']} | oracle(children)
    forward = store.publish('children',children,baseline=base['snapshot'],
                            deletions=[deletion(store,base['namespace'],'a')],expected=wanted)
    removed = [deletion(store,forward['namespace'],name) for name in ('a/b','a/c')]
    parent = [observation(tmp_path,'a',b'new parent')]
    after = {'keep':original['keep']} | oracle(parent)
    selected = (repo.control/'selected.json').read_bytes()
    with pytest.raises(OSError,match='prefix conflict'):
        store.publish('partialreverse',parent,baseline=forward['snapshot'],deletions=removed[:1],expected=after)
    assert (repo.control/'selected.json').read_bytes() == selected
    reverse = store.publish('allreverse',parent,baseline=forward['snapshot'],deletions=removed,expected=after)
    selected = (repo.control/'selected.json').read_bytes()
    with monkeypatch.context() as patch:
        patch.setattr(store,'remove',lambda job,root,name,depth=0:root)
        with pytest.raises(OSError,match='independent expected membership'):
            store.publish('ignored',[],baseline=reverse['snapshot'],
                          deletions=[deletion(store,reverse['namespace'],'keep')],expected=oracle(parent))
    assert (repo.control/'selected.json').read_bytes() == selected
    only = store.publish('oneleaf',[],baseline=reverse['snapshot'],
                         deletions=[deletion(store,reverse['namespace'],'a')],expected={'keep':original['keep']})
    empty = store.publish('empty',[],baseline=only['snapshot'],
                          deletions=[deletion(store,only['namespace'],'keep')],expected={})
    assert empty['namespace'] is None
    # The final source's roots remain independently usable without its catalog.
    store.close()
    repo.control.rename(tmp_path/'retained-controls')
    for p in tmp_path.glob('source-*'):
        p.rename(p.with_name(p.name+'-unavailable'))
    fresh = Checkpoints(Repository(repo.path,repo.kit,tmp_path/'independent-control',limits=repo.limits))
    try:
        for item,truth,name in ((base,original,'old'),(forward,wanted,'children'),(reverse,after,'parent'),(empty,{},'empty')):
            assert restored(fresh,item['snapshot'],tmp_path/('restored-'+name)) == truth
    finally:
        fresh.close()
