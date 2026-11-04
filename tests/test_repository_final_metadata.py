"""Final-only trie construction; native admission is instrumented, never run.

Planted paths/bytes are the oracle. The real publisher, catalog reconstruction,
independent namespace validator and raw materializer run above the admission
seam. This fixture does not qualify Restic or installed worker performance.
"""
from contextlib import nullcontext
from dataclasses import replace
import json
import os
from pathlib import Path
import subprocess
import sys
import types
import uuid

import pytest

if __name__ == '__main__':
    # Fresh operator imports only the supplied package, never application init.
    package = types.ModuleType('lattice')
    package.__path__ = [str(Path(sys.argv[2])/'lattice')]
    sys.modules['lattice'] = package

from lattice.canonical import canonical_bytes, strict_json_loads
from lattice.repository_checkpoint import Checkpoints, path_key
from lattice.repository_verification import verify_namespace
from lattice.snapshot_repository import RepositoryLimits, atomic, document, identity, sha


@pytest.fixture
def tmp_path(tmp_path_factory):
    # Preserve all fixture evidence; bypass pytest's rotating/deleting tmp tree.
    if 'LATTICE_METADATA_FIXTURES' not in os.environ:
        return tmp_path_factory.mktemp('final-metadata')
    path = Path(os.environ['LATTICE_METADATA_FIXTURES'])/uuid.uuid4().hex
    path.mkdir()
    return path


class InstrumentedNative:
    """Persist exact immutable units and expose every source read/reuse.

    No command emulation or credentials: a substitute only at the already
    independently checked admission seam. Fresh controls reconstruct solely
    from retained synthetic snapshots and native batch manifests.
    """
    def __init__(self, home, control='control'):
        self.path = home/'native'
        self.control = home/control
        self.path.mkdir(exist_ok=True)
        self.control.mkdir(exist_ok=True)
        self.repository_id = '1'*64
        self.settings = {'repository_id':self.repository_id,'synthetic':True}
        self.limits = RepositoryLimits(batch_files=32,min_free_bytes=1)
        self._operation = None
        self.fault = None
        self.commands = 0
        self.command_seconds = 0
        self.metrics = dict.fromkeys(('admitted_files','admitted_bytes','readback_bytes','inherited_payload_reads'),0)
        self.trace = home/'admissions.jsonl'

    def check(self):
        pass

    def locked(self):
        return nullcontext()

    def operation(self, lease):
        return nullcontext()

    def record(self, value):
        with self.trace.open('a') as output:
            output.write(json.dumps(value)+'\n')
            output.flush()
            os.fsync(output.fileno())

    def admit(self, unit, files, **kwargs):
        intent = {'repository_id':self.repository_id,'unit':unit,'purpose':'data',
                  'files':{name:{'sha256':v[1],'byte_count':v[2]} for name,v in sorted(files.items())}}
        snapshot = sha(canonical_bytes(intent))
        target = self.path/snapshot
        if target.exists():
            assert document(target/'batch.json') == intent
            self.record({'unit':unit,'snapshot':snapshot,'reuse':True})
            return document(target/'receipt.json')
        target.mkdir()
        for name,(source,digest,size) in files.items():
            assert identity(source) == (digest,size), 'instrumented source identity'
            raw = source.read_bytes()
            (target/name).write_bytes(raw)
            assert identity(target/name) == (digest,size), 'instrumented readback identity'
        atomic(target/'batch.json',intent)
        receipt = {'repository_id':self.repository_id,'snapshot':snapshot,
                   'intent_sha256':sha(canonical_bytes(intent)),'verified_epoch':1000.0,
                   'basis':'synthetic independent byte comparison'}
        atomic(target/'receipt.json',receipt)
        self.metrics['admitted_files'] += len(files)
        self.metrics['admitted_bytes'] += sum(v[2] for v in files.values())
        self.metrics['readback_bytes'] += sum(v[2] for v in files.values())
        self.record({'unit':unit,'snapshot':snapshot,'reuse':False,'members':list(files)})
        if self.fault:
            self.fault('synthetic-admitted',unit)
        return receipt

    def dump(self, snapshot, member, **kwargs):
        return self.path/snapshot/member

    def read_batch(self, snapshot):
        return self.path/snapshot, document(self.path/snapshot/'batch.json')

    def snapshots(self, tag):
        if tag != 'lattice-purpose:data':
            return []
        return [{'id':path.name} for path in self.path.iterdir() if path.is_dir()]

    def run(self, arguments, *, output_limit=None):
        # Preserve the native listing boundary used by the bounded verifier.
        assert arguments[:3] == ['snapshots', '--json', '--tag'] and len(arguments) == 4
        tag = arguments[3]
        target = self.control/'synthetic-native-listing.json'
        target.write_bytes(canonical_bytes([dict(row, tags=[tag]) for row in self.snapshots(tag)]))
        return target


def entry(name, raw=b'planted'):
    return {'path':name,'sha256':sha(raw),'byte_count':len(raw),
            'snapshot':'2'*64,'member':'o_'+sha(raw),'verified_epoch':1000}


def metadata_store(home, limit=32*1024*1024):
    home.mkdir()
    return Checkpoints(InstrumentedNative(home),catalog_bytes=limit)


def edits(rows):
    return iter(sorted((path_key(e['path']),canonical_bytes(e)) for e in rows))


def graph(store, root):
    """Independent raw-JSON census, not entries/lookup/merge or pending rows."""
    pending = [root] if root else []
    nodes, leaves = set(), {}
    while pending:
        digest = pending.pop()
        assert digest not in nodes, 'repeated graph node'
        nodes.add(digest)
        raw = store.db.execute('SELECT raw FROM nodes WHERE digest=?',(digest,)).fetchone()[0]
        assert sha(raw) == digest
        value = json.loads(raw)
        if 'leaf' in value:
            leaf = value['leaf']
            assert leaf['path'] not in leaves
            leaves[leaf['path']] = leaf
        else:
            pending.extend(value['children'].values())
    return nodes, leaves


def observations(home, count):
    source = home/'sources'
    source.mkdir()
    changes, truth = [], {}
    for n in range(count):
        name,raw = 'payload/'+str(n), ('planted-%04d'%n).encode()
        path = source/str(n)
        path.write_bytes(raw)
        changes.append((name,path,sha(raw),len(raw)))
        truth[name] = raw
    return changes,truth


def oracle(truth):
    return {k:(sha(v),len(v)) for k,v in truth.items()}


def test_cold_catalog_and_upload_population_is_only_final_nodes(tmp_path):
    store = metadata_store(tmp_path/'merged')
    rows = [entry('many/'+str(n)) for n in range(2048)]
    writes = []
    store.db.set_trace_callback(lambda sql: writes.append(sql) if sql.startswith('INSERT INTO nodes ') else None)
    root = store.merge_edits('cold',None,edits(rows))
    nodes,leaves = graph(store,root)
    stored = {row[0] for row in store.db.execute('SELECT digest FROM pending WHERE job=?',('cold',))}
    assert len(writes) == len(nodes), 'transient catalog writes'
    assert stored == nodes, 'obsolete nodes remain pending for upload'
    assert leaves == {e['path']:e for e in rows}
    # Existing single-edit implementation is an independent format reference.
    reference = metadata_store(tmp_path/'reference')
    old_root = None
    for e in rows:
        old_root = reference.replace('cold',old_root,e)
    assert root == old_root
    counts = {}
    for label,s in [('before',reference),('after',store)]:
        count,size = s.db.execute('SELECT count(*),sum(length(raw)) FROM nodes').fetchone()
        s.db.commit()
        counts[label] = {'catalog_nodes':count,'raw_node_bytes':size,
                         'catalog_file_bytes':(s.repo.control/'catalog.sqlite3').stat().st_size,
                         'node_batches_at_256':(count+255)//256}
    (tmp_path/'cost.json').write_text(json.dumps(counts,indent=2)+'\n')
    reference.close()
    store.close()


def test_warm_edits_share_untouched_subtrees_preserve_old_roots_and_depth(tmp_path):
    store = metadata_store(tmp_path/'warm')
    rows = [entry('many/'+str(n)) for n in range(512)]
    base = store.merge_edits('base',None,edits(rows))
    original_nodes,original = graph(store,base)
    changed = dict(rows[5],sha256=sha(b'new'),byte_count=3,member='o_'+sha(b'new'))
    new = entry('brand/new')
    updates = sorted([(path_key(rows[0]['path']),None),
                      (path_key(changed['path']),canonical_bytes(changed)),
                      (path_key(new['path']),canonical_bytes(new))])
    root = store.merge_edits('delta',base,updates)
    new_nodes,leaves = graph(store,root)
    wanted = {e['path']:e for e in rows[1:]}
    wanted.update({changed['path']:changed,new['path']:new})
    assert leaves == wanted
    assert graph(store,base) == (original_nodes,original)
    emitted = {row[0] for row in store.db.execute("SELECT digest FROM pending WHERE job='delta'")}
    assert emitted == new_nodes-original_nodes, 'delta emits obsolete or inherited nodes'
    assert len(emitted) < 32, 'warm edit scans/emits history'
    assert store.merge_edits('unchanged',root,[]) == root
    empty = store.merge_edits('empty',root,sorted((path_key(name),None) for name in wanted))
    assert empty is None
    assert graph(store,root)[1] == wanted
    store.close()


def test_publisher_final_nodes_independent_membership_and_source_free_restore(tmp_path):
    repo = InstrumentedNative(tmp_path)
    store = Checkpoints(repo)
    changes,truth = observations(tmp_path,128)
    base = store.publish('base',changes,expected=oracle(truth))
    nodes,leaves = graph(store,base['namespace'])
    uploaded = {name[2:] for row in trace(repo) for name in row.get('members',[]) if name.startswith('n_')}
    assert uploaded == nodes, 'publisher uploads transient namespace nodes'
    assert base['new_namespace_nodes'] == len(nodes)
    nochange = store.publish('nochange',[],baseline=base['snapshot'],expected=oracle(truth))
    assert nochange['new_namespace_nodes'] == 0
    name = changes[0][0]
    removal = [(name,sha(canonical_bytes(leaves[name])))]
    wanted = {k:v for k,v in truth.items() if k != name}
    after = store.publish('removed',[],deletions=removal,baseline=nochange['snapshot'],expected=oracle(wanted))
    assert graph(store,after['namespace'])[1].keys() == wanted.keys()
    assert graph(store,base['namespace'])[1] == leaves
    with pytest.raises(OSError,match='independent expected membership'):
        verify_namespace(store,store.load(after['snapshot']),expected=oracle(truth))
    # Keep the existing exact-removal fault seam meaningful after bulk merging.
    original_remove = store.remove
    store.remove = lambda job,root,name,depth=0:root
    with pytest.raises(OSError,match='independent expected membership'):
        store.publish('ignored',[],deletions=[(changes[1][0],sha(canonical_bytes(leaves[changes[1][0]])))],
                      baseline=after['snapshot'],expected=oracle({k:v for k,v in wanted.items() if k!=changes[1][0]}))
    store.remove = original_remove
    assert store.selected() == after['snapshot']
    store.close()
    repo.control.rename(tmp_path/'old-controls-held')
    (tmp_path/'sources').rename(tmp_path/'old-sources-held')
    fresh = Checkpoints(InstrumentedNative(tmp_path,'fresh-control'))
    for snapshot,expected in [(base['snapshot'],truth),(after['snapshot'],wanted)]:
        destination = tmp_path/('restored-'+snapshot)
        fresh.restore(snapshot,destination)
        observed = {p.relative_to(destination).as_posix():p.read_bytes() for p in destination.rglob('*') if p.is_file()}
        assert observed == expected
        assert all(p.stat().st_mode & 0o777 == 0o600 for p in destination.rglob('*') if p.is_file())
        assert all(p.stat().st_mode & 0o777 == 0o700 for p in destination.rglob('*') if p.is_dir())
    fresh.close()


def trace(repo):
    return [json.loads(line) for line in repo.trace.read_text().splitlines()]


def child_resume(home):
    spec = json.loads((home/'resume.json').read_text())
    repo = InstrumentedNative(home)
    store = Checkpoints(repo)
    changes = [(name,Path(path),digest,size) for name,path,digest,size in spec['changes']]
    result = store.publish('retry',changes,expected={k:tuple(v) for k,v in spec['expected'].items()})
    assert verify_namespace(store,store.load(result['snapshot']),expected=spec['expected'])['namespace_consistent']
    atomic(home/'fresh-result.json',result)
    store.close()


def test_fresh_process_retry_reuses_completed_units_and_refuses_changed_bindings(tmp_path):
    repo = InstrumentedNative(tmp_path)
    store = Checkpoints(repo)
    changes,truth = observations(tmp_path,80)
    spec = {'changes':[(n,str(p),d,s) for n,p,d,s in changes],'expected':oracle(truth)}
    (tmp_path/'resume.json').write_text(json.dumps(spec))
    def interrupt(phase,unit):
        if phase == 'synthetic-admitted' and '-nodes-0' in unit:
            raise InterruptedError('retained first node batch')
    repo.fault = interrupt
    with pytest.raises(InterruptedError,match='first node batch'):
        store.publish('retry',changes,expected=oracle(truth))
    completed = {row['snapshot'] for row in trace(repo) if not row['reuse']}
    assert completed and not (repo.control/'selected.json').exists()
    repo.fault = None
    with pytest.raises(OSError,match='resume binding differs'):
        store.publish('retry',changes[:-1],expected=oracle(truth))
    repo.limits = replace(repo.limits,batch_files=16)
    with pytest.raises(OSError,match='resume binding differs'):
        store.publish('retry',changes,expected=oracle(truth))
    store.close()
    (tmp_path/'sources').rename(tmp_path/'unavailable-sources')
    result = subprocess.run([sys.executable,'-B',str(Path(__file__).resolve()),'--resume',
                             str(Path(__file__).resolve().parents[1]),str(tmp_path)],
                            capture_output=True,text=True,timeout=30)
    (tmp_path/'child.log').write_text(result.stdout+result.stderr)
    assert result.returncode == 0, result.stdout+result.stderr
    after = trace(InstrumentedNative(tmp_path))
    assert all(sum(row['snapshot']==snapshot and not row['reuse'] for row in after)==1 for snapshot in completed)
    assert completed <= {row['snapshot'] for row in after if row['reuse']}
    assert document(tmp_path/'fresh-result.json')['repository_verified']


def test_hash_collision_refuses_instead_of_losing_members(tmp_path):
    store = metadata_store(tmp_path/'collision')
    first = entry('first')
    root = store.merge_edits('first',None,edits([first]))
    # Simulate a digest collision without replacing SHA-256 globally.
    with pytest.raises(OSError,match='path hash collision'):
        store.merge_edits('collision',root,[(path_key('first'),canonical_bytes(entry('second')))])
    assert graph(store,root)[1] == {'first':first}
    store.close()


if __name__ == '__main__':
    assert sys.argv[1] == '--resume'
    child_resume(Path(sys.argv[3]))
