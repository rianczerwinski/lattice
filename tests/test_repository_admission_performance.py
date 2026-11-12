"""Offline boundary checks: real admission/checkpoint logic, planted native bytes."""
from contextlib import nullcontext
from pathlib import Path
import json
import os

import pytest
from lattice.canonical import canonical_bytes
from lattice import snapshot_repository as sr
from lattice.repository_checkpoint import Checkpoints
from lattice import durability


class Transport:
    """Only native transport is substituted; no durability/integrity oracle."""
    def __init__(self, root):
        self.root = root
        self.snapshots = {}
        self.calls = []
        self.defect = None

    def run(self, args, *, cwd=None, **kwargs):
        self.calls.append(tuple(args))
        output = self.root / ('output-' + str(len(self.calls)))
        if args[0] == 'backup':
            raw = Path(args[args.index('--files-from-raw') + 1]).read_bytes()
            assert raw.endswith(b'\0')
            names = raw[:-1].decode('ascii').split('\0')
            payload = {name: (cwd / name).read_bytes() for name in names}
            snapshot = sr.sha(canonical_bytes([len(self.snapshots), sorted(payload)]))
            tags = [args[i+1] for i, v in enumerate(args) if v == '--tag']
            self.snapshots[snapshot] = {'payload': payload, 'tags': tags}
            output.write_bytes(canonical_bytes({'message_type': 'summary', 'snapshot_id': snapshot}))
        elif args[0] == 'dump':
            raw = self.snapshots[args[1]]['payload'][args[2].lstrip('/')]
            if self.defect == 'dump':
                value = json.loads(raw); value['unit'] = 'wrong'; raw = canonical_bytes(value)
            output.write_bytes(raw)
        elif args[0] == 'restore':
            target = Path(args[args.index('--target')+1])
            for name, raw in self.snapshots[args[1]]['payload'].items():
                if self.defect == 'missing' and name != 'batch.json':
                    continue
                if self.defect == 'payload' and name != 'batch.json':
                    raw = b'wrong'
                if self.defect == 'manifest' and name == 'batch.json':
                    value = json.loads(raw); value['unit'] = 'wrong'; raw = canonical_bytes(value)
                (target / name).write_bytes(raw)
            output.write_bytes(b'')
        elif args[0] == 'snapshots':
            tag = args[args.index('--tag')+1]
            output.write_bytes(canonical_bytes([{'id': key, 'tags': value['tags']}
                for key, value in self.snapshots.items() if tag in value['tags']]))
        else:
            raise AssertionError(args)
        return output


def repository(root, *, transport=None, batch_files=3):
    root.mkdir(exist_ok=True)
    repo = object.__new__(sr.Repository)
    repo.control = root
    repo.path = root / 'fixture-repository'
    repo.repository_id = 'a' * 64
    repo.binary = Path(__file__)  # Identity of the substituted transport implementation.
    repo.limits = sr.RepositoryLimits(batch_files=batch_files, min_free_bytes=1)
    repo._operation = repo._lock = None
    repo.fault = None
    repo.metrics = dict(admitted_files=0, admitted_bytes=0, readback_bytes=0, inherited_payload_reads=0)
    repo.commands = repo.command_seconds = 0
    repo.check = lambda: None
    repo.operation = lambda *_: nullcontext()
    repo.locked = lambda: nullcontext()
    transport = transport or Transport(root)
    repo.run = transport.run
    return repo, transport


def inputs(root, count=3):
    result = {}
    for i in range(count):
        raw = ('payload-' + str(i)).encode()
        path = root / ('input-' + str(i)); path.write_bytes(raw)
        result['o_' + sr.sha(raw)] = (path, sr.sha(raw), len(raw))
    return result


def test_group_orders_data_before_backup_restore_before_receipt(tmp_path, monkeypatch):
    repo, native = repository(tmp_path)
    files = inputs(tmp_path)
    events = []
    original_atomic = sr.atomic
    original_run = repo.run
    def sync(root, paths, directories):
        assert set(paths) == ({repo.control/'batch-first'/'stage'/name for name in [*files, 'batch.json']}
                              | {repo.control/'batch-first'/n for n in ('files.raw', 'file-list.json')})
        assert all(p.exists() for p in directories)
        assert all(sr.identity(repo.control/'batch-first'/'stage'/n) == v[1:] for n,v in files.items())
        events.append('durable')
    def run(args, **kwargs):
        events.append(args[0])
        if args[0] == 'backup':
            assert events[-2] == 'durable'
        return original_run(args, **kwargs)
    def atomic(path, value):
        if path.name == 'receipt.json':
            assert 'restore' in events and events.index('durable') < events.index('backup') < events.index('restore')
            events.append('receipt')
        return original_atomic(path, value)
    monkeypatch.setattr(sr, 'sync_checkpoint', sync)
    monkeypatch.setattr(sr, 'atomic', atomic)
    # Per-file full sync remains allowed for controls, never staged members.
    original_sync = sr.sync_file
    def file_sync(fd):
        events.append('control-fullsync')
        return original_sync(fd)
    monkeypatch.setattr(sr, 'sync_file', file_sync)
    repo.run = run
    store = Checkpoints(repo)
    try:
        receipt = repo.admit('first', files, on_verified=lambda r,m: store.add_batch(r,manifest=m))
        assert events.count('durable') == 1
        assert events.count('control-fullsync') == 2  # intent and receipt only
        assert sum(c[0]=='dump' for c in native.calls) == 1
        assert sum(c[0]=='restore' for c in native.calls) == 1
        assert store.db.execute('SELECT count(*) FROM locations').fetchone()[0] == len(files)
        assert receipt['verified_epoch'] > 0
    finally:
        store.close()


@pytest.mark.parametrize('defect', ['payload', 'manifest', 'missing', 'dump'])
def test_corrupt_native_output_cannot_publish_receipt(tmp_path, defect):
    repo, native = repository(tmp_path)
    native.defect = defect
    with pytest.raises(OSError):
        repo.admit('bad', inputs(tmp_path))
    assert not (tmp_path/'batch-bad'/'receipt.json').exists()


def test_wrong_expected_bytes_rejected_before_barrier_or_native(tmp_path, monkeypatch):
    repo, native = repository(tmp_path)
    data = inputs(tmp_path)
    next(iter(data.values()))[0].write_bytes(b'wrong----')
    monkeypatch.setattr(sr, 'sync_checkpoint', lambda *_: pytest.fail('barrier after bad hash'))
    with pytest.raises(OSError, match='source grew|source truncated|source differs'):
        repo.admit('bad', data)
    assert not any(c[0]=='backup' for c in native.calls)


def test_barrier_failure_retains_reusable_stage_without_receipt(tmp_path, monkeypatch):
    repo, native = repository(tmp_path)
    data = inputs(tmp_path)
    calls=[]
    def fail(*_):
        calls.append(1)
        raise OSError('planted barrier failure')
    monkeypatch.setattr(sr, 'sync_checkpoint', fail)
    with pytest.raises(OSError, match='planted barrier'):
        repo.admit('retry', data)
    assert calls == [1]
    assert not any(c[0]=='backup' for c in native.calls)
    stage=tmp_path/'batch-retry'/'stage'
    inodes={n:(stage/n).stat().st_ino for n in data}
    # Fresh operator; source loss is safe only for already complete staged bytes.
    second, _=repository(tmp_path,transport=native)
    broken={n:(tmp_path/'never-existed',h,size) for n,(_,h,size) in data.items()}
    barriers=[]
    monkeypatch.setattr(sr, 'sync_checkpoint', lambda root,files,dirs: barriers.append(list(files)))
    receipt=second.admit('retry',broken)
    assert len(barriers)==1 and len(barriers[0])==len(data)+3
    assert {n:(stage/n).stat().st_ino for n in data} == inodes
    assert receipt['snapshot'] in native.snapshots


def test_torn_member_repaired_with_independent_hash_on_retry(tmp_path, monkeypatch):
    repo, native = repository(tmp_path)
    data=inputs(tmp_path)
    def fail(*_): raise InterruptedError('before barrier')
    monkeypatch.setattr(sr,'sync_checkpoint',fail)
    with pytest.raises(InterruptedError): repo.admit('torn',data)
    stage=tmp_path/'batch-torn'/'stage'
    name=next(iter(data)); (stage/name).write_bytes(b'torn')
    monkeypatch.setattr(sr,'sync_checkpoint',lambda *_:None)
    repo.admit('torn',data)
    assert sr.identity(stage/name)==data[name][1:]
    assert any(p.suffix=='.incomplete' and p.read_bytes()==b'torn' for p in (stage/'.staging-candidates').iterdir())


@pytest.mark.parametrize('point', ['native-ack','catalog'])
def test_completed_native_unit_reused_after_interruption(tmp_path, point):
    repo,native=repository(tmp_path)
    data=inputs(tmp_path)
    def fail(*_): raise InterruptedError(point)
    if point=='native-ack': repo.fault=fail
    with pytest.raises(InterruptedError):
        repo.admit('reuse',data,on_verified=fail if point=='catalog' else None)
    second,_=repository(tmp_path,transport=native)
    unavailable={n:(tmp_path/'never-existed',h,size) for n,(_,h,size) in data.items()}
    store=Checkpoints(second)
    try:
        receipt=second.admit('reuse',unavailable,on_verified=lambda r,m:store.add_batch(r,manifest=m))
        assert sum(c[0]=='backup' for c in native.calls)==1
        assert sum(c[0]=='restore' for c in native.calls)==1
        assert store.db.execute('SELECT count(*) FROM locations').fetchone()[0]==len(data)
        if point=='catalog':
            prior=sr.document(tmp_path/'batch-reuse'/'receipt.json')
            assert receipt['verified_epoch']==prior['verified_epoch']
    finally: store.close()


def test_manifest_value_is_snapshot_and_receipt_bound(tmp_path):
    repo,native=repository(tmp_path)
    receipt=repo.admit('bound',inputs(tmp_path))
    raw=native.snapshots[receipt['snapshot']]['payload']['batch.json']
    wrong=sr.BatchManifest('b'*64,raw)
    with pytest.raises(OSError,match='snapshot differs'):
        repo.read_batch(receipt['snapshot'],manifest=wrong)
    store=Checkpoints(repo)
    try:
        with pytest.raises(OSError,match='snapshot differs'): store.add_batch(receipt,manifest=wrong)
        changed=json.loads(raw); changed['unit']='forged'
        with pytest.raises(OSError,match='identity differs'):
            store.add_batch(receipt,manifest=sr.BatchManifest(receipt['snapshot'],canonical_bytes(changed)))
        assert store.db.execute('SELECT count(*) FROM imported').fetchone()[0]==0
    finally: store.close()


def test_namespace_generation_barriers_and_single_fetch_per_admission(tmp_path, monkeypatch):
    repo,native=repository(tmp_path,batch_files=2)
    repo.path.mkdir()
    del repo.operation  # The verifier requires the real repository lease.
    data=inputs(tmp_path,5)
    store=Checkpoints(repo)
    groups=[]
    def barrier(root,files,dirs): groups.append((root,tuple(files)))
    monkeypatch.setattr(sr,'sync_checkpoint',barrier)
    old_admit=repo.admit
    node_groups={}
    def admit(unit,files,**kw):
        if '-nodes-' in unit:
            assert set(kw['node_sources']) == set(files)
            node_groups[tmp_path/('batch-'+unit)] = {v[0] for v in files.values()}
        return old_admit(unit,files,**kw)
    repo.admit=admit
    old_run=repo.run
    def run(args, **kw):
        if args[0]=='backup' and kw['cwd'].parent in node_groups:
            root=kw['cwd'].parent
            assert any(g[0]==root and set(g[1])==node_groups[root] for g in groups)
        return old_run(args, **kw)
    repo.run=run
    observations=[('files/'+str(i),*item) for i,item in enumerate(data.values())]
    expected={name:(h,size) for name,_,h,size in observations}
    try:
        result=store.publish('tree',observations,expected=expected)
        assert result['repository_verified']
        generated=[g for g in groups if g[0] in node_groups and set(g[1])==node_groups[g[0]]]
        assert len(generated)>1
        assert all(1<=len(g[1])<=2 for g in generated)
        native_backups=[c for c in native.calls if c[0]=='backup']
        dumps=[c for c in native.calls if c[0]=='dump' and c[2]=='/batch.json']
        restores=[c for c in native.calls if c[0]=='restore']
        assert len(dumps)==len(native_backups)==len(restores)
        assert {e['path']:(e['sha256'],e['byte_count']) for e in store.entries(result['namespace'])}==expected
    finally: store.close()


def test_grouped_fallback_files_dirs_then_single_hardware_flush(tmp_path,monkeypatch):
    files=[tmp_path/'a',tmp_path/'b']
    for p in files:p.write_bytes(b'planted')
    events=[]
    monkeypatch.setattr(durability,'sync_volume',lambda root:False)
    monkeypatch.setattr(durability.os,'fsync',lambda fd:events.append('file-fsync'))
    monkeypatch.setattr(durability,'sync_directory',lambda path:events.append('directory'))
    monkeypatch.setattr(durability,'sync_file',lambda fd:events.append('hardware-flush'))
    durability.sync_checkpoint(tmp_path,files,{tmp_path})
    assert events==['file-fsync','file-fsync','directory','hardware-flush']


def test_volume_barrier_error_never_downgrades(tmp_path,monkeypatch):
    def fail(root):raise OSError('native I/O')
    monkeypatch.setattr(durability,'sync_volume',fail)
    monkeypatch.setattr(durability,'sync_file',lambda fd:pytest.fail('downgraded'))
    with pytest.raises(OSError,match='native I/O'):
        durability.sync_checkpoint(tmp_path,[],{tmp_path})


def test_interruption_during_staging_retains_completed_member(tmp_path, monkeypatch):
    repo,native=repository(tmp_path)
    data=inputs(tmp_path)
    original=sr.StagingBatch.stage
    count=[]
    def interrupt(self,path,*args,**kw):
        original(self,path,*args,**kw)
        count.append(path)
        if len(count)==1: raise InterruptedError('partial group')
    monkeypatch.setattr(sr.StagingBatch,'stage',interrupt)
    with pytest.raises(InterruptedError,match='partial group'):
        repo.admit('partial',data)
    first=count[0]; inode=first.stat().st_ino
    assert not any(c[0]=='backup' for c in native.calls)
    monkeypatch.setattr(sr.StagingBatch,'stage',original)
    second,_=repository(tmp_path,transport=native)
    second.admit('partial',data)
    assert first.stat().st_ino==inode
    assert sum(c[0]=='backup' for c in native.calls)==1


def test_verified_flow_does_not_hide_corrupt_imported_metadata(tmp_path):
    repo,native=repository(tmp_path)
    store=Checkpoints(repo)
    data=inputs(tmp_path)
    try:
        receipt=repo.admit('cached',data,on_verified=lambda r,m:store.add_batch(r,manifest=m))
        store.db.execute('UPDATE imported SET raw=? WHERE snapshot=?',(b'{}',receipt['snapshot']))
        store.db.commit()
        with pytest.raises(OSError,match='cached repository batch differs'):
            repo.admit('cached',data,on_verified=lambda r,m:store.add_batch(r,manifest=m))
        assert sum(c[0]=='backup' for c in native.calls)==1
    finally:store.close()


@pytest.fixture(params=[True, False], ids=['clone', 'fallback'])
def admission_transport(request, monkeypatch):
    """Exercise both transport branches without invoking a native program."""
    from lattice import snapshot_capture as capture
    calls = []
    def clone(descriptor, target):
        calls.append(target)
        if not request.param:
            return False
        target.write_bytes(os.pread(descriptor, os.fstat(descriptor).st_size, 0))
        return True
    monkeypatch.setattr(capture, '_try_clone_extent', clone)
    return request.param, calls


def test_admission_uses_independent_verified_transport_once(tmp_path, monkeypatch, admission_transport):
    from lattice import snapshot_capture as capture
    cloned, calls = admission_transport
    repo, native = repository(tmp_path)
    data = inputs(tmp_path, 1)
    name, (source, digest, size) = next(iter(data.items()))
    original_identity, original_hash = sr.identity, capture._hash
    hashes = []
    def identity(path, check=None):
        assert not (path.parent.name == '.staging-candidates' and path.name.startswith(name + '.')), 'transport candidate rehashed'
        return original_identity(path, check)
    def hashed(path, check=None):
        hashes.append(path)
        return original_hash(path, check)
    monkeypatch.setattr(sr, 'identity', identity)
    monkeypatch.setattr(capture, '_hash', hashed)
    monkeypatch.setattr(capture, 'sync_file', lambda *_: pytest.fail('per-payload full sync replaced group barrier'))
    receipt = repo.admit('clone-aware', data)
    staged = tmp_path/'batch-clone-aware'/'stage'/name
    assert len(calls) == 1 and calls[0].name.startswith(name + '.')
    assert len(hashes) == int(cloned)
    assert staged.stat().st_ino != source.stat().st_ino
    assert staged.read_bytes() == source.read_bytes()
    source.write_bytes(b'later source edit')
    assert sr.sha(staged.read_bytes()) == digest and staged.stat().st_size == size
    assert receipt['snapshot'] in native.snapshots
    assert sum(c[0] == 'restore' for c in native.calls) == 1
    assert repo.metrics['readback_bytes'] == size


@pytest.mark.parametrize('defect', ['oversized', 'truncated', 'corrupt'])
def test_admission_exact_full_source_rejected_before_upload(tmp_path, admission_transport, defect):
    repo, native = repository(tmp_path)
    data = inputs(tmp_path, 1)
    name, (source, _, _) = next(iter(data.items()))
    raw = source.read_bytes()
    source.write_bytes(raw + b'x' if defect == 'oversized' else raw[:-1] if defect == 'truncated' else b'X' * len(raw))
    with pytest.raises(OSError, match='source differs'):
        repo.admit('bad-full-object', data)
    assert not (tmp_path/'batch-bad-full-object'/'stage'/name).exists()
    assert not (tmp_path/'batch-bad-full-object'/'receipt.json').exists()
    assert not any(c[0] == 'backup' for c in native.calls)


@pytest.mark.parametrize('defect', ['growth', 'truncation'])
def test_admission_rejects_source_change_during_transport(tmp_path, monkeypatch, admission_transport, defect):
    from lattice import snapshot_capture as capture
    repo, native = repository(tmp_path)
    data = inputs(tmp_path, 1)
    name, (source, _, _) = next(iter(data.items()))
    original_clone = capture._try_clone_extent
    def mutate(descriptor, target):
        # Happens after copy_extent's descriptor and size observation.
        if defect == 'growth':
            with source.open('ab') as output:
                output.write(b'appended after opening')
        else:
            source.write_bytes(b'')
        return original_clone(descriptor, target)
    monkeypatch.setattr(capture, '_try_clone_extent', mutate)
    with pytest.raises(OSError, match='differs|truncated'):
        repo.admit('changing', data)
    stage = tmp_path/'batch-changing'/'stage'
    assert not (stage/name).exists()
    assert list((stage/'.staging-candidates').glob(name + '.*.tmp'))
    assert not any(c[0] == 'backup' for c in native.calls)


def test_clone_interruption_retains_candidate_and_reuses_completed_member(tmp_path, monkeypatch):
    from lattice import snapshot_capture as capture
    repo, native = repository(tmp_path)
    data = inputs(tmp_path, 2)
    names = list(data)
    interrupted = []
    def clone(descriptor, target):
        raw = os.pread(descriptor, os.fstat(descriptor).st_size, 0)
        if target.name.startswith(names[1] + '.'):
            target.write_bytes(raw[:2])
            interrupted.append(target)
            raise InterruptedError('planted clone interruption')
        target.write_bytes(raw)
        return True
    monkeypatch.setattr(capture, '_try_clone_extent', clone)
    with pytest.raises(InterruptedError, match='clone interruption'):
        repo.admit('partial-clone', data)
    stage = tmp_path/'batch-partial-clone'/'stage'
    inode = (stage/names[0]).stat().st_ino
    assert not (stage/names[1]).exists() and interrupted[0].read_bytes() == b'pa'
    assert not any(c[0] == 'backup' for c in native.calls)
    data[names[0]][0].rename(tmp_path/'completed-source-unavailable')
    monkeypatch.setattr(capture, '_try_clone_extent', lambda *_: False)
    second, _ = repository(tmp_path, transport=native)
    second.admit('partial-clone', data)
    assert (stage/names[0]).stat().st_ino == inode
    assert interrupted[0].read_bytes() == b'pa'
    assert sum(c[0] == 'backup' for c in native.calls) == 1
    assert sum(c[0] == 'restore' for c in native.calls) == 1


def test_clone_staging_retains_allocation_hooks(tmp_path, monkeypatch, admission_transport):
    from lattice import backup_allocation
    events = []
    class Observer:
        def watch(self, path, **kwargs): events.append(('watch', path))
        def replace(self, path): events.append(('replace', path))
        def settle(self, path): events.append(('settle', path))
    observer = Observer()
    monkeypatch.setattr(backup_allocation, 'current', lambda: observer)
    monkeypatch.setattr(sr, 'allocation_observer', lambda: observer)
    source, target = tmp_path/'source', tmp_path/'payload'
    source.write_bytes(b'owned bytes')
    group = sr.StagingBatch(tmp_path)
    group.stage_file(target, (sr.sha(b'owned bytes'), 11), source, check=lambda: None)
    candidate = admission_transport[1][0]
    assert ('watch', tmp_path) in events and ('watch', candidate) in events
    assert events.index(('replace', target)) < events.index(('settle', target))
    assert ('settle', candidate) in events
    assert group.files == [target]
    assert tmp_path/'.staging-candidates' in group.directories


def test_admission_guard_keeps_capture_append_semantics(tmp_path, admission_transport):
    from lattice import snapshot_capture as capture
    source, target = tmp_path/'historical', tmp_path/'extent'
    source.write_bytes(b'prefix')
    planned = capture._identity(source.stat())
    with source.open('ab') as output:
        output.write(b'later bytes')
    assert capture.copy_extent(source, target, planned, lambda: None,
                               expected_sha=sr.sha(b'prefix'), durable=False) == (sr.sha(b'prefix'), 6)
    assert target.read_bytes() == b'prefix'
    assert target.stat().st_ino != source.stat().st_ino


def test_admission_delta_preserves_clone_required_refusal(tmp_path, monkeypatch):
    from lattice import snapshot_capture as capture
    source, target = tmp_path/'sealed', tmp_path/'target'
    source.write_bytes(b'sealed')
    monkeypatch.setattr(capture, '_try_clone_extent', lambda *_: False)
    with pytest.raises(capture.SnapshotResourceRefusal, match='clone required'):
        capture.copy_extent(source, target, capture._identity(source.stat()), lambda: None,
                            durable=False, require_clone=True, exact_object=True)
    assert not target.exists()
