"""Native local repositories; planted bytes supply the independent oracle."""
from pathlib import Path
import json
import os
import shutil
import sys
import time

import pytest

from lattice.snapshot_index import SnapshotResourceRefusal
from lattice.snapshot_repository import Repository, RepositoryLimits, document, sha, native_error_record
from lattice.repository_checkpoint import Checkpoints
from lattice.repository_verification import Scrubber, verify_namespace
from ops.source_verification import native_restic


def test_native_error_record_retains_completed_topology_diagnostics():
    error = TimeoutError('native topology invalidation persisted')
    error.topology_invalidations = [{
        'round': 1, 'topology': {'pid': 123, 'stage': 'identity-before',
                                'errno': 3, 'exit_confirmed': False},
        'pending_members': [123],
    }]
    value = native_error_record(ExceptionGroup('native failure', [error]))
    retained = json.loads(json.dumps(value))['errors'][0]
    assert retained['topology_invalidations'] == error.topology_invalidations
    assert retained['type'] == 'TimeoutError'
    assert native_error_record(None) is None


@pytest.fixture
def repo(tmp_path):
    return Repository.initialize(tmp_path / 'repository', tmp_path / 'recovery-kit', tmp_path / 'control', binary=native_restic(),
                                 limits=RepositoryLimits(command_seconds=30, min_free_bytes=1024))


@pytest.mark.parametrize(('stream', 'descriptor'), [('stdout', 1), ('stderr', 2)])
def test_native_command_retains_only_its_bounded_output(repo, tmp_path, stream, descriptor):
    cap = 64 * 1024
    repo.limits = RepositoryLimits(command_seconds=10, command_output_bytes=cap, min_free_bytes=1024)
    producer = tmp_path / 'fast-native-output'
    producer.write_text(f'#!{sys.executable}\nimport os\n'
                        f'for _ in range(64): os.write({descriptor}, b"x" * {cap})\n')
    producer.chmod(0o700)
    repo.binary = producer

    prior = set(repo.control.glob('native-*'))
    with pytest.raises(SnapshotResourceRefusal, match='native command output budget'):
        repo.run(['snapshots', '--json'])

    operation, = set(repo.control.glob('native-*')) - prior
    retained = document(operation / 'result.json')
    assert (operation / stream).stat().st_size == cap
    assert (operation / stream).read_bytes() == b'x' * cap
    assert retained[stream + '_bytes'] == cap
    assert retained['returncode'] is not None


def files(tmp_path, **values):
    result = {}
    for name, raw in values.items():
        path = tmp_path / name
        path.write_bytes(raw)
        result[name] = (path, sha(raw), len(raw))
    return result


@pytest.mark.oracle
def test_native_admission_lost_ack_recovers_without_source_or_old_installation(repo, tmp_path):
    planted = b'completed round\npending request\nadmitted prefix'
    inputs = files(tmp_path, payload=planted)
    def interrupt(phase, unit):
        assert phase == 'native-ack'
        raise InterruptedError('planted lost acknowledgment')
    repo.fault = interrupt
    with pytest.raises(InterruptedError, match='lost acknowledgment'):
        repo.admit('first', inputs)
    assert not (repo.control / 'batch-first' / 'receipt.json').exists()
    before = repo.snapshots('lattice-unit:' + sha((repo.control / 'batch-first' / 'intent.json').read_bytes()))
    assert len(before) == 1
    inputs['payload'][0].rename(tmp_path / 'source-unavailable')
    repo.fault = None
    receipt = repo.admit('first', inputs)
    assert receipt['snapshot'] == before[0]['id']
    assert repo.dump(receipt['snapshot'], 'payload').read_bytes() == planted
    # Deduplication does not waive newly admitted logical readback.
    other = files(tmp_path, duplicate=planted)
    second = repo.admit('second', other)
    assert second['verified_epoch'] >= receipt['verified_epoch']
    assert repo.metrics['readback_bytes'] == 2 * len(planted)
    # New operator uses only copied kit + repository, not original catalog/code.
    shutil.copytree(repo.kit, tmp_path / 'independent-kit')
    recovered = Repository(repo.path, tmp_path / 'independent-kit', tmp_path / 'new-control', limits=repo.limits)
    assert recovered.dump(receipt['snapshot'], 'payload').read_bytes() == planted
    assert document(recovered.dump(receipt['snapshot'], 'batch.json'))['files']['payload']['sha256'] == sha(planted)


@pytest.mark.oracle
def test_wrong_source_and_changed_intent_refuse(repo, tmp_path):
    inputs = files(tmp_path, payload=b'right')
    inputs['payload'][0].write_bytes(b'wrong')
    with pytest.raises(OSError, match='source differs'):
        repo.admit('bad', inputs)
    assert repo.snapshots('lattice-unit:' + sha((repo.control / 'batch-bad' / 'intent.json').read_bytes())) == []
    changed = files(tmp_path, payload=b'other')
    with pytest.raises(OSError, match='intent changed'):
        repo.admit('bad', changed)


@pytest.mark.oracle
def test_wrong_repository_recovery_binding_refuses_native_config(repo, tmp_path):
    from lattice.snapshot_repository import atomic
    copied = tmp_path/'misbound-kit'
    shutil.copytree(repo.kit, copied)
    setting = document(copied/'recovery.json')
    setting['repository_id'] = '0'*64
    atomic(copied/'recovery.json', setting)
    with pytest.raises(OSError, match='wrong native repository'):
        Repository(repo.path,copied,tmp_path/'misbound-control',limits=repo.limits)


def observation(tmp_path, name, raw):
    source = tmp_path / ('source-' + sha(name.encode()))
    source.write_bytes(raw)
    return (name, source, sha(raw), len(raw))


def oracle(observations):
    return {name:(digest,size) for name,_,digest,size in observations}


@pytest.mark.oracle
def test_shared_namespace_interrupted_publication_exact_resume_and_catalog_free_restore(repo, tmp_path):
    store = Checkpoints(repo)
    base_inputs = [observation(tmp_path, name, raw) for name,raw in {
        'blobs/first':b'immutable response',
        'conversation/round-1':b'completed round one',
        'conversation/pending':b'pending request exactly',
        'diagnostics/attempt/stdout':b'admitted prefix\nraw partial',
    }.items()]
    expected = oracle(base_inputs)
    first = store.publish('baseline', base_inputs, expected=expected)
    first_root = store.load(first['snapshot'])
    original_entry = store.lookup(first_root['namespace'], 'conversation/round-1')
    original_selected = (repo.control / 'selected.json').read_bytes()
    # A zero-change checkpoint emits no namespace nodes or payload admissions.
    unchanged = store.publish('nochange', [], baseline=first['snapshot'], expected=expected)
    assert unchanged['namespace'] == first['namespace']
    assert unchanged['new_namespace_nodes'] == 0
    assert unchanged['metrics']['admitted_files'] == 1  # root control only
    before_interrupt = (repo.control / 'selected.json').read_bytes()
    update = [observation(tmp_path, 'diagnostics/attempt/stdout', b'admitted prefix\nnew version'),
              observation(tmp_path, 'conversation/round-2', b'completed round two')]
    expected.update(oracle(update))
    def before_root(phase, unit):
        if phase == 'before-root':
            raise InterruptedError('planted before root publication')
    repo.fault = before_root
    with pytest.raises(InterruptedError, match='before root'):
        store.publish('next', update, baseline=unchanged['snapshot'], expected=expected)
    assert (repo.control / 'selected.json').read_bytes() == before_interrupt
    snapshots_before = {v['id'] for v in repo.snapshots('lattice-purpose:data')}
    for _, source, _, _ in update:
        source.rename(source.with_name(source.name + '-unavailable'))
    repo.fault = None
    second = store.publish('next', update, baseline=unchanged['snapshot'], expected=expected)
    snapshots_after = {v['id'] for v in repo.snapshots('lattice-purpose:data')}
    assert snapshots_after - snapshots_before == {second['snapshot']}
    assert store.lookup(second['namespace'], 'conversation/round-1') == original_entry
    assert second['metrics']['inherited_payload_reads'] == 0
    assert original_selected != (repo.control / 'selected.json').read_bytes()
    # Retain both diagnostic versions through their exact roots.
    assert store.lookup(first['namespace'], 'diagnostics/attempt/stdout')['sha256'] == sha(b'admitted prefix\nraw partial')
    body = store.load(second['snapshot'])
    missing = json.loads(json.dumps(body))
    missing['batches'] = []
    with pytest.raises(OSError, match='dependency missing'):
        verify_namespace(store, missing, expected=expected)
    with pytest.raises(OSError, match='independent expected membership'):
        verify_namespace(store, body, expected={**expected,'omitted/new/dependency':(sha(b'missing'),7)})
    bad_parent = json.loads(json.dumps(body))
    bad_parent['parent_sha256'] = '0'*64
    with pytest.raises(OSError, match='parent binding differs'):
        verify_namespace(store, bad_parent)
    missing_nodes = json.loads(json.dumps(body))
    missing_nodes['batches'] = [receipt for receipt in body['batches'] if not store.db.execute(
        "SELECT 1 FROM locations WHERE snapshot=? AND member LIKE 'n_%'", (receipt['snapshot'],)).fetchone()]
    with pytest.raises(OSError, match='node batch dependency missing'):
        verify_namespace(store, missing_nodes)
    # Disconnected installation/catalog recovery uses the separate key/binary kit.
    shutil.copytree(repo.kit, tmp_path / 'offline-kit')
    fresh_repo = Repository(repo.path, tmp_path / 'offline-kit', tmp_path / 'offline-control', limits=repo.limits)
    fresh = Checkpoints(fresh_repo)
    destination = tmp_path / 'recovered'
    result = fresh.restore(second['snapshot'], destination)
    assert result['restored'] and result['lattice_detachment_verified'] is False
    observed = {p.relative_to(destination).as_posix():(sha(p.read_bytes()),p.stat().st_size) for p in destination.rglob('*') if p.is_file()}
    assert observed == expected
    assert (destination / 'conversation/round-1').read_bytes() == b'completed round one'
    assert (destination / 'conversation/pending').read_bytes() == b'pending request exactly'
    # Actual missing native ancestry is refused even when the catalog is cached.
    ancestor = repo.path / 'snapshots' / first['snapshot']
    ancestor.rename(tmp_path / 'retained-missing-ancestor')
    with pytest.raises(OSError, match='ancestor missing'):
        verify_namespace(store, body)
    fresh.close()
    store.close()


@pytest.mark.oracle
@pytest.mark.parametrize('history_files', [8, 128])
def test_fixed_delta_native_command_cost_and_no_old_logical_payload_reads(repo, tmp_path, history_files, monkeypatch):
    store = Checkpoints(repo)
    inputs = [observation(tmp_path, 'history/'+str(n), ('payload-%04d'%n).encode()) for n in range(history_files)]
    expected = oracle(inputs)
    first = store.publish('scale', inputs, expected=expected)
    old_payload_snapshots = {row[0] for row in store.db.execute("SELECT DISTINCT snapshot FROM locations WHERE member LIKE 'o_%'")}
    for _, source, _, _ in inputs:
        source.rename(source.with_name(source.name+'-held'))
    # Same-size raw replacement requires a new digest; mtime never selects reuse.
    update = [observation(tmp_path, 'history/0', b'changed-0000')]
    assert update[0][3] == inputs[0][3]
    expected.update(oracle(update))
    calls = []
    real_run = repo.run
    def observed_run(arguments, **kwargs):
        calls.append(list(arguments))
        return real_run(arguments, **kwargs)
    monkeypatch.setattr(repo, 'run', observed_run)
    started = time.monotonic()
    result = store.publish('warmdelta', update, baseline=first['snapshot'], expected=expected)
    elapsed = time.monotonic()-started
    # These transcripts are independent of the producer's zero-read counter.
    for argv in calls:
        if argv[0] == 'restore':
            assert argv[1] not in old_payload_snapshots
        if argv[0] == 'dump' and argv[1] in old_payload_snapshots:
            assert argv[2] == '/batch.json'
    assert result['metrics']['inherited_payload_reads'] == 0
    assert result['new_namespace_nodes'] < 16
    assert len(calls) < 30  # Three bounded admissions, never one command per file.
    measured = {'history_files':history_files, 'fixed_delta_files':1, 'fixed_delta_bytes':len(b'changed-0000'),
                'native_commands':len(calls), 'elapsed_seconds':elapsed, 'new_namespace_nodes':result['new_namespace_nodes'],
                'metrics':result['metrics'], 'argv':calls,
                'basis':'old source unavailable; no old logical object restore/dump; native metadata/pack reads remain'}
    (tmp_path/'warm-measurement.json').write_text(json.dumps(measured,indent=2)+'\n')
    store.close()


@pytest.mark.oracle
def test_scrub_coverage_survives_catalog_loss_and_refusal_is_not_corruption(repo, tmp_path, monkeypatch):
    from lattice.snapshot_index import SnapshotResourceRefusal
    store = Checkpoints(repo)
    store.publish('scrubbase', [observation(tmp_path,'data',b'retained byte identity')])
    scrub = Scrubber(store)
    scrub.enroll()
    population = scrub.status()['population_bytes']
    first_size = store.db.execute('SELECT bytes FROM coverage ORDER BY enrolled,snapshot LIMIT 1').fetchone()[0]
    result = scrub.step(max_bytes=first_size,max_seconds=60)
    assert result['completed_batches_this_step'] == 1
    assert 0 < result['checked_bytes'] < population
    checked = store.db.execute('SELECT snapshot,last_verified FROM coverage WHERE checked_bytes>0').fetchone()
    fresh_repo = Repository(repo.path,repo.kit,tmp_path/'coverage-recovery-control',limits=repo.limits)
    fresh = Checkpoints(fresh_repo)
    recovered = Scrubber(fresh)
    recovered.enroll()
    assert recovered.status()['checked_bytes'] == result['checked_bytes']
    assert fresh.db.execute('SELECT last_verified FROM coverage WHERE snapshot=?',(checked[0],)).fetchone()[0] == checked[1]
    # New arrivals have later enrollment priority than the already waiting work.
    prior_waiter = fresh.db.execute('SELECT snapshot FROM coverage ORDER BY CASE WHEN last_verified=0 THEN enrolled ELSE last_verified END,snapshot LIMIT 1').fetchone()[0]
    receipt = fresh_repo.admit('arrival', files(tmp_path, arrival=b'new data'))
    recovered.enroll()
    assert fresh.db.execute('SELECT snapshot FROM coverage ORDER BY CASE WHEN last_verified=0 THEN enrolled ELSE last_verified END,snapshot LIMIT 1').fetchone()[0] == prior_waiter
    read_batch = fresh_repo.read_batch
    refused = []
    def refuse(native, **kwargs):
        if native == prior_waiter:
            refused.append(native)
            raise SnapshotResourceRefusal('planted bounded readback refusal')
        return read_batch(native, **kwargs)
    monkeypatch.setattr(fresh_repo,'read_batch',refuse)
    with pytest.raises(SnapshotResourceRefusal,match='planted bounded'):
        recovered.step(max_bytes=repo.limits.batch_bytes,max_seconds=60)
    assert refused == [prior_waiter]
    assert recovered.status()['failed_batches'] == 0
    assert fresh_repo.snapshots('lattice-purpose:health') == []
    fresh.close()
    store.close()


def corrupt_native_blob(repo, digest, retained):
    """Locate a planted plaintext through native indexes; change only its fixture pack."""
    for identifier in repo.run(['list','index']).read_text().splitlines():
        value = json.loads(repo.run(['cat','index',identifier]).read_bytes())
        for pack in value['packs']:
            for blob in pack['blobs']:
                if blob['type'] == 'data' and blob['id'] == digest:
                    path = repo.path / 'data' / pack['id'][:2] / pack['id']
                    shutil.copyfile(path, retained)
                    # Native packs are read-only. This exact synthetic pack is
                    # owned by this fixture; retain its bytes before faulting it.
                    original_mode = path.stat().st_mode & 0o777
                    path.chmod(original_mode | 0o200)
                    with path.open('r+b') as stream:
                        stream.seek(blob['offset'] + min(32,blob['length']-1))
                        current = stream.read(1)
                        stream.seek(-1, os.SEEK_CUR)
                        stream.write(bytes([current[0] ^ 1]))
                    path.chmod(original_mode)
                    return path
    pytest.fail('planted corruption did not reach native data blob')


@pytest.mark.oracle
def test_old_corruption_inherits_old_epoch_then_scrub_blocks_all_roots_and_survives_catalog_loss(repo, tmp_path):
    store = Checkpoints(repo)
    # Short random payload is exactly one native data blob; no model/private data.
    raw = os.urandom(32768)
    old = [observation(tmp_path, 'immutable/old', raw)]
    expected = oracle(old)
    first = store.publish('oldbase', old, expected=expected)
    old_entry = store.lookup(first['namespace'], 'immutable/old')
    corrupt_native_blob(repo, sha(raw), tmp_path / 'original-pack-retained')
    delta = [observation(tmp_path,'immutable/new',b'new independent admission')]
    expected.update(oracle(delta))
    second = store.publish('warm', delta, baseline=first['snapshot'], expected=expected)
    assert store.lookup(second['namespace'],'immutable/old')['verified_epoch'] == old_entry['verified_epoch']
    assert store.load(second['snapshot'])['repository_qualification']['inherited_bytes_freshly_verified'] is False
    assert second['metrics']['inherited_payload_reads'] == 0
    selected_before = (repo.control / 'selected.json').read_bytes()
    with pytest.raises(OSError):
        Scrubber(store).step(max_bytes=repo.limits.batch_bytes*10, max_seconds=120)
    assert (repo.control / 'selected.json').read_bytes() == selected_before
    assert Scrubber(store).status()['failed_batches'] == 1
    with pytest.raises(OSError, match='known repository corruption'):
        verify_namespace(store, store.load(second['snapshot']))
    fresh_repo = Repository(repo.path,repo.kit,tmp_path/'new-health-control',limits=repo.limits)
    fresh = Checkpoints(fresh_repo)
    # Health is repository-retained, not merely a local catalog flag.
    with pytest.raises(OSError, match='known repository corruption'):
        verify_namespace(fresh, {'repository_id':repo.repository_id})
    fresh.close()
    store.close()


@pytest.mark.oracle
def test_new_corruption_refuses_before_root_preserving_previous_publication(repo,tmp_path):
    store = Checkpoints(repo)
    first = store.publish('healthy', [observation(tmp_path,'old',b'old retained good')])
    before = (repo.control/'selected.json').read_bytes()
    raw = os.urandom(32768)
    def damage(phase, unit):
        if phase == 'native-ack' and '-objects-' in unit:
            corrupt_native_blob(repo,sha(raw),tmp_path/'new-corrupt-original-retained')
    repo.fault = damage
    with pytest.raises(OSError, match='native restic restore exited'):
        store.publish('newcorrupt', [observation(tmp_path,'new',raw)], baseline=first['snapshot'])
    assert (tmp_path/'new-corrupt-original-retained').is_file()
    assert not (repo.control/'batch-newcorrupt-objects-0'/'receipt.json').exists()
    assert (repo.control/'selected.json').read_bytes() == before
    assert document(repo.control/'checkpoint-newcorrupt'/'status.json')['phase'] == 'failed'
    store.close()


@pytest.mark.oracle
@pytest.mark.concurrency
def test_killed_staging_resumes_same_checkpoint_without_replaying_completed_batch(repo, tmp_path, monkeypatch):
    """Real SIGKILL while batch two is partial; batch one's source is absent on resume."""
    from dataclasses import replace
    import subprocess
    import sys
    repo.limits = replace(repo.limits, batch_files=1)
    store = Checkpoints(repo)
    first = store.publish('retainedbase', [observation(tmp_path, 'base', b'previous selected root')])
    selected = (repo.control/'selected.json').read_bytes()
    updates = [observation(tmp_path, 'a', b'completed batch one'),
               observation(tmp_path, 'b', b'B'*(3*1024*1024))]
    binding = {'repository':str(repo.path),'kit':str(repo.kit),'control':str(repo.control),
               'limits':vars(repo.limits),'baseline':first['snapshot'],
               'updates':[(name,str(source),digest,size) for name,source,digest,size in updates]}
    request = tmp_path/'kill-request.json'
    request.write_text(json.dumps(binding))
    marker = tmp_path/'partial-stage.json'
    code = r'''import json,sys,threading
from pathlib import Path
from lattice.snapshot_repository import Repository,RepositoryLimits
from lattice.repository_checkpoint import Checkpoints
v=json.loads(Path(sys.argv[1]).read_text())
repo=Repository(v['repository'],v['kit'],v['control'],limits=RepositoryLimits(**v['limits']))
store=Checkpoints(repo)
original=repo.check
work=repo.control/'batch-killedstage-objects-1'
def observe():
    original()
    for path in work.rglob('*'):
        if path.is_file() and (path.name.startswith('o_') or path.name.endswith('.tmp')) and 0<path.stat().st_size<v['updates'][1][3]:
            Path(sys.argv[2]).write_text(json.dumps({'partial':str(path),'size':path.stat().st_size}))
            threading.Event().wait()
repo.check=observe
store.publish('killedstage',v['updates'],baseline=v['baseline'])
'''
    log = tmp_path/'staging-child.log'
    with log.open('wb') as output:
        child = subprocess.Popen([sys.executable,'-c',code,str(request),str(marker)],stdout=output,stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic()+60
            while not marker.exists() and child.poll() is None and time.monotonic()<deadline:
                time.sleep(0.05)
            assert marker.exists(), log.read_text()
            child.kill()
            assert child.wait(timeout=10) != 0
        finally:
            if child.poll() is None:
                child.kill()
                child.wait(timeout=10)
    partial = json.loads(marker.read_text())
    partial_path = Path(partial['partial'])
    partial_bytes = partial_path.read_bytes()
    assert 0 < len(partial_bytes) < updates[1][3]
    first_work = repo.control/'batch-killedstage-objects-0'
    receipt_bytes = (first_work/'receipt.json').read_bytes()
    receipt = document(first_work/'receipt.json')
    assert (repo.control/'selected.json').read_bytes() == selected
    second_work = repo.control/'batch-killedstage-objects-1'
    intent = (second_work/'intent.json').read_bytes()
    assert not repo.snapshots('lattice-unit:'+sha(intent))
    assert not (second_work/'receipt.json').exists()
    updates[0][1].rename(tmp_path/'completed-source-unavailable')
    calls = []
    run = repo.run
    def observed(arguments, **kwargs):
        calls.append((list(arguments),kwargs.get('cwd')))
        return run(arguments,**kwargs)
    monkeypatch.setattr(repo,'run',observed)
    resumed = store.publish('killedstage',updates,baseline=first['snapshot'])
    assert resumed['repository_verified']
    assert (first_work/'receipt.json').read_bytes() == receipt_bytes
    assert (second_work/'intent.json').read_bytes() == intent
    assert partial_path.read_bytes() == partial_bytes
    assert not any(args[0]=='backup' and cwd==first_work/'stage' for args,cwd in calls)
    assert not any(args[0]=='restore' and args[1]==receipt['snapshot'] for args,_ in calls)
    assert repo.snapshots('lattice-unit:'+sha((first_work/'intent.json').read_bytes()))[0]['id'] == receipt['snapshot']
    second = document(second_work/'receipt.json')
    readback,_ = repo.read_batch(second['snapshot'])
    assert (readback/('o_'+updates[1][2])).read_bytes() == b'B'*(3*1024*1024)
    store.close()


@pytest.mark.oracle
def test_scrub_local_enospc_is_unavailable_without_health_or_coverage_and_retries(repo,tmp_path,monkeypatch):
    import errno
    store=Checkpoints(repo)
    root=store.publish('spacebase',[observation(tmp_path,'data',b'healthy retained data')])
    selected=(repo.control/'selected.json').read_bytes()
    scrub=Scrubber(store)
    scrub.enroll()
    before=store.db.execute('SELECT snapshot,last_verified,checked_bytes,error FROM coverage ORDER BY snapshot').fetchall()
    first_size=store.db.execute('SELECT bytes FROM coverage ORDER BY enrolled,snapshot LIMIT 1').fetchone()[0]
    mkdir=Path.mkdir
    reached=[]
    def full(path,*args,**kwargs):
        if path.parent==repo.control and path.name.startswith('readback-'):
            reached.append(str(path))
            raise OSError(errno.ENOSPC,'planted local readback allocation full',str(path))
        return mkdir(path,*args,**kwargs)
    with monkeypatch.context() as patch:
        patch.setattr(Path,'mkdir',full)
        with pytest.raises(OSError,match='planted local readback') as refused:
            scrub.step(max_bytes=first_size,max_seconds=60)
        assert refused.value.errno==errno.ENOSPC
    assert scrub.status()['failed_batches']==0
    assert len(reached)>=1
    assert store.db.execute('SELECT snapshot,last_verified,checked_bytes,error FROM coverage ORDER BY snapshot').fetchall()==before
    assert repo.snapshots('lattice-purpose:health')==[]
    assert (repo.control/'selected.json').read_bytes()==selected
    from lattice.repository_verification import scrub_state
    with pytest.raises(OSError,match='unresolved scrub intent'):
        verify_namespace(store,store.load(root['snapshot']))
    assert verify_namespace(store,store.load(root['snapshot']),recovery=True)['repository_integrity']['state']=='unavailable'
    check=next(iter(scrub_state(store)['pending'].values()))
    result=scrub.recover(check['check_id'],max_bytes=first_size,max_seconds=60)
    assert result['checked_bytes']==first_size
    assert verify_namespace(store,store.load(root['snapshot']))['namespace_consistent']
    store.close()


@pytest.mark.oracle
def test_native_restore_local_failure_does_not_publish_corruption(repo,tmp_path,monkeypatch):
    from lattice.snapshot_repository import NativeCommandFailure
    from lattice.repository_verification import health
    store=Checkpoints(repo)
    receipt=repo.admit('nativefailure',files(tmp_path,payload=b'healthy native bytes'))
    store.add_batch(receipt)
    scrub=Scrubber(store)
    scrub.enroll()
    before=store.db.execute('SELECT snapshot,last_verified,checked_bytes,error FROM coverage').fetchall()
    obstacle=tmp_path/'not-a-directory'
    obstacle.write_bytes(b'owned fixture prevents local restore allocation')
    run=repo.run
    reached=[]
    def unavailable(arguments,**kwargs):
        if arguments[0]=='restore':
            arguments=list(arguments)
            arguments[arguments.index('--target')+1]=str(obstacle/'child')
            reached.append(arguments)
        return run(arguments,**kwargs)
    with monkeypatch.context() as patch:
        patch.setattr(repo,'run',unavailable)
        with pytest.raises(NativeCommandFailure,match='native restic restore exited'):
            scrub.step(max_bytes=repo.limits.batch_bytes,max_seconds=60)
    assert len(reached)==1
    assert store.db.execute('SELECT snapshot,last_verified,checked_bytes,error FROM coverage').fetchall()==before
    assert document(repo.control/'scrub-status.json')['outcome']=='unavailable'
    assert repo.snapshots('lattice-purpose:health')==[]
    from lattice.repository_verification import scrub_state
    assert health(store,recovery=True)['state']=='unavailable'
    with pytest.raises(OSError,match='unresolved scrub intent'): health(store)
    check=next(iter(scrub_state(store)['pending'].values()))
    result=scrub.recover(check['check_id'],max_bytes=repo.limits.batch_bytes,max_seconds=60)
    assert result['checked_bytes']==check['byte_count']
    assert health(store)['state']=='healthy'
    store.close()


@pytest.mark.oracle
def test_namespace_staging_partial_write_is_retained_and_reconstructed(repo,tmp_path,monkeypatch):
    store=Checkpoints(repo)
    try:
        planted=b'completed response'
        updates=[observation(tmp_path,'round',planted)]
        expected=oracle(updates)
        home=repo.control/'checkpoint-nodeinterruption'
        node_work=repo.control/'batch-nodeinterruption-nodes-0'
        candidates=node_work/'node-sources'/'.staging-candidates'
        opened=Path.open
        partial=[]
        class InterruptedWriter:
            def __init__(self,stream,path):
                self.stream,self.path=stream,path
            def __enter__(self):
                return self
            def __exit__(self,*args):
                return self.stream.__exit__(*args)
            def __getattr__(self,key):
                return getattr(self.stream,key)
            def write(self,raw):
                count=max(1,len(raw)//2)
                assert count<len(raw)
                self.stream.write(raw[:count])
                self.stream.flush()
                observed=self.path.read_bytes()
                assert observed==raw[:count]
                partial.append((self.path,observed,bytes(raw)))
                raise InterruptedError('planted node staging interruption')
        def interrupted(path,mode='r',*args,**kwargs):
            stream=opened(path,mode,*args,**kwargs)
            if ('x' in mode and path.parent==candidates
                    and path.name.startswith('n_') and path.suffix=='.tmp'):
                return InterruptedWriter(stream,path)
            return stream
        with monkeypatch.context() as patch:
            patch.setattr(Path,'open',interrupted)
            with pytest.raises(InterruptedError,match='node staging interruption'):
                store.publish('nodeinterruption',updates)
        assert len(partial)==1
        path,raw,complete=partial[0]
        assert 0<len(raw)<len(complete)
        assert path.read_bytes()==raw
        assert not (node_work/'receipt.json').exists()
        assert not (home/'result.json').exists()
        assert not (repo.control/'selected.json').exists()
        failure=(home/'failure.json').read_bytes()
        assert document(home/'failure.json')['type']=='InterruptedError'
        assert 'node staging interruption' in document(home/'failure.json')['message']
        request=(home/'request.json').read_bytes()
        receipt=repo.control/'batch-nodeinterruption-objects-0'/'receipt.json'
        original=receipt.read_bytes()
        updates[0][1].rename(tmp_path/'node-source-unavailable')
        assert not updates[0][1].exists()
        result=store.publish('nodeinterruption',updates)
        assert result['repository_verified']
        assert receipt.read_bytes()==original
        assert (home/'request.json').read_bytes()==request
        assert (home/'failure.json').read_bytes()==failure
        assert path.read_bytes()==raw, 'partial candidate bytes changed after continuation'
        body=store.load(result['snapshot'])
        assert verify_namespace(store,body,expected=expected)['external_membership_compared']
        entry=store.lookup(body['namespace'],'round')
        assert repo.dump(entry['snapshot'],entry['member']).read_bytes()==planted
    finally:
        store.close()


@pytest.mark.oracle
def test_health_loss_after_actual_corruption_is_unavailable_from_fresh_controls(repo,tmp_path,monkeypatch):
    from lattice.repository_verification import health
    from lattice.snapshot_repository import RepositoryIntegrityError
    store=Checkpoints(repo)
    raw=os.urandom(32768)
    root=store.publish('healthloss',[observation(tmp_path,'retained',raw)])
    selected=(repo.control/'selected.json').read_bytes()
    corrupt_native_blob(repo,sha(raw),tmp_path/'healthloss-original-pack')
    scrub=Scrubber(store)
    scrub.enroll()
    admit=repo.admit
    reached=[]
    def fail_result(unit,inputs,*,purpose='data',operation_lease=None):
        if purpose=='health':
            reached.append(unit)
            raise OSError('planted final native health publication unavailable')
        return admit(unit,inputs,purpose=purpose,operation_lease=operation_lease)
    with monkeypatch.context() as patch:
        patch.setattr(repo,'admit',fail_result)
        with pytest.raises(OSError,match='planted final native health'):
            scrub.step(max_bytes=repo.limits.batch_bytes*10,max_seconds=120)
    assert len(reached)==1  # Actual authenticated pack damage reached final publication.
    assert scrub.status()['checked_bytes']==0
    assert (repo.control/'selected.json').read_bytes()==selected
    fresh_repo=Repository(repo.path,repo.kit,tmp_path/'healthloss-fresh',limits=repo.limits)
    fresh=Checkpoints(fresh_repo)
    with pytest.raises(OSError,match='integrity unavailable'):
        health(fresh)
    assert health(fresh,recovery=True)['state']=='unavailable'
    body=fresh.load(root['snapshot'])
    assert verify_namespace(fresh,body,recovery=True)['repository_integrity']['state']=='unavailable'
    with pytest.raises(OSError,match='integrity unavailable'):
        fresh.publish('mustnotselect',[],baseline=root['snapshot'])
    assert not (fresh_repo.control/'selected.json').exists()
    # Explicit resolution publishes the retained actual finding, never success.
    check=next(iter(__import__('lattice.repository_verification',fromlist=['scrub_state']).scrub_state(store)['pending'].values()))
    with pytest.raises(RepositoryIntegrityError):
        scrub.recover(check['check_id'],max_bytes=repo.limits.batch_bytes*10,max_seconds=120)
    with pytest.raises(RepositoryIntegrityError,match='known repository corruption'):
        health(fresh)
    with pytest.raises(RepositoryIntegrityError):
        Scrubber(fresh).recover(check['check_id'],max_bytes=repo.limits.batch_bytes*10,max_seconds=120)
    assert (repo.control/'selected.json').read_bytes()==selected
    fresh.close();store.close()


@pytest.mark.oracle
@pytest.mark.parametrize('fault',['enospc','ack','intent'])
def test_scrub_intent_recovery_and_exact_resolution(repo,tmp_path,monkeypatch,fault):
    import errno
    from lattice.repository_verification import health,scrub_state
    store=Checkpoints(repo)
    root=store.publish('intentcase',[observation(tmp_path,'retained',b'completed round and pending request')])
    selected=(repo.control/'selected.json').read_bytes()
    scrub=Scrubber(store);scrub.enroll()
    target,size=store.db.execute('SELECT snapshot,bytes FROM coverage ORDER BY enrolled,snapshot LIMIT 1').fetchone()
    admit,read=repo.admit,repo.read_batch
    reads=[]
    def observe(native,**kwargs):
        if native==target:
            # This assertion also rejects the absent-intent falsifier.
            assert any(v['snapshot']==target for v in scrub_state(store)['pending'].values()), 'target read lacks repository-visible intent'
            reads.append(native)
            if fault=='enospc':
                raise OSError(errno.ENOSPC,'planted target read ENOSPC')
        return read(native,**kwargs)
    def unavailable(unit,inputs,*,purpose='data',operation_lease=None):
        if purpose=='scrub-intent':
            raise OSError('planted intent admission unavailable')
        return admit(unit,inputs,purpose=purpose,operation_lease=operation_lease)
    def ack(phase,unit):
        if unit.startswith('scrubresult'):
            raise RuntimeError('planted scrub result acknowledgment loss')
    with monkeypatch.context() as patch:
        patch.setattr(repo,'read_batch',observe)
        if fault=='intent': patch.setattr(repo,'admit',unavailable)
        if fault=='ack': patch.setattr(repo,'fault',ack)
        with pytest.raises((OSError,RuntimeError),match='planted'):
            scrub.step(max_bytes=size,max_seconds=120)
    assert (repo.control/'selected.json').read_bytes()==selected
    assert scrub.status()['checked_bytes']==0
    state=scrub_state(store)
    if fault=='intent':
        assert reads==[] and state['intents']=={}
        assert health(store)['state']=='healthy'
        assert scrub.step(max_bytes=size,max_seconds=120)['completed_batches_this_step']==1
        # The falsifier bypasses intent publication and reaches the real target
        # read. The read-boundary assertion must reject it before proof starts.
        # The preceding successful step advanced coverage; bind this probe to
        # the next real frontier target, not the target already checked above.
        omitted_target,_=store.db.execute('SELECT snapshot,bytes FROM coverage ORDER BY CASE WHEN last_verified=0 THEN enrolled ELSE last_verified END,snapshot LIMIT 1').fetchone()
        omitted_intents=[]
        omitted_reads=[]
        def omitted(unit,inputs,*,purpose='data',operation_lease=None):
            if purpose=='scrub-intent':
                intent=document(inputs['scrub-intent.json'][0])
                assert intent['snapshot']==omitted_target
                omitted_intents.append(intent)
                return {'snapshot':'0'*64}
            return admit(unit,inputs,purpose=purpose,operation_lease=operation_lease)
        def require_intent(native,**kwargs):
            if native==omitted_target:
                omitted_reads.append(native)
                assert any(v['snapshot']==native for v in scrub_state(store)['pending'].values()), 'target read lacks repository-visible intent'
            return read(native,**kwargs)
        with monkeypatch.context() as patch:
            patch.setattr(repo,'admit',omitted)
            patch.setattr(repo,'read_batch',require_intent)
            with pytest.raises(AssertionError,match='target read lacks repository-visible intent'):
                scrub.step(max_bytes=repo.limits.batch_bytes,max_seconds=120)
        assert len(omitted_intents)==1 and omitted_reads==[omitted_target]
    else:
        assert reads==[target]
        check=next(iter(state['intents'].values()))
        fresh_repo=Repository(repo.path,repo.kit,tmp_path/'intent-fresh',limits=repo.limits)
        fresh=Checkpoints(fresh_repo);recovery=Scrubber(fresh)
        if fault=='enospc':
            assert health(fresh,recovery=True)['state']=='unavailable'
            with pytest.raises(OSError,match='unresolved scrub intent'): health(fresh)
            # Ignoring pending evidence is rejected by the same observation.
            with monkeypatch.context() as patch:
                patch.setattr(__import__('lattice.repository_verification',fromlist=['scrub_state']),'scrub_state',lambda *_a,**_k:{'pending':{},'corrupt':[],'metadata_records':0})
                with pytest.raises(AssertionError):
                    assert health(fresh,recovery=True)['state']=='unavailable', 'ignored-pending falsifier'
            restored=fresh.restore(root['snapshot'],tmp_path/'warning-recovery')
            assert restored['repository_integrity']['state']=='unavailable'
            assert (tmp_path/'warning-recovery/retained').read_bytes()==b'completed round and pending request'
        else:
            original=next(iter(state['resolved'].values()))
            with monkeypatch.context() as patch:
                patch.setattr(fresh_repo,'read_batch',lambda *_a,**_kw:pytest.fail('ack reconciliation repeated target read'))
                # enroll only uses dumps; completed native result needs no readback replay.
                result=recovery.recover(check['check_id'],max_bytes=size,max_seconds=120)
                assert result['resolution']==original
        if fault=='enospc': recovery.recover(check['check_id'],max_bytes=size,max_seconds=120)
        assert recovery.status()['checked_bytes']==size
        assert health(fresh)['state']=='healthy'
        # Old successful resolution cannot settle a new unique check of same target.
        newer={**check,'check_id':'b'*32}
        from lattice.snapshot_repository import atomic,identity
        path=tmp_path/'newer-intent.json';atomic(path,newer)
        fresh_repo.admit('newerintent',{'scrub-intent.json':(path,*identity(path))},purpose='scrub-intent')
        assert len(scrub_state(fresh)['pending'])==1
        with pytest.raises(OSError,match='unresolved scrub intent'): health(fresh)
        with pytest.raises(OSError,match='reconstruction bound'): scrub_state(fresh,max_records=1)
        recovery.recover(newer['check_id'],max_bytes=size,max_seconds=120)
        assert health(fresh)['state']=='healthy'
        # Native unreadability is unavailable, not a fabricated corruption verdict.
        dump=fresh_repo.dump
        def missing(native,member,**kw):
            if member=='scrub.json': raise OSError('planted unreadable resolution')
            return dump(native,member,**kw)
        with monkeypatch.context() as patch:
            patch.setattr(fresh_repo,'dump',missing)
            assert health(fresh,recovery=True)['state']=='unavailable'
        fresh.close()
    store.close()
