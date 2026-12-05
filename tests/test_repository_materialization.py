"""Native, fresh-process recovery with independently planted namespace truth."""
import json
import os
from pathlib import Path
import subprocess
import sys
from dataclasses import replace

import pytest

from lattice.repository_checkpoint import Checkpoints
from lattice.snapshot_repository import Repository, RepositoryLimits, atomic, document, sha
from ops.source_verification import native_restic


CHILD = r'''
import json, os, signal, sys
from pathlib import Path
from lattice.repository_checkpoint import Checkpoints
from lattice.snapshot_repository import Repository, RepositoryLimits
request = json.loads(Path(sys.argv[1]).read_text())
repo = Repository(request['repository'],request['kit'],request['control'],limits=RepositoryLimits(**request['limits']))
store = Checkpoints(repo)
if request.get('stop_initialization'):
    from lattice import repository_checkpoint
    home = Path(request['operation'])
    def pause(boundary):
        if request['stop_initialization'] == boundary:
            print(json.dumps({'initialization':boundary}),flush=True)
            signal.pause()
    original_sync = repository_checkpoint.sync_directory
    def sync(path):
        original_sync(path)
        if Path(path) == home and (home/'payload').is_dir():
            pause('payload')
    repository_checkpoint.sync_directory = sync
    original_atomic = repository_checkpoint.atomic
    def save(path,value):
        original_atomic(path,value)
        if Path(path) == home/'request.json':
            pause('intent' if value['payload_identity'] is None else 'bound')
    repository_checkpoint.atomic = save
original = repo.dump
def dump(snapshot,member,**kwargs):
    with open(request['trace'],'a') as stream:
        stream.write(json.dumps([snapshot,member])+'\n')
        stream.flush()
        os.fsync(stream.fileno())
    if member == request.get('forbidden'):
        raise AssertionError('completed file downloaded again')
    return original(snapshot,member,**kwargs)
repo.dump = dump
if request.get('stop'):
    def stop(phase,unit):
        if phase == 'restore-unit':
            print(json.dumps({'completed':unit}),flush=True)
            signal.pause()
    repo.fault = stop
result = store.restore(request['snapshot'],request['destination'],resume=request['operation'])
print(json.dumps(result),flush=True)
store.close()
'''


@pytest.fixture
def native(tmp_path):
    repo = Repository.initialize(tmp_path/'repository',tmp_path/'kit',tmp_path/'control',
        binary=native_restic(),
        limits=RepositoryLimits(batch_files=8,batch_bytes=32768,large_file_bytes=1048576,
                                command_seconds=40,min_free_bytes=1024))
    store = Checkpoints(repo)
    truth = {'a/first':b'first durable response\x00', 'b':b'pending request\n', 'z/last':bytes(range(256))*100}
    source = tmp_path/'source'
    source.mkdir()
    changes = []
    for number,(name,raw) in enumerate(truth.items()):
        path = source/str(number)
        path.write_bytes(raw)
        changes.append((name,path,sha(raw),len(raw)))
    result = store.publish('materialization',changes,expected={k:(sha(v),len(v)) for k,v in truth.items()})
    yield store,result,truth,source
    store.close()


def compare(root,truth):
    assert {str(p.relative_to(root)) for p in root.rglob('*') if p.is_file()} == set(truth)
    assert {str(p.relative_to(root)) for p in root.rglob('*') if p.is_dir()} == {'a','z'}
    for name,raw in truth.items():
        assert (root/name).read_bytes() == raw
        assert (root/name).stat().st_mode & 0o777 == 0o600
    assert all(p.stat().st_mode & 0o777 == 0o700 for p in root.rglob('*') if p.is_dir())


@pytest.mark.parametrize('boundary',['intent','payload','bound','payload-refusals'])
def test_initialization_killed_child_resumes_same_destination(native,tmp_path,boundary):
    store,result,truth,_ = native
    destination = tmp_path/'initialized'
    home = tmp_path/'.initialized.repository-restore'
    request = {'repository':str(store.repo.path),'kit':str(store.repo.kit),
        'control':str(tmp_path/'child-control'),'limits':vars(store.repo.limits),
        'snapshot':result['snapshot'],'destination':str(destination),'operation':str(home),
        'trace':str(tmp_path/'initialization-trace.jsonl'),'stop_initialization':boundary.removesuffix('-refusals')}
    path = tmp_path/'initialization-request.json'
    atomic(path,request)
    child = subprocess.Popen([sys.executable,'-c',CHILD,str(path)],stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
    try:
        import selectors
        with selectors.DefaultSelector() as ready:
            ready.register(child.stdout,selectors.EVENT_READ)
            assert ready.select(timeout=90), 'initialization boundary not reached'
        line = child.stdout.readline()
        assert line, child.stderr.read()
        assert json.loads(line) == {'initialization':request['stop_initialization']}
        child.kill()
        child.communicate(timeout=10)
        assert child.returncode < 0
    finally:
        if child.poll() is None:
            child.kill()
            child.communicate(timeout=10)
    assert not destination.exists()
    import sqlite3
    with sqlite3.connect(home/'state.sqlite3') as state:
        assert state.execute('SELECT count(*) FROM completed').fetchone()[0] == 0
    stage = home/'payload'
    inode = stage.stat().st_ino if stage.exists() else None
    assert boundary != 'intent' or not stage.exists()
    assert boundary == 'intent' or stage.is_dir() and not any(stage.iterdir())
    # Keep the exact pre-resume state even when the regression detects a defect.
    atomic(tmp_path/'interruption-evidence.json',{'boundary':boundary,
        'returncode':child.returncode,'destination':str(destination),
        'payload_inode':inode,'retained_request':document(home/'request.json') if (home/'request.json').exists() else None})
    request.pop('stop_initialization')
    request['control'] = str(tmp_path/'fresh-control')
    atomic(tmp_path/'fresh-request.json',request)
    if boundary == 'payload-refusals':
        # The intent does not authorize adopting arbitrary contents or mode.
        (stage/'unrelated').write_bytes(b'preserve initialization evidence')
        with pytest.raises(OSError,match='initialization payload differs'):
            store.restore(result['snapshot'],destination)
        assert (stage/'unrelated').read_bytes() == b'preserve initialization evidence'
        (stage/'unrelated').rename(tmp_path/'unrelated-preserved')
        stage.chmod(0o755)
        with pytest.raises(OSError,match='initialization payload differs'):
            store.restore(result['snapshot'],destination)
        stage.chmod(0o700)
        # An unrelated destination must refuse even while initialization awaits
        # its inode binding; preserve it outside the destination before retry.
        destination.mkdir()
        (destination/'keep').write_bytes(b'unrelated destination')
        with pytest.raises(OSError,match='initialization ownership differs'):
            store.restore(result['snapshot'],destination)
        assert (destination/'keep').read_bytes() == b'unrelated destination'
        destination.rename(tmp_path/'unrelated-destination-preserved')
    resumed = subprocess.run([sys.executable,'-c',CHILD,str(tmp_path/'fresh-request.json')],
        capture_output=True,text=True,timeout=120)
    atomic(tmp_path/'resume-evidence.json',{'returncode':resumed.returncode,'stdout':resumed.stdout,'stderr':resumed.stderr})
    assert resumed.returncode == 0,resumed.stderr
    assert json.loads(resumed.stdout)['restored']
    compare(destination,truth)
    assert destination.stat().st_mode & 0o777 == 0o700
    assert inode is None or destination.stat().st_ino == inode
    status = document(home/'status.json')
    assert status['phase'] == 'complete' and status['remaining_units'] == 0
    assert status['complete_units'] == len(truth)


def test_initialization_refuses_unowned_stages_and_destinations(native,tmp_path):
    store,result,_,_ = native
    for kind in ('empty-stage','populated-stage','redirected-stage','destination'):
        destination = tmp_path/kind
        home = tmp_path/('.'+kind+'.repository-restore')
        home.mkdir()
        stage = home/'payload'
        if kind == 'redirected-stage':
            stage.symlink_to(tmp_path/'absent-unrelated-target',target_is_directory=True)
        else:
            target = destination if kind == 'destination' else stage
            target.mkdir()
            if kind != 'empty-stage':
                (target/'keep').write_bytes(b'unrelated evidence')
        before = (stage if kind != 'destination' else destination).lstat()
        with pytest.raises(FileExistsError):
            store.restore(result['snapshot'],destination)
        assert not (home/'request.json').exists()
        assert (stage if kind != 'destination' else destination).lstat().st_ino == before.st_ino
        if kind in ('populated-stage','destination'):
            assert (target/'keep').read_bytes() == b'unrelated evidence'
        if kind == 'redirected-stage':
            assert stage.is_symlink() and not stage.exists()


def test_killed_child_catalog_free_resume_and_refusals(native,tmp_path):
    store,result,truth,source = native
    destination = tmp_path/'restored'
    home = tmp_path/'.restored.repository-restore'
    request = {'repository':str(store.repo.path),'kit':str(store.repo.kit),
        'control':str(tmp_path/'child-control'),'limits':vars(store.repo.limits),
        'snapshot':result['snapshot'],'destination':str(destination),'operation':str(home),
        'trace':str(tmp_path/'first-trace.jsonl'),'stop':True}
    path = tmp_path/'child-request.json'
    atomic(path,request)
    child = subprocess.Popen([sys.executable,'-c',CHILD,str(path)],stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
    try:
        line = child.stdout.readline()
        assert line, child.stderr.read()
        assert json.loads(line) == {'completed':'a/first'}
        child.kill()
        child.communicate(timeout=10)
        assert child.returncode < 0
    finally:
        if child.poll() is None:
            child.kill()
            child.communicate(timeout=10)
    assert document(home/'status.json')['complete_units'] == 1
    # A separate catalog must encounter the same operation fence.
    from lattice.repository_checkpoint import materialization_lock
    with materialization_lock(home):
        with pytest.raises(BlockingIOError):
            store.restore(result['snapshot'],destination)
    first = home/'payload/a/first'
    inode = first.stat().st_ino
    # Original material and both old derived catalogs are unavailable by alias.
    source.rename(tmp_path/'source-unavailable')
    store.close()
    store.repo.control.rename(tmp_path/'catalog-unavailable')
    (tmp_path/'child-control').rename(tmp_path/'child-catalog-unavailable')
    forbidden = 'o_'+sha(truth['a/first'])
    request.update(control=str(tmp_path/'fresh-control'),stop=False,forbidden=forbidden,
                   trace=str(tmp_path/'resume-trace.jsonl'))
    resume_path = tmp_path/'resume-request.json'
    atomic(resume_path,request)
    fresh = Repository(store.repo.path,store.repo.kit,tmp_path/'inspection-control',limits=store.repo.limits)
    reopened = Checkpoints(fresh)
    # Fixture teardown owns this reopened connection only.
    store.db = reopened.db
    try:
        # Same-length corruption must fail before admitting any further payload.
        first.write_bytes(b'X'*len(truth['a/first']))
        with pytest.raises(OSError,match='completed output differs'):
            reopened.restore(result['snapshot'],destination)
        failure = document(home/'status.json')
        assert failure['failed_units'] == 1
        assert failure['active_unit']['path'] == 'a/first'
        assert first.read_bytes() == b'X'*len(truth['a/first'])
        first.write_bytes(truth['a/first'])
        with pytest.raises(OSError,match='resume binding differs'):
            reopened.restore(result['snapshot'],destination,configuration={'changed':True})
        from lattice import repository_checkpoint
        original_identity = repository_checkpoint.identity
        def changed_code(path, *args):
            digest, size = original_identity(path, *args)
            return ('0'*64, size) if Path(path).name == 'repository_backup.py' else (digest, size)
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(repository_checkpoint, 'identity', changed_code)
            with pytest.raises(OSError,match='resume binding differs'):
                reopened.restore(result['snapshot'],destination)
        original_limits = fresh.limits
        fresh.limits = replace(fresh.limits,batch_files=7)
        with pytest.raises(OSError,match='resume binding differs'):
            reopened.restore(result['snapshot'],destination)
        fresh.limits = original_limits
        # Explicitly pointing a different destination at this home refuses.
        with pytest.raises(OSError,match='resume home differs'):
            reopened.restore(result['snapshot'],tmp_path/'different',resume=home)
        changed = reopened.publish('differentroot',[],baseline=result['snapshot'])
        with pytest.raises(OSError,match='resume binding differs'):
            reopened.restore(changed['snapshot'],destination)
        completed = subprocess.run([sys.executable,'-c',CHILD,str(resume_path)],capture_output=True,text=True,timeout=120)
        assert completed.returncode == 0,completed.stderr
        assert json.loads(completed.stdout)['restored']
        assert (destination/'a/first').stat().st_ino == inode
        assert forbidden not in {json.loads(line)[1] for line in Path(request['trace']).read_text().splitlines()}
        compare(destination,truth)
        atomic(tmp_path/'recovery-evidence.json',{'first_inode_before':inode,
            'first_inode_after':(destination/'a/first').stat().st_ino,
            'forbidden_native_member':forbidden,'resume_trace':request['trace'],
            'snapshot':result['snapshot'],'truth':{name:sha(raw) for name,raw in truth.items()},
            'resumed_result':json.loads(completed.stdout)})
        assert document(home/'status.json')['remaining_units'] == 0
        # Recovery preserves health's explicit warning policy on retained success.
        reopened.db.execute('CREATE TABLE IF NOT EXISTS health(snapshot TEXT PRIMARY KEY,raw BLOB NOT NULL)')
        reopened.db.execute('INSERT INTO health VALUES(?,?)',('known',b'{}'))
        reopened.db.commit()
        assert reopened.restore(result['snapshot'],destination)['repository_integrity']['state'] == 'corrupt'
        with pytest.raises(OSError,match='known repository corruption'):
            reopened.publish('healthrefusal',[],baseline=changed['snapshot'])
    finally:
        reopened.close()


@pytest.mark.parametrize('boundary',['restore-before-publication','restore-after-publication'])
def test_publication_boundary_retains_units_and_unrelated_destination(native,tmp_path,boundary):
    store,result,truth,_ = native
    destination = tmp_path/'published'
    def interrupt(phase,unit):
        if phase == boundary:
            raise InterruptedError('planted publication interruption')
    store.repo.fault = interrupt
    with pytest.raises(InterruptedError,match='publication interruption'):
        store.restore(result['snapshot'],destination)
    home = tmp_path/'.published.repository-restore'
    assert document(home/'status.json')['complete_units'] == len(truth)
    if boundary == 'restore-before-publication':
        destination.mkdir()
        (destination/'unrelated').write_bytes(b'keep')
        with pytest.raises(OSError,match='ownership differs'):
            store.restore(result['snapshot'],destination)
        assert (destination/'unrelated').read_bytes() == b'keep'
        destination.rename(tmp_path/'unrelated-preserved')
    store.repo.fault = None
    original = store.repo.dump
    def no_payload(snapshot,member,**kwargs):
        assert not member.startswith('o_'),'completed unit re-downloaded'
        return original(snapshot,member,**kwargs)
    store.repo.dump = no_payload
    assert store.restore(result['snapshot'],destination)['restored']
    compare(destination,truth)
    # Extra output is rejected even after publication and retained success.
    (destination/'extra').write_bytes(b'unrelated evidence')
    with pytest.raises(OSError,match='membership differs'):
        store.restore(result['snapshot'],destination)


def test_active_partial_evidence_and_exact_retry(native,tmp_path,monkeypatch):
    from lattice import repository_checkpoint
    store,result,truth,_ = native
    destination = tmp_path/'partial'
    home = tmp_path/'.partial.repository-restore'
    original_stage = repository_checkpoint.stage_verified
    retained = []
    def interrupt(path, expected, write, *, check):
        # The first receipt must already be durable when the second unit fails.
        assert document(home/'status.json')['complete_units'] == 1
        def partial(output):
            output.write(b'interrupted active evidence')
            output.flush()
            raise InterruptedError('active copy interrupted')
        try:
            return original_stage(path,expected,partial,check=check)
        finally:
            retained.extend((p,p.read_bytes()) for p in (home/'.staging-candidates').iterdir() if p.is_file())
    def choose(path, expected, write, *, check):
        if document(home/'status.json')['complete_units'] == 1:
            return interrupt(path,expected,write,check=check)
        return original_stage(path,expected,write,check=check)
    with monkeypatch.context() as patch:
        patch.setattr(repository_checkpoint,'stage_verified',choose)
        with pytest.raises(InterruptedError,match='active copy interrupted'):
            store.restore(result['snapshot'],destination)
    failed = document(home/'status.json')
    assert failed['complete_units'] == 1 and failed['failed_units'] == 1
    assert failed['active_unit']['path'] == 'b' and failed['remaining_units'] == 2
    assert retained
    original_dump = store.repo.dump
    def no_completed(native,member,**kwargs):
        assert member != 'o_'+sha(truth['a/first']), 'completed payload read again'
        return original_dump(native,member,**kwargs)
    with monkeypatch.context() as patch:
        patch.setattr(store.repo,'dump',no_completed)
        store.restore(result['snapshot'],destination)
    assert all(path.read_bytes() == raw for path,raw in retained)
    compare(destination,truth)


def test_exclusive_publication_rejects_empty_destination_and_rename_mutant(tmp_path,monkeypatch):
    from lattice import repository_checkpoint
    stage, destination = tmp_path/'stage', tmp_path/'unrelated'
    stage.mkdir()
    destination.mkdir()
    inode = destination.stat().st_ino
    def assertion(publish):
        with pytest.raises(FileExistsError):
            publish(stage,destination)
        assert destination.stat().st_ino == inode and stage.is_dir()
    assertion(repository_checkpoint.publish_materialization)
    # An ordinary rename is the concrete unsafe implementation. The same
    # assertion must reject it; retain both moved directories for diagnosis.
    with pytest.raises(pytest.fail.Exception,match='DID NOT RAISE'):
        assertion(os.rename)
    assert destination.stat().st_ino != inode
