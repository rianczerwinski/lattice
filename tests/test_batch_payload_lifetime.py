"""Real admission/retirement policy with modeled native I/O and recorded disposal.

No unlink is permitted. Accounting subtracts recorded, exact file dispositions;
it is a logical lifetime oracle, not physical disk/native qualification.
"""
from contextlib import closing
from dataclasses import replace
import os
from pathlib import Path

import pytest

from lattice import payload_scratch as payload, snapshot_repository as native
from lattice.snapshot_index import SnapshotCancelled, SnapshotResourceRefusal
from test_payload_lifecycle import RecordedRepository, environment, scope, sandbox, no_deletion


@pytest.fixture
def fixture(sandbox, monkeypatch):
    environment(sandbox)
    repo = RecordedRepository(sandbox)
    calls = []
    retire = payload.PayloadScratch.retire
    def record(path, directory):
        # Exact ownership and durable independent receipt at EVERY disposal.
        with __import__('sqlite3').connect(repo.control/'payload-scratch.sqlite3') as db:
            row = db.execute('SELECT scopes.id,scopes.authority FROM paths JOIN scopes ON scopes.id=paths.scope WHERE paths.path=?', (str(path.relative_to(repo.control)),)).fetchone()
        assert row and row[0].startswith('batch-') and row[1]
        calls.append((path, directory))
    monkeypatch.setattr(payload.PayloadScratch, 'retire', lambda self, **kw: retire(self, **kw, dispose=record))
    source = sandbox/'input'
    source.write_bytes(b'planted independently verified payload'*128)
    files = {'data':(source,*native.identity(source))}
    with repo.operation() as lease, closing(scope(sandbox,lease)) as owner:
        repo.payload_scratch = owner
        yield repo, lease, owner, files, calls, retire


def test_successful_batches_bound_scratch_before_whole_job_success(fixture):
    repo, lease, owner, files, calls, _ = fixture
    peaks = []
    run = repo.run
    def observed(args, **kw):
        result = run(args, **kw)
        retired = {p for p,d in calls if not d}
        allocated = [p for p in repo.control.rglob('*') if p.is_file() and
                     ('stage' in p.parts or p.parent.name.startswith('readback-'))]
        peaks.append(sum(p.stat().st_size for p in allocated if p not in retired))
        return result
    repo.run = observed
    sizes = []
    for i in range(4):
        receipt = repo.admit('bounded'+str(i), files, operation_lease=lease)
        manifest = repo.native[receipt['snapshot']][1]['batch.json']
        sizes.append(2*(files['data'][2]+len(manifest)))
        assert owner.status()['state'] == 'awaiting-success'
        assert owner.db.execute("SELECT count(*) FROM paths WHERE scope LIKE 'batch-%' AND done=0").fetchone()[0] == 0
        assert owner.db.execute("SELECT count(*) FROM roots WHERE scope LIKE 'batch-%' AND ready=1 AND planned=0").fetchone()[0] == 0
    import json
    (repo.control/'fixture-accounting.json').write_text(json.dumps({'observed_logical_scratch_bytes':peaks,'two_copy_bounds':sizes,'retired_files':[str(p) for p,d in calls if not d]},indent=2)+'\n')
    assert max(peaks) <= max(sizes)
    assert repo.uploads == repo.reads == 4
    assert len([p for p,d in calls if not d and p.name=='data']) == 8
    assert files['data'][0].is_file()


@pytest.mark.parametrize('boundary', ['before-receipt', 'after-receipt', 'during-retirement'])
def test_interruption_preserves_authority_and_resume_does_not_recopy(fixture, monkeypatch, boundary):
    repo, lease, owner, files, calls, retire = fixture
    atomic = native.atomic
    authorize = payload.PayloadScratch.authorize_admission
    def stop_atomic(path, value):
        if path.name == 'receipt.json':
            raise InterruptedError('before durable receipt')
        return atomic(path,value)
    with monkeypatch.context() as fault:
        if boundary == 'before-receipt':
            fault.setattr(native,'atomic',stop_atomic)
        elif boundary == 'after-receipt':
            fault.setattr(payload.PayloadScratch,'authorize_admission',lambda self: (_ for _ in ()).throw(InterruptedError('after durable receipt')))
        else:
            fault.setattr(payload.PayloadScratch,'retire',lambda self,**kw: (_ for _ in ()).throw(InterruptedError('during retirement')))
        with pytest.raises(InterruptedError):
            repo.admit('interrupted',files,operation_lease=lease)
    assert calls == []
    assert repo.uploads == repo.reads == 1
    authority_rows = owner.db.execute("SELECT authority FROM scopes WHERE id LIKE 'batch-%'").fetchall()
    assert (authority_rows[0][0] is not None) == (boundary == 'during-retirement')
    source = files['data'][0]
    source.rename(source.with_name('retained-source'))
    fresh = RecordedRepository(source.parent)
    fresh.native = repo.native
    fresh.payload_scratch = owner
    result = fresh.admit('interrupted',files,operation_lease=lease)
    assert fresh.uploads == 0
    assert fresh.reads == (1 if boundary == 'before-receipt' else 0)
    assert result['files']['data']['sha256'] == files['data'][1]
    assert calls and all(p.name in ('data','batch.json') for p,d in calls if not d)
    count = len(calls)
    assert fresh.admit('interrupted',files,operation_lease=lease) == result
    assert len(calls) == count
    assert (repo.control/'batch-interrupted/intent.json').exists()
    assert (repo.control/'batch-interrupted/receipt.json').exists()


def test_failed_verification_and_ambiguous_native_unit_never_retire(fixture, monkeypatch):
    repo, lease, owner, files, calls, _ = fixture
    run = repo.run
    def corrupt(args, **kw):
        out = run(args, **kw)
        if args[0] == 'restore':
            (Path(args[args.index('--target')+1])/'data').write_bytes(b'corrupt')
        return out
    with monkeypatch.context() as fault:
        fault.setattr(repo,'run',corrupt)
        with pytest.raises(native.RepositoryIntegrityError,match='readback differs'):
            repo.admit('failed',files,operation_lease=lease)
    assert calls == []
    assert not (repo.control/'batch-failed/receipt.json').exists()
    repo.snapshots = lambda tag: [{'id':'1'*64},{'id':'2'*64}]
    with pytest.raises(OSError,match='ambiguous'):
        repo.admit('ambiguous',files,operation_lease=lease)
    assert calls == []
    assert owner.db.execute("SELECT count(*) FROM scopes WHERE id LIKE 'batch-%' AND authority IS NOT NULL").fetchone()[0] == 0


def test_pending_cleanup_bounds_next_allocation_and_is_cancel_resumable(fixture, monkeypatch):
    repo, lease, owner, files, calls, retire = fixture
    repo.limits = replace(repo.limits,command_seconds=0.03)
    with monkeypatch.context() as fault:
        fault.setattr(payload.PayloadScratch,'retire',lambda self,**kw:self.status())
        with pytest.raises(SnapshotResourceRefusal,match='retirement pending'):
            repo.admit('first',files,operation_lease=lease)
        with pytest.raises(SnapshotResourceRefusal,match='retirement pending'):
            repo.admit('second',files,operation_lease=lease)
    assert repo.uploads == repo.reads == 1
    assert not (repo.control/'batch-second/stage').exists()
    repo.cancel = lambda:True
    with pytest.raises(SnapshotCancelled):
        repo.admit('second',files,operation_lease=lease)
    assert repo.uploads == 1
    repo.cancel = None
    repo.limits = replace(repo.limits,command_seconds=120)
    repo.admit('first',files,operation_lease=lease)
    assert native.document(repo.control/'admission-retirement.json')['error'] is None
    assert repo.uploads == repo.reads == 1
    repo.admit('second',files,operation_lease=lease)
    assert repo.uploads == repo.reads == 2 and calls
    assert native.document(repo.control/'admission-retirement.json')['error'] is None


@pytest.mark.parametrize('field',['files','snapshot','intent_sha256','repository_id','basis','verified_epoch'])
def test_restart_revalidates_durable_receipt(fixture, monkeypatch, field):
    repo, lease, owner, files, calls, _ = fixture
    with monkeypatch.context() as fault:
        fault.setattr(payload.PayloadScratch,'retire',lambda self,**kw: (_ for _ in ()).throw(InterruptedError('retain authorized unit')))
        with pytest.raises(InterruptedError):repo.admit('receipt',files,operation_lease=lease)
    receipt_path = repo.control/'batch-receipt/receipt.json'
    receipt = native.document(receipt_path)
    receipt[field] = {} if field=='files' else 0 if field=='verified_epoch' else 'f'*64
    native.atomic(receipt_path,receipt)
    with pytest.raises(OSError,match='receipt differs|authority changed'):
        repo.admit('next',files,operation_lease=lease)
    assert calls == [] and repo.uploads == 1


def test_batch_authority_cannot_adopt_capture_or_dump(fixture):
    repo, lease, owner, files, calls, _ = fixture
    repo.admit('scope',files,operation_lease=lease)
    # A fresh batch scope has no authority and cannot classify source payload.
    binding={'repository_id':repo.repository_id,'unit':'other','intent_sha256':'a'*64}
    with closing(payload.PayloadScratch(repo.path,repo.control,'batch-'+'a'*64,binding,lease)) as scratch:
        for kind,path in [('capture',repo.control/'online-job'/('.lattice-online-'+'a'*32)),
                          ('dump',repo.control/('native-'+'a'*32)/'stdout'),
                          ('stage',repo.control/'batch-unrelated'/'stage')]:
            path.parent.mkdir(exist_ok=True)
            with pytest.raises(OSError,match='only its stage/readback'):scratch.claim(path,kind)
        with pytest.raises(OSError,match='durable admission'):scratch.authorize({})


def test_legacy_unclassified_stage_and_failed_candidates_remain(fixture):
    repo, lease, owner, files, calls, _ = fixture
    stage=repo.control/'batch-legacy/stage'
    stage.mkdir(parents=True)
    (stage/'data').write_bytes(files['data'][0].read_bytes())
    repo.admit('legacy',files,operation_lease=lease)
    assert not any(p.is_relative_to(stage) for p,d in calls)
    assert (stage/'data').read_bytes()==files['data'][0].read_bytes()
    assert owner.db.execute("SELECT 1 FROM roots WHERE path='batch-legacy/stage'").fetchone() is None


def test_fresh_process_resumes_receipted_batch_without_source_or_recopy(fixture, monkeypatch):
    import base64
    import json
    import subprocess
    import sys
    repo, lease, owner, files, calls, _ = fixture
    with monkeypatch.context() as fault:
        fault.setattr(payload.PayloadScratch,'authorize_admission',lambda self: (_ for _ in ()).throw(InterruptedError('receipt checkpoint')))
        with pytest.raises(InterruptedError):repo.admit('process',files,operation_lease=lease)
    source=files['data'][0]
    source.rename(source.with_name('retained-original'))
    state=source.parent/'child-input.json'
    state.write_text(json.dumps({'native':{k:[tag,{name:base64.b64encode(raw).decode() for name,raw in data.items()}] for k,(tag,data) in repo.native.items()},
                                'files':{k:[str(p),digest,size] for k,(p,digest,size) in files.items()}}))
    script=r'''
import base64,json,os,sys
from pathlib import Path
from contextlib import closing
from test_payload_lifecycle import RecordedRepository,scope
from lattice.repository_operation import OperationLease
from lattice.payload_scratch import PayloadScratch
def deny(event,args):
    if event in ('os.remove','os.rmdir'):raise AssertionError('no physical deletion')
sys.addaudithook(deny)
home=Path(sys.argv[1]);value=json.loads((home/'child-input.json').read_text())
repo=RecordedRepository(home)
repo.native={k:(tag,{name:base64.b64decode(raw) for name,raw in data.items()}) for k,(tag,data) in value['native'].items()}
lease=OperationLease.inherited(repo.path,int(sys.argv[2]))
retire=PayloadScratch.retire;calls=[]
PayloadScratch.retire=lambda self,**kw:retire(self,**kw,dispose=lambda p,d:calls.append([str(p),d]))
with closing(scope(home,lease)) as owner:
    repo.payload_scratch=owner
    receipt=repo.admit('process',value['files'],operation_lease=lease)
(home/'child-result.json').write_text(json.dumps({'receipt':receipt,'uploads':repo.uploads,'reads':repo.reads,'disposed':calls}))
'''
    env={**os.environ,'PYTHONDONTWRITEBYTECODE':'1','PYTHONPATH':os.pathsep.join([str(Path(__file__).parents[1]),str(Path(__file__).parent)])}
    result=subprocess.run([sys.executable,'-B','-c',script,str(source.parent),str(lease.fd)],env=env,pass_fds=(lease.fd,),capture_output=True,text=True,timeout=30)
    assert result.returncode==0,result.stderr
    evidence=json.loads((source.parent/'child-result.json').read_text())
    assert evidence['uploads']==evidence['reads']==0
    assert len([p for p,d in evidence['disposed'] if not d])==4
    assert evidence['receipt']==native.document(repo.control/'batch-process/receipt.json')
    assert not source.exists()


@pytest.mark.parametrize('configured_repository', ['matching', 'different'])
def test_scheduled_continuation_closes_receipt_authority_gap(fixture, monkeypatch, configured_repository):
    from lattice import payload_retirement
    from lattice.repository_operation import operation
    repo, lease, owner, files, calls, _ = fixture
    with monkeypatch.context() as fault:
        fault.setattr(payload.PayloadScratch,'authorize_admission',lambda self: (_ for _ in ()).throw(InterruptedError('receipt checkpoint')))
        with pytest.raises(InterruptedError):repo.admit('scheduled',files,operation_lease=lease)
    # Borrow the held test lease, preserving actual validation/exclusion.
    monkeypatch.setattr(payload_retirement,'operation',lambda path:operation(path,borrow=lease))
    # The scheduled path resolves the operator's actual recovery-kit binding;
    # it does not accept a caller-supplied derived repository_id as authority.
    source, kit = repo.path.parent/'source', repo.path.parent/'kit'
    source.mkdir(); kit.mkdir()
    binary = kit/'restic'
    binary.write_bytes(b'fixture metadata only; never executed')
    native.atomic(kit/'recovery.json', {'repository_id': repo.repository_id if configured_repository == 'matching' else '2'*64,
        'binary_sha256': native.identity(binary)[0]})
    result=payload_retirement.advance({'source':str(source),'backend':{'kind':'restic-online-v1',
        'repository':str(repo.path),'kit':str(kit),'control':str(repo.control)}})
    if configured_repository == 'different':
        assert result['state']=='failed' and 'repository differs' in result['progress']['error'], result
        assert result['progress']['state']=='awaiting-success' and not calls
        assert repo.uploads==repo.reads==1
        return
    assert result['progress']['state']=='retired' and not result['progress']['error'], result
    assert calls and owner.status()['state']=='awaiting-success'
    assert repo.uploads==repo.reads==1


def test_retry_keeps_failed_readback_and_staging_candidate_evidence(fixture, monkeypatch):
    repo, lease, owner, files, calls, _ = fixture
    run=repo.run
    failed=[]
    def corrupt(args, **kw):
        out=run(args,**kw)
        if args[0]=='restore':
            path=Path(args[args.index('--target')+1])/'data'
            path.write_bytes(b'failed independent readback');failed.append(path)
        return out
    with monkeypatch.context() as fault:
        fault.setattr(repo,'run',corrupt)
        with pytest.raises(native.RepositoryIntegrityError):repo.admit('retry',files,operation_lease=lease)
    evidence=repo.control/'batch-retry/stage/.staging-candidates/failed.tmp'
    evidence.write_bytes(b'interrupted candidate retained')
    repo.admit('retry',files,operation_lease=lease)
    assert repo.uploads==1 and repo.reads==2
    assert failed[0].read_bytes()==b'failed independent readback'
    assert evidence.read_bytes()==b'interrupted candidate retained'
    assert not any(p==evidence or p.is_relative_to(failed[0].parent) for p,d in calls)
    assert owner.db.execute("SELECT count(*) FROM roots WHERE scope LIKE 'batch-%' AND ready=0").fetchone()[0]==1


def test_direct_retirement_rechecks_receipt_and_repository_lease(fixture, monkeypatch):
    repo, lease, owner, files, calls, retire = fixture
    with monkeypatch.context() as fault:
        fault.setattr(payload.PayloadScratch,'retire',lambda self,**kw: (_ for _ in ()).throw(InterruptedError('retained authorized unit')))
        with pytest.raises(InterruptedError):repo.admit('direct',files,operation_lease=lease)
    scope_id,raw=owner.db.execute("SELECT id,binding FROM scopes WHERE id LIKE 'batch-%'").fetchone()
    with closing(payload.PayloadScratch(repo.path,repo.control,scope_id,native.strict_json_loads(raw),lease)) as scratch:
        path=repo.control/'batch-direct/receipt.json'
        receipt=native.document(path);receipt['snapshot']='f'*64;native.atomic(path,receipt)
        with pytest.raises(OSError,match='authority changed'):retire(scratch,dispose=lambda *v:calls.append(v))
        assert calls==[]
        monkeypatch.setattr(lease,'validate',lambda path: (_ for _ in ()).throw(OSError('lost lease')))
        with pytest.raises(OSError,match='lost lease'):retire(scratch,dispose=lambda *v:calls.append(v))
        assert calls==[]
