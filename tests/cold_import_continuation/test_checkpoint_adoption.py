"""An actual old-code object receipt survives an explicit producer transition."""
from contextlib import closing
from copy import deepcopy
from pathlib import Path
import importlib.util

import pytest
from lattice import repository_checkpoint as cp, snapshot_repository as sr
from test_cold_import_lifecycle import rig

R=Path(__file__).resolve().parent


def old_attempt(rig,monkeypatch):
    repo,native,lease,owner,store,calls=rig
    spec=importlib.util.spec_from_file_location('lattice.predecessor27',R/'base/lattice/repository_checkpoint.py')
    old=importlib.util.module_from_spec(spec);spec.loader.exec_module(old)
    src=repo.control/'input';src.write_bytes(b'prior complete content')
    digest,size=sr.identity(src)
    changes=[('original',src,digest,size)];expected={'original':(digest,size)}
    admit=repo.admit
    def stopped(unit,*args,**kwargs):
        value=admit(unit,*args,**kwargs)
        if '-objects-' in unit:raise InterruptedError('after complete native receipt')
        return value
    with monkeypatch.context() as patch,closing(old.Checkpoints(repo)) as previous:
        patch.setattr(repo,'admit',stopped)
        with pytest.raises(InterruptedError):previous.publish('job',changes,expected=expected,operation_lease=lease)
    request=repo.control/'checkpoint-job/request.json'
    original=request.read_bytes();binding=sr.document(request)['binding']
    receipt=repo.control/'batch-job-objects-0/receipt.json'
    adoption={'contract_version':'LatticeCheckpointAdoption/1.0','job':'job',
        'predecessor_request_sha256':sr.sha(original),
        'predecessor_producer_sha256':binding['producer_sha256'],
        'successor_producer_sha256':sr.identity(Path(cp.__file__))[0],
        'execution_binding_sha256':sr.sha(b'planted separately bound execution policy/code'),
        'completed_receipts':{'job-objects-0':sr.sha(receipt.read_bytes())}}
    return changes,expected,request,original,adoption


def test_actual_predecessor_retry_needs_optin_then_reuses_receipt_and_binds_root(rig,monkeypatch):
    repo,native,lease,owner,store,calls=rig
    changes,expected,request,original,adoption=old_attempt(rig,monkeypatch)
    receipt_path=repo.control/'batch-job-objects-0/receipt.json';receipt_raw=receipt_path.read_bytes()
    object_snapshot=sr.document(receipt_path)['snapshot']
    changes[0][1].rename(repo.control/'retained-original-input')
    before=len(native.calls)
    with pytest.raises(OSError,match='resume binding differs'):
        store.publish('job',changes,expected=expected,operation_lease=lease)
    assert len(native.calls)==before
    with closing(cp.Checkpoints(repo,predecessor_adoption=adoption)) as successor:
        result=successor.publish('job',changes,expected=expected,operation_lease=lease)
    assert request.read_bytes()==original and receipt_path.read_bytes()==receipt_raw
    body=sr.document(request.with_name('checkpoint.json'))
    assert body['continuation']['successor_producer_sha256']==sr.identity(Path(cp.__file__))[0]
    assert body['continuation']['execution_binding_sha256']==adoption['execution_binding_sha256']
    assert body['continuation']['request_sha256']==sr.sha(request.with_name('continuation.json').read_bytes())
    object_before=[v for v in native.snapshots.values() if 'o_' in ''.join(v['payload'])]
    assert len(object_before)==1
    assert not any(c[0]=='restore' and c[1]==object_snapshot for c in native.calls[before:])
    assert result['repository_verified']
    assert not any('objects-0' in str(c) for c in native.calls[before:] if c[0]=='backup')


@pytest.mark.parametrize('field',['changes','deletions','expected','limits','baseline','repository_id','extra-semantic-field'])
def test_every_semantic_field_and_unknown_new_fields_refuse(rig,monkeypatch,field):
    repo,*_=rig
    _,_,request,original,adoption=old_attempt(rig,monkeypatch)
    current=deepcopy(sr.document(request)['binding']);current['producer_sha256']=adoption['successor_producer_sha256']
    current[field]={'changed':'independently planted'}
    with pytest.raises(OSError,match='semantic/producer binding differs'):
        cp.adopt_checkpoint_request(repo,'job',request,current,adoption)
    assert request.read_bytes()==original and not request.with_name('continuation.json').exists()


@pytest.mark.parametrize('field',['predecessor_request_sha256','predecessor_producer_sha256','successor_producer_sha256','completed_receipts'])
def test_input_producer_and_completed_receipt_drift_refuse(rig,monkeypatch,field):
    repo,*_=rig
    _,_,request,original,adoption=old_attempt(rig,monkeypatch)
    current=deepcopy(sr.document(request)['binding']);current['producer_sha256']=adoption['successor_producer_sha256']
    adoption[field]={'job-objects-0':'f'*64} if field=='completed_receipts' else 'f'*64
    with pytest.raises(OSError):cp.adopt_checkpoint_request(repo,'job',request,current,adoption)
    assert request.read_bytes()==original and not request.with_name('continuation.json').exists()


def test_execution_policy_change_cannot_reuse_existing_continuation(rig,monkeypatch):
    repo,*_=rig
    _,_,request,original,adoption=old_attempt(rig,monkeypatch)
    current=deepcopy(sr.document(request)['binding']);current['producer_sha256']=adoption['successor_producer_sha256']
    cp.adopt_checkpoint_request(repo,'job',request,current,adoption)
    first=request.with_name('continuation.json').read_bytes()
    adoption['execution_binding_sha256']='f'*64
    with pytest.raises(OSError,match='execution binding differs'):
        cp.adopt_checkpoint_request(repo,'job',request,current,adoption)
    assert request.with_name('continuation.json').read_bytes()==first
