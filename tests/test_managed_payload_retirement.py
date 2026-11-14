"""Managed receipt routing and independent retirement ownership."""
from contextlib import closing
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from lattice import backup_repository as r, payload_retirement as p, payload_scratch as s
from lattice import finalization_tail as t
from lattice.repository_operation import operation
from lattice.native_settlement import source
from lifecycle_support import ready, disposal, normal, f, no_execution, retire, assert_protected, write

pytestmark = pytest.mark.regression


def test_managed_authority_cannot_enter_direct_legacy_disposal(ready):
    x = ready
    with operation(x.repo) as lease:
        with closing(s.PayloadScratch(x.repo,x.control,'backup-'+x.job,r.payload_binding(x.request),lease)) as scratch:
            scratch.authorize(r.successful_receipt(x.request,x.home)[0])
            with pytest.raises(OSError,match='accounted retirement owner'):
                scratch.retire()
    assert x.disposal[0]==[] and x.child_calls==[]

def test_legacy_drain_defers_managed_scope_before_opening_writer(ready,monkeypatch):
    x = ready
    authority = r.successful_receipt(x.request,x.home)[0]
    class DB:
        def execute(self,*args):
            return SimpleNamespace(fetchall=lambda:[('backup-'+x.job,json.dumps(r.payload_binding(x.request)),json.dumps(authority))])
        def close(self):
            pass
    monkeypatch.setattr(s,'job_connect',lambda *a,**k:DB())
    def forbidden(*args,**kwargs):
        pytest.fail('managed drain must defer before opening a catalog writer')
    monkeypatch.setattr(s,'PayloadScratch',forbidden)
    with operation(x.repo) as lease:
        result = s.drain(x.repo,x.control,lease)
    assert result==[dict(scope='backup-'+x.job,state='deferred',reason='accounted-managed-owner-required')]
    assert x.disposal[0]==[]

def test_actual_service_opportunity_uses_accounted_child_and_retains_tail(ready):
    x = ready
    config = dict(backend=x.request['backend'],control_root=str(x.root),source=x.request['source'])
    result = p.advance(config)
    assert result['scope']=='backup-'+x.job and result['progress']['state']=='retired'
    assert x.child_calls and len(x.disposal[0])==1
    assert (x.attempt_home/'finalizer-tail.bin').read_bytes()==x.closed_tail
    assert not (x.home/'payload-retirement.json').exists()
    assert callable(p.RetirementLoop.start) and callable(p.RetirementLoop.stop)

def test_service_revalidates_selection_after_reacquiring_exclusion(ready,monkeypatch):
    x = ready
    config = dict(backend=x.request['backend'],control_root=str(x.root),source=x.request['source'])
    selected = p._advance_catalog(config)
    assert selected['state']=='managed-ready'
    monkeypatch.setattr(p,'_advance_catalog',lambda *a,**k:selected)
    path = x.home/'request.json'
    value = json.loads(path.read_bytes());value['changed-after-selection']=True
    path.write_text(json.dumps(value))
    with pytest.raises(OSError,match='selection changed'):
        p.advance(config)
    assert x.child_calls==[] and x.disposal[0]==[]

def test_nonmanaged_status_keeps_existing_catalog_projection(tmp_path,disposal):
    home = tmp_path/'job';attempt='b'*32
    path = home/'attempts'/attempt/'launch.json';path.parent.mkdir(parents=True)
    path.write_text(json.dumps(dict(lifetime_route=None)))
    previous = dict(state='pending',planned_paths=4,settled_paths=2,error=None)
    (home/'payload-retirement.json').write_text(json.dumps(previous))
    assert p.status(home,attempt)==previous

@pytest.mark.parametrize('fault',['receipt','owner','cancel','resource'])
def test_each_effect_rechecks_current_authority_and_retains_success(ready,monkeypatch,fault):
    x=ready;original=p.Retirement.before_effect
    def before(owner,name):
        original(owner,name)
        if fault=='receipt':
            value=source(x.home/'native-success.json')[1];value['snapshot']='9'*64
            write(x.home/'native-success.json',value)
        elif fault=='owner':
            original_validate=owner.lease.validate
            def changed(path):raise OSError('changed owner')
            monkeypatch.setattr(owner.lease,'validate',changed)
        elif fault=='cancel':p.cancel(x.home,x.attempt)
        else:
            monkeypatch.setattr(owner.arena,'check_policy',lambda:(_ for _ in ()).throw(OSError('late resource refusal')))
    monkeypatch.setattr(p.Retirement,'before_effect',before)
    result=retire(x)
    assert result['state']=='pending' and x.disposal[0]==[]
    assert p.status(x.home,x.attempt)['failure']
    assert (x.attempt_home/'finalizer-tail.bin').read_bytes()==x.closed_tail
    if fault!='receipt':assert_protected(x)

def test_false_receipt_never_creates_disposal_intent(ready):
    x=ready;value=source(x.home/'native-success.json')[1];value['request_sha256']='0'*64
    write(x.home/'native-success.json',value)
    with pytest.raises(OSError):retire(x)
    assert not (x.attempt_home/'payload-retirement.bin').exists() and x.disposal[0]==[]

def test_replaced_planned_payload_refuses_without_effect(ready,monkeypatch):
    x=ready
    with monkeypatch.context() as m:
        m.setattr(p,'MAX_EFFECTS',0)
        assert retire(x)['state']=='pending'
    (x.payload_root/'payload.db').write_bytes(b'changed-after-plan')
    result=retire(x)
    assert result['state']=='pending' and 'changed' in result['error']['message']
    assert x.disposal[0]==[]
    assert_protected(x)

def test_cancel_entrypoint_pauses_cleanup_and_explicit_resume_continues(ready,monkeypatch):
    x=ready
    with monkeypatch.context() as m:
        m.setattr(p,'MAX_EFFECTS',0)
        assert retire(x)['state']=='pending'
    cancelled=x.worker.cancel(x.job)
    assert 'backup success retained' in cancelled['cancellation']
    assert retire(x)['state']=='pending' and x.disposal[0]==[]
    assert x.worker.resume(x.job)['payload_retirement']['state']=='retired'
    assert x.disposal[0]==['payload.db']
    body=t.read(x.attempt_home/'payload-retirement.bin')['body']
    assert body['resume_count']==1 and body['failure_history']
    assert_protected(x)

