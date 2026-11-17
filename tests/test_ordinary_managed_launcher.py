"""Ordinary command assembly; native OS/transport effects are explicit doubles.

The admission document is deliberately UNQUALIFIED. No test mints production
closure authority; actual consumer refusal is asserted before payload/sample.
"""
from contextlib import contextmanager
from dataclasses import asdict
import importlib.util
import json
import os
from pathlib import Path
import sqlite3
import sys
from types import SimpleNamespace

import pytest

from lattice import backup_operator as operator, backup_worker as worker
from lattice import backup_repository as bridge, launchd_backup as launchd
from lattice import backup_allocation as allocation
from lattice.backup_finalization import recovery_dependencies
from lattice.canonical import canonical_bytes
from lattice.native_settlement import source
from lattice.snapshot_repository import RepositoryLimits

ROOT=Path(__file__).resolve().parents[1]


@pytest.fixture
def route(tmp_path, monkeypatch):
    root=tmp_path/'data';root.mkdir()
    with sqlite3.connect(root/'lattice.sqlite3') as db:
        db.execute('CREATE TABLE planted(value)')
    for name in ('repository','kit','control'):
        (tmp_path/name).mkdir()
    admission=tmp_path/'not-qualified.json'
    admission.write_bytes(canonical_bytes(dict(contract_version='IsolatedClosureExperiment/1',
        state='invalid-for-native-use',production_qualified=False,allocation_accounting={})))
    reference=source(admission)[0]
    config=dict(contract_version='BackupOperator/1.0',source=str(root),control_root=str(tmp_path/'jobs'),
        reason='synthetic ordinary launch',worker_limits=dict(wall_seconds=30,max_volume_growth_bytes=1024**3),
        capture_limits=dict(deadline_seconds=30,min_free_bytes=0),max_age_seconds=3600,
        volume_reservation_required=True,closure_qualification=str(admission),
        backend=dict(kind='restic-online-v1',repository=str(tmp_path/'repository'),
            kit=str(tmp_path/'kit'),control=str(tmp_path/'control')))
    path=tmp_path/'operator.json';path.write_bytes(canonical_bytes(config))
    document=source(admission)[1];document['configuration']=source(path)[0]
    admission.write_bytes(canonical_bytes(document));reference=source(admission)[0]
    # No Restic/health/payload command runs: only backend identity assembly and
    # takeover observation are substituted; worker request, locks and launch are real.
    def bind(value, source_root, **kwargs):
        return dict(value,limits=asdict(RepositoryLimits()),repository_id='d'*64,baseline=None)
    monkeypatch.setattr(bridge,'bind',bind)
    monkeypatch.setattr(bridge,'check',lambda request:None)
    monkeypatch.setattr(bridge,'successful_receipt',lambda *a:None)
    monkeypatch.setattr(allocation,'native_takeover_snapshot',lambda *a,**k:dict(synthetic_observation=True))
    calls=[]
    def handoff(adapter,home,attempt_id,worker_fd,inherited_fds,operation_fd):
        assert isinstance(adapter,launchd.LaunchdAdapter), 'ordinary command omitted managed adapter'
        assert adapter.closure_qualification==reference
        assert operation_fd in inherited_fds
        assert os.fstat(worker_fd).st_ino==(home.parent/'worker.lock').stat().st_ino
        assert os.fstat(operation_fd).st_ino==(tmp_path/'repository').stat().st_ino
        attempt=home/'attempts'/attempt_id
        assert worker._read(attempt/'launch.json')['lifetime_route']=='launchd-foreground-v1'
        dependencies=recovery_dependencies(home,adapter.closure_qualification)
        assert dependencies.provider.home==home and dependencies.verifier.home==home
        assert dependencies.qualification==reference
        calls.append((adapter,home,attempt))
    monkeypatch.setattr(launchd.LaunchdAdapter,'launch',handoff)
    monkeypatch.setattr(worker.subprocess,'Popen',lambda *a,**k:pytest.fail('unmanaged/native payload escaped assembly check'))
    with (tmp_path/'reservation').open('w+b') as reservation:
        yield SimpleNamespace(root=root,path=path,config=config,reference=reference,admission=admission,
            calls=calls,fd=reservation.fileno(),tmp=tmp_path)


def start(r,capsys):
    assert operator.main(['start','--config',str(r.path),'--lease-fd',str(r.fd)])==0
    result=json.loads(capsys.readouterr().out)
    assert r.calls, 'ordinary CLI bypassed concrete managed handoff'
    return result


def test_ordinary_cli_start_hands_off_managed_route_and_retains_exact_admission(route,capsys):
    r=route;result=start(r,capsys)
    adapter,home,attempt=r.calls[0]
    request=worker._read(home/'request.json')
    assert result['job_id']==home.name
    assert request['consumer']['configuration']['closure_qualification']==str(r.admission)
    assert request['consumer']['closure_qualification']==r.reference
    assert source(r.admission)[1]['configuration']==source(r.path)[0]
    assert request['consumer']['external_bindings'][str(r.admission)]==r.reference['sha256']
    assert request['backend']['baseline'] is None
    assert worker._read(attempt/'launch.json')['native_takeover']==dict(synthetic_observation=True)
    assert worker._read(home/'status.json')['state']=='prepared'


def test_ordinary_resume_reconstructs_real_recovery_dependencies_without_rebasing(route,capsys,monkeypatch):
    r=route;result=start(r,capsys);_,home,_=r.calls[0]
    before=(home/'request.json').read_bytes()
    # An original allocation pin/maxima sentinel is not touched by assembly.
    ledger=Path(r.config['backend']['control'])/('allocation-capture-'+home.name)
    ledger.mkdir();sentinel=ledger/'original-credit';sentinel.write_bytes(b'pin=original; base=4096; highwater=8192')
    seen=[]
    def recover(actual,request,owner,lease,*,dependencies):
        owner.validate(home.parent/'worker.lock');lease.validate(r.config['backend']['repository'])
        assert dependencies is not None, 'ordinary resume omitted real recovery dependencies'
        assert actual==home and dependencies.qualification==r.reference
        assert dependencies.provider.home==home and dependencies.verifier.home==home
        seen.append(dependencies)
        return dict(state='synthetic-stop-after-recovery-selection',redispatched=False)
    monkeypatch.setattr('lattice.recovered_quiescence.recover_before_dispatch',recover)
    assert operator.main(['resume','--control-root',str(home.parent),'--job',result['job_id'],
        '--lease-fd',str(r.fd)])==0
    assert json.loads(capsys.readouterr().out)['state']=='resuming'
    assert len(seen)==1 and len(r.calls)==1
    assert (home/'request.json').read_bytes()==before
    assert sentinel.read_bytes()==b'pin=original; base=4096; highwater=8192'


@pytest.mark.parametrize('change',['runtime','admission','legacy-no-sealed-admission'])
def test_resume_refuses_changed_retained_binding_before_recovery(route,capsys,monkeypatch,change):
    r=route;result=start(r,capsys);_,home,_=r.calls[0]
    if change=='runtime':
        request=worker._read(home/'request.json');request['python']['version']='historical81ae-runtime'
        worker._atomic(home/'request.json',request)
    elif change=='admission':
        r.admission.write_bytes(r.admission.read_bytes()+b'\n')
    else:
        request=worker._read(home/'request.json');request['consumer'].pop('closure_qualification')
        worker._atomic(home/'request.json',request)
    before=(home/'request.json').read_bytes()
    monkeypatch.setattr(worker.BackupWorker,'resume',lambda *a,**k:pytest.fail('recovery reached changed request'))
    assert operator.main(['resume','--control-root',str(home.parent),'--job',result['job_id'],
        '--lease-fd',str(r.fd)])==(75 if change=='legacy-no-sealed-admission' else 1)
    assert ('no implicit upgrade' if change=='legacy-no-sealed-admission' else 'binding changed') in capsys.readouterr().out
    assert (home/'request.json').read_bytes()==before and len(r.calls)==1


def test_missing_admission_defers_before_request_or_dispatch(route,capsys):
    r=route;config=dict(r.config);config.pop('closure_qualification');r.path.write_bytes(canonical_bytes(config))
    assert operator.main(['start','--config',str(r.path),'--lease-fd',str(r.fd)])==75
    assert json.loads(capsys.readouterr().out)['state']=='deferred'
    assert not (r.tmp/'jobs').exists() and not r.calls


def test_unsupported_admission_refuses_before_request(route,capsys):
    r=route;r.admission.write_bytes(canonical_bytes(dict(contract_version='UnknownAdmission/9',allocation_accounting={})))
    assert operator.main(['start','--config',str(r.path),'--lease-fd',str(r.fd)])==75
    assert 'unsupported independent' in capsys.readouterr().out
    assert not (r.tmp/'jobs').exists() and not r.calls


def test_unqualified_document_is_rejected_by_real_consumer(route):
    from lattice.recovered_quiescence import _qualification
    with pytest.raises(OSError,match='explicit unqualified experimental admission required'):
        _qualification(recovery_dependencies(route.tmp/'jobs'/('a'*32),route.reference))


def test_ordinary_supervisor_reaches_managed_setup_before_payload_and_refuses_unqualified(route,capsys,monkeypatch):
    r=route;start(r,capsys);_,home,attempt=r.calls[0]
    # OS handoff records alone are substituted; the real observed_operation,
    # inventory entry, InstalledQualifier and admission refusal execute below.
    consumed=dict(intent_sha256='unused',ack_sha256='unused')
    for name in ('launch-consumed.json','caller-commit.json'):
        worker._atomic(attempt/name,consumed)
    worker._atomic(attempt/'dispatch-intent.json',{})
    worker._atomic(attempt/'ownership-ack.json',{})
    consumed=dict(intent_sha256=worker._digest(attempt/'dispatch-intent.json'),
        ack_sha256=worker._digest(attempt/'ownership-ack.json'))
    for name in ('launch-consumed.json','caller-commit.json'):worker._atomic(attempt/name,consumed)
    worker._atomic(attempt/'finalizer-intent.json',dict(request=source(home/'request.json')[0],
        attempt_id=attempt.name,qualification=r.reference))
    monkeypatch.setattr(launchd,'bound',lambda *a,**k:({},worker._read(home/'request.json')))
    monkeypatch.setattr(worker.os,'getpgrp',lambda:os.getpid())
    monkeypatch.setattr(worker.signal,'signal',lambda *a:None)
    from lattice import installed_accounting as installed
    original=installed.worker_options;seen=[]
    def options(*args,**kwargs):
        actual=original(*args,**kwargs)
        assert kwargs==dict(role='supervisor',managed=True)
        assert callable(actual['inventory_setup']) and callable(actual['installed_setup'])
        seen.append(actual)
        return actual
    monkeypatch.setattr(installed,'worker_options',options)
    monkeypatch.setattr(allocation.AllocationLedger,'sample',lambda *a,**k:pytest.fail('unqualified first sample'))
    monkeypatch.setattr('lattice.backup_finalization.seal_supervisor_outcome',lambda *a:None)
    from lattice.repository_operation import operation
    with operation(r.config['backend']['repository']) as lease:
        fd=worker._control_lock(home.parent/'worker.lock')
        try:worker._supervise(home,attempt.name,fd,(lease.fd,),managed_operation_fd=lease.fd)
        finally:os.close(fd)
    assert seen
    status=worker._read(home/'status.json')
    assert status['state']=='failed' and 'explicit unqualified experimental admission required' in status['failure'],status
    assert not (attempt/'result.json').exists()


def wrapper(monkeypatch,r):
    # Real committed scheduler implementation with synthetic volume ownership.
    spec=importlib.util.spec_from_file_location('storage',ROOT/'tests/fixtures/scheduled_storage/storage.py')
    storage=importlib.util.module_from_spec(spec);spec.loader.exec_module(storage)
    monkeypatch.setitem(sys.modules,'storage',storage)
    storage.STATE=r.tmp/'storage-state';storage.STATE.mkdir()
    spec=importlib.util.spec_from_file_location('ordinary_scheduler',ROOT/'ops/lattice_backup.py')
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    monkeypatch.setenv('LATTICE_DATA_DIR',str(r.root))
    @contextmanager
    def reserve(*a,**k):yield r.fd
    def execute(data,files,roots,invoke,**kwargs):
        # Avoid source census and native work; exercise exact invoke assembly.
        if kwargs['preflight']:kwargs['preflight']()
        with reserve():return invoke(r.fd)
    monkeypatch.setattr(module,'execute',execute)
    return module


@pytest.mark.parametrize('resume',[False,True])
def test_scheduled_wrapper_uses_ordinary_managed_entry(route,capsys,monkeypatch,resume):
    r=route
    if resume:
        result=start(r,capsys);job=result['job_id']
        def recover(*a,**k):
            assert k['dependencies'].qualification==r.reference
            raise RuntimeError('recovery selection reached')
        monkeypatch.setattr('lattice.recovered_quiescence.recover_before_dispatch',recover)
    else:
        original=launchd.LaunchdAdapter.launch
        def stop(*a,**k):original(*a,**k);raise RuntimeError('managed handoff reached')
        monkeypatch.setattr(launchd.LaunchdAdapter,'launch',stop)
    module=wrapper(monkeypatch,r)
    argv=['scheduled','--data-root',str(r.root),'--operator-config',str(r.path)]
    if resume:argv+=['--resume-job',job]
    monkeypatch.setattr(sys,'argv',argv)
    with pytest.raises(RuntimeError,match='recovery selection reached' if resume else 'managed handoff reached'):
        module.main()
    assert r.calls


def test_scheduler_missing_admission_defers_before_integrity_or_admission(route,monkeypatch):
    r=route;config=dict(r.config);config.pop('closure_qualification');r.path.write_bytes(canonical_bytes(config))
    module=wrapper(monkeypatch,r)
    monkeypatch.setattr(module,'execute',lambda *a,**k:pytest.fail('admission reached without managed route'))
    monkeypatch.setattr(sys,'argv',['scheduled','--data-root',str(r.root),'--operator-config',str(r.path)])
    result={};assert module.main(result_out=result)==0
    assert result['phase']=='deferred-configuration' and not r.calls


def test_backup_v5_keeps_existing_ordinary_assembly(route):
    config=dict(route.config);config['backend']={'kind':'backup-v5'};config.pop('closure_qualification')
    assert operator.launch_adapter(config) is None
