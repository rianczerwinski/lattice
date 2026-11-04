"""Cheap causal checks for scheduling/configuration, not native content proof."""
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from lattice import backup_integrity as integrity, backup_operator as operator, backup_worker as worker
from test_scheduled_integrity import load_wrapper, settings
from lattice.snapshot_repository import RepositoryLimits


@pytest.mark.parametrize('outcome', ['complete', 'failed', 'paused', 'deferred', 'contention', 'budget', 'corrupt', 'pending'])
def test_wrapper_integrity_precedes_capture_and_failure_is_visible(tmp_path, monkeypatch, outcome):
    root = tmp_path/'data'
    root.mkdir()
    (root/'lattice.sqlite3').write_bytes(b'fixture estimation only')
    for name in ('repo','kit','native'):
        (tmp_path/name).mkdir()
    repo = SimpleNamespace(path=tmp_path/'repo', kit=tmp_path/'kit', control=tmp_path/'native', limits=RepositoryLimits())
    path, setting = settings(tmp_path, root, repo)
    storage, wrapper = load_wrapper(tmp_path, monkeypatch)
    monkeypatch.setenv('LATTICE_DATA_DIR', str(root))
    monkeypatch.setattr('sys.argv', ['lattice_backup', '--data-root', str(root), '--operator-config', str(path)])
    calls = []
    def check(config, *, lease_fds):
        assert worker._open_descriptors(lease_fds) == lease_fds and len(lease_fds)==1
        calls.append('integrity')
        if outcome == 'failed':
            raise OSError('planted unavailable native check')
        if outcome == 'contention':
            raise BlockingIOError('repository currently held')
        if outcome in {'budget', 'pending'}:
            from lattice.snapshot_index import SnapshotResourceRefusal
            raise SnapshotResourceRefusal('bounded opportunity exhausted')
        if outcome == 'corrupt':
            from lattice.snapshot_repository import RepositoryIntegrityError
            raise RepositoryIntegrityError('planted known corruption')
        return {'state': outcome}
    monkeypatch.setattr(integrity, 'run', check)
    home = tmp_path/'jobs'
    home.mkdir()
    (home/'request.json').write_text('{}')
    class Controller:
        def __init__(self, root): self.root = root
        def home(self, job): return home
        def status(self, job):
            if outcome == 'pending':
                return {'state': 'failed', 'ownership_held': False}
            return {'state': 'complete', 'ownership_held': False, 'generation': 'fixture',
                    'publication_scope': 'fixture', 'publication': {'independent_validation': {'routing_double': True}}}
    monkeypatch.setattr(worker, 'BackupWorker', Controller)
    def start(*args, **kwargs):
        calls.append('start')
        return {'job_id': 'fixture'}
    monkeypatch.setattr(operator, 'start', start)
    monkeypatch.setattr(operator, 'protection', lambda *a, **k: {'status': 'protected'})
    if outcome in {'complete', 'deferred', 'contention', 'budget'}:
        assert wrapper.main() == 0
        assert calls == ['integrity','start'], 'scheduled integrity call omitted or ordered after capture'
        receipt = json.loads((storage.STATE/'lattice-backup.json').read_text())
        assert receipt['job']['integrity_opportunity']['state'] == ('complete' if outcome == 'complete' else 'deferred')
    else:
        with pytest.raises((RuntimeError, OSError)):
            wrapper.main()
        assert calls == (['integrity', 'start'] if outcome == 'pending' else ['integrity']), 'native failure bypassed'
        assert json.loads((storage.STATE/'lattice-backup.json').read_text())['phase']=='failed'


def test_configure_online_creates_exclusive_config_without_changing_base(tmp_path, monkeypatch):
    from test_backup_operator import config
    from lattice import backup_repository
    base = config(tmp_path, tmp_path/'source')
    before = base.read_bytes()
    for name in ('repo','kit','native'):
        (tmp_path/name).mkdir()
    monkeypatch.setattr(backup_repository, 'bind', lambda *_a, **_k: {'limits': {}})
    target = tmp_path/'online.json'
    argv = ['configure-online', '--base', str(base), '--output', str(target), '--repository', str(tmp_path/'repo'),
        '--kit', str(tmp_path/'kit'), '--control', str(tmp_path/'native'), '--integrity-bytes', '1024',
        '--integrity-seconds', '60', '--integrity-reservation-bytes', str(2*1024**3)]
    assert operator.main(argv) == 0
    _, value = operator.configuration(target)
    assert value['backend']['kind']=='restic-online-v1' and value['integrity']['max_seconds']==60
    assert base.read_bytes()==before
    created=target.read_bytes()
    assert operator.main(argv)==1
    assert target.read_bytes()==created


@pytest.mark.parametrize('population,enrolled', [(8,True),(0,False)])
def test_no_progress_cannot_be_reported_complete(tmp_path, monkeypatch, population, enrolled):
    from lattice.repository_operation import operation
    for name in ('repo','kit','native','source'):
        (tmp_path/name).mkdir()
    repo=SimpleNamespace(path=tmp_path/'repo',kit=tmp_path/'kit',control=tmp_path/'native',limits=RepositoryLimits())
    _,setting=settings(tmp_path,tmp_path/'source',repo)
    monkeypatch.setattr(integrity,'bind',lambda *a,**k:{**setting['backend'],'baseline':None})
    class Native:
        def __init__(self,*args,**kwargs): pass
        def operation(self,lease): return operation(repo.path,borrow=lease)
    monkeypatch.setattr(integrity,'Repository',Native)
    monkeypatch.setattr(integrity,'Checkpoints',lambda *a,**k:SimpleNamespace(close=lambda:None))
    monkeypatch.setattr(integrity,'scrub_state',lambda *a:{'intents':{},'pending':{}})
    monkeypatch.setattr(integrity,'Scrubber',lambda *a:SimpleNamespace(step=lambda **k:{
        'completed_batches_this_step':0,'population_bytes':population,'enrollment_complete':enrolled}))
    from test_scheduled_integrity import reservation
    with reservation(tmp_path) as fd:
        result = integrity.run(setting,lease_fds=(fd,))
    assert result['state'] == 'deferred' and result['remaining_intents'] == []
    assert result['coverage']['completed_batches_this_step'] == 0
    assert integrity.status(setting)['state']=='deferred'
    changed = {**setting, 'integrity': {**setting['integrity'], 'max_bytes': 32}}
    with reservation(tmp_path) as fd:
        next_opportunity = integrity.run(changed, lease_fds=(fd,))
    assert next_opportunity['state'] == 'deferred' and not next_opportunity['resumed']
    assert next_opportunity['invocation'] != result['invocation']


@pytest.mark.parametrize('value',[float('nan'),float('inf'),0,-1,True])
def test_direct_integrity_api_requires_finite_deadline(value):
    budget={'max_bytes':8,'max_seconds':value,'max_enroll_batches':1,'catalog_bytes':4096,
            'metadata_records':1,'reservation_bytes':8192}
    with pytest.raises(ValueError):
        integrity.validate(budget,{'kind':'restic-online-v1'})


def test_operator_ack_loss_consumes_resolution_without_new_step(tmp_path,monkeypatch):
    from lattice.repository_operation import operation
    from test_scheduled_integrity import reservation
    for name in ('repo','kit','native','source'):
        (tmp_path/name).mkdir()
    repo=SimpleNamespace(path=tmp_path/'repo',kit=tmp_path/'kit',control=tmp_path/'native',limits=RepositoryLimits())
    _,setting=settings(tmp_path,tmp_path/'source',repo)
    monkeypatch.setattr(integrity,'bind',lambda *a,**k:{**setting['backend'],'baseline':None})
    class Native:
        def __init__(self,*args,**kwargs): pass
        def operation(self,lease): return operation(repo.path,borrow=lease)
    monkeypatch.setattr(integrity,'Repository',Native)
    monkeypatch.setattr(integrity,'Checkpoints',lambda *a,**k:SimpleNamespace(close=lambda:None))
    state={'intents':{},'pending':{}}
    monkeypatch.setattr(integrity,'scrub_state',lambda *a:state)
    calls=[]
    def step(**kwargs):
        calls.append('step')
        state['intents']['a'*64]={'check_id':'b'*32}
        raise OSError('planted operator acknowledgment loss after native resolution')
    monkeypatch.setattr(integrity,'Scrubber',lambda *a:SimpleNamespace(step=step,
        retire_resolved=lambda state:calls.append('retire-resolved'),
        enroll=lambda **k:calls.append('import-receipt'),status=lambda:{'oldest_verified_epoch':1234}))
    monkeypatch.setattr(integrity,'health',lambda *a:calls.append('health'))
    with reservation(tmp_path) as fd:
        with pytest.raises(OSError,match='acknowledgment'):
            integrity.run(setting,lease_fds=(fd,))
        result=integrity.run(setting,lease_fds=(fd,))
    assert result['state']=='complete'
    assert calls==['step','health','retire-resolved','import-receipt'], 'completed native resolution was replayed or health/retirement bypassed'
    assert result['coverage']['oldest_verified_epoch']==1234


@pytest.mark.parametrize('state',['failed','refused','cancelled','paused','interrupted','deferred','complete'])
def test_failed_integrity_degrades_protection(tmp_path,monkeypatch,state):
    module=operator.verifier_module()
    publication={'job_id':'fixture','backend':{'kind':'restic-online-v1'},'manifest_sha256':'a'*64,
        'artifact_id':'fixture','database':{'sha256':'b'*64},'independent_validation':{
            'module':module.__name__,'code_sha256':worker._digest(Path(module.__file__)),
            'result':{'capture_verified':True,'manifest_sha256':'a'*64,'snapshot_artifact_id':'fixture','database_sha256':'b'*64}}}
    class Controller:
        def __init__(self,*args): pass
        def home(self,job): return tmp_path
        def protection(self,**kwargs):
            return {'status':'protected','latest_verified_publication':publication,'recovery_boundary_age_seconds':120}
    monkeypatch.setattr(worker,'BackupWorker',Controller)
    monkeypatch.setattr(worker,'_read',lambda *a:{'consumer':{'configuration':{}}})
    monkeypatch.setattr(integrity,'status',lambda *a:{'state':state})
    result=operator.protection(tmp_path,max_age_seconds=3600)
    assert result['status']==('protected' if state in {'deferred', 'complete'} else 'degraded')
    assert result['integrity']['state']==state and result['recovery_boundary_age_seconds']==120


def test_status_exposes_retained_native_progress(tmp_path):
    import time
    from lattice.snapshot_repository import atomic
    (tmp_path/'repo').mkdir()
    (tmp_path/'control').mkdir()
    setting={'backend':{'repository':str(tmp_path/'repo'),'control':str(tmp_path/'control')},'integrity':{}}
    atomic(tmp_path/'control/scheduled-integrity.json',{'state':'running','observed_epoch':time.time(),
        'attempt_id':'fixture','coverage':None})
    native={'checked_bytes':8,'unknown_age_population':1,'active_snapshot':'a'*64,'outcome':'unavailable'}
    atomic(tmp_path/'control/scrub-status.json',native)
    result=integrity.status(setting)
    assert result['state']=='interrupted' and result['native_progress']==native
    assert result['oldest_age_seconds'] is None


@pytest.mark.parametrize('observation,expected', [(99, 'protected'), (101, 'degraded')])
def test_budget_refusal_does_not_invalidate_subsequent_qualified_capture(tmp_path, monkeypatch, observation, expected):
    module = operator.verifier_module()
    publication = {'job_id': 'fixture', 'backend': {'kind': 'restic-online-v1'}, 'sealed_epoch': 100,
        'manifest_sha256': 'a'*64, 'artifact_id': 'fixture', 'database': {'sha256': 'b'*64},
        'independent_validation': {'module': module.__name__, 'code_sha256': worker._digest(Path(module.__file__)),
            'result': {'capture_verified': True, 'manifest_sha256': 'a'*64, 'snapshot_artifact_id': 'fixture', 'database_sha256': 'b'*64}}}
    class Controller:
        def __init__(self, *args): pass
        def home(self, job): return tmp_path
        def protection(self, **kwargs):
            return {'status': 'protected', 'latest_verified_publication': publication}
    monkeypatch.setattr(worker, 'BackupWorker', Controller)
    monkeypatch.setattr(worker, '_read', lambda *a: {'consumer': {'configuration': {}}})
    monkeypatch.setattr(integrity, 'status', lambda *a: {'state': 'refused', 'observed_epoch': observation})
    result = operator.protection(tmp_path, max_age_seconds=3600)
    assert result['status'] == expected
    assert result['integrity'] == {'state': 'refused', 'observed_epoch': observation}
