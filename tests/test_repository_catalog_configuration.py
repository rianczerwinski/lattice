"""Catalog ceilings at exact configuration/assembly seams; no native commands."""
from contextlib import nullcontext
from dataclasses import asdict, replace
import ast
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from lattice import backup_integrity as integrity, backup_operator as operator
from lattice import backup_recovery as recovery, backup_repository as bridge
from lattice import repository_checkpoint as checkpoint, snapshot_repository as native
from lattice.snapshot_repository import RepositoryLimits, atomic, identity

G = 1024**3


def backend(tmp_path):
    paths = {key: tmp_path/key for key in ('repository', 'kit', 'control', 'source')}
    for path in paths.values():
        path.mkdir()
    binary = paths['kit']/'restic'
    binary.write_bytes(b'synthetic inert binary identity')
    atomic(paths['kit']/'recovery.json', {'repository_id':'a'*64, 'binary_sha256':identity(binary)[0]})
    return {'kind':bridge.KIND, **{key:str(paths[key]) for key in ('repository','kit','control')},
            'limits':{'catalog_bytes':4*G, 'min_free_bytes':1}}, paths['source']


def config(tmp_path):
    selected, source = backend(tmp_path)
    return {'contract_version':'BackupOperator/1.0','source':str(source),
        'control_root':str(tmp_path/'jobs'),'reason':'synthetic catalog test',
        'worker_limits':{'wall_seconds':7500,'max_rss_bytes':4*G,'max_sqlite_heap_bytes':512*1024**2,'max_volume_growth_bytes':24*G},'capture_limits':{'min_free_bytes':1},
        'max_age_seconds':60,'volume_reservation_required':False,'backend':selected,
        'integrity':{'max_bytes':G,'max_seconds':60,'max_enroll_batches':1,
            'catalog_bytes':4*G,'metadata_records':16,'reservation_bytes':5*G}}


class Repo:
    def __init__(self, repository, kit, control, *, limits, cancel=None, inherited_fds=()):
        self.path, self.kit, self.control = map(Path, (repository,kit,control))
        self.limits = limits
    def operation(self, lease):
        return nullcontext(lease)


@pytest.mark.parametrize('value', [True, False, 0, -1, 4095, 4*G+0.0, '4294967296', None, float('inf'), float('nan'), (2**32-2)*4096+1])
def test_invalid_catalog_configuration_refuses(tmp_path, value):
    setting = config(tmp_path)
    setting['backend']['limits']['catalog_bytes'] = value
    path = tmp_path/'operator.json'; path.write_text(json.dumps(setting))
    with pytest.raises((ValueError,TypeError)):
        operator.configuration(path)


def test_supported_config_and_unknown_field(tmp_path):
    setting = config(tmp_path)
    path = tmp_path/'operator.json'; path.write_text(json.dumps(setting))
    assert operator.configuration(path)[1] == setting
    setting['backend']['limits']['catalog_unbounded'] = True
    path.write_text(json.dumps(setting))
    with pytest.raises(TypeError):
        operator.configuration(path)


@pytest.mark.parametrize('selected', [None, 4*G])
def test_catalog_sqlite_ceiling_without_preallocation_and_legacy_default(tmp_path, selected):
    limits = RepositoryLimits(**({} if selected is None else {'catalog_bytes':selected}))
    repo = SimpleNamespace(control=tmp_path, limits=limits)
    store = checkpoint.Checkpoints(repo)
    try:
        expected = G if selected is None else 4*G
        assert store.catalog_bytes == expected
        assert store.db.execute('PRAGMA max_page_count').fetchone()[0]*4096 == expected
        assert (tmp_path/'catalog.sqlite3').stat().st_size < 1024**2
    finally:
        store.close()
    for invalid in (True, 4095, expected+4096):
        with pytest.raises(ValueError): checkpoint.Checkpoints(repo,catalog_bytes=invalid)


def test_bound_backend_retries_and_changed_catalog_refusal(tmp_path):
    selected, source = backend(tmp_path)
    retained = bridge._bind(selected, source)
    assert retained['limits']['catalog_bytes'] == 4*G
    assert bridge.bind(selected, source, retained=retained) == retained
    selected['limits']['catalog_bytes'] = 2*G
    with pytest.raises(OSError,match='binding changed'):
        bridge.bind(selected,source,retained=retained)
    selected['limits'].pop('catalog_bytes')
    assert bridge._bind(selected,source)['limits']['catalog_bytes'] == G


def test_recovery_discovery_and_source_free_custody_use_selected_limit(tmp_path,monkeypatch):
    setting = config(tmp_path)
    monkeypatch.setattr(native,'Repository',Repo)
    with recovery.repository_store(source=Path(setting['source']),operator=setting) as store:
        assert store.catalog_bytes == 4*G
    # New control, original source absent: same normal recovery assembly path.
    new = tmp_path/'fresh-control'; new.mkdir()
    with recovery.repository_store(source=tmp_path/'absent-source',operator=setting,
            repository=setting['backend']['repository'],kit=setting['backend']['kit'],control=str(new)) as store:
        assert store.catalog_bytes == 4*G


def test_worker_publication_uses_selected_limit_and_keeps_other_caps(tmp_path,monkeypatch):
    from lattice import payload_scratch
    setting=config(tmp_path)
    request={'backend':setting['backend'],'capture_limits':asdict(operator.CaptureLimits(**setting['capture_limits'])),
             'limits':asdict(operator.worker.WorkerLimits(**setting['worker_limits'])),'job_id':'b'*32}
    attempt=tmp_path/'attempt';attempt.mkdir();atomic(attempt/'launch.json',{'operation_fd':123})
    monkeypatch.setattr(bridge,'Repository',Repo)
    monkeypatch.setattr(bridge.OperationLease,'inherited',lambda *args: object())
    monkeypatch.setattr(payload_scratch,'PayloadScratch',lambda *args: SimpleNamespace(close=lambda:None,ready=lambda path:None))
    monkeypatch.setattr(bridge,'generation',lambda request:None)
    monkeypatch.setattr(bridge,'payload_binding',lambda request:{})
    def admitted(request, attempt, repo, store, lease):
        assert store.catalog_bytes == 4*G
        assert repo.limits.batch_bytes == 64*1024**2
        assert repo.limits.command_seconds == 120
        assert request['limits']['max_rss_bytes'] == operator.worker.WorkerLimits(**setting['worker_limits']).max_rss_bytes
        return {'selected_catalog':store.catalog_bytes}
    monkeypatch.setattr(bridge,'_capture_owned',admitted)
    assert bridge.capture(request,attempt,inherited_fds=())['selected_catalog'] == 4*G


def test_scrub_uses_explicit_catalog_and_keeps_reservation_authority(tmp_path,monkeypatch):
    setting=config(tmp_path)
    monkeypatch.setattr(integrity,'Repository',Repo)
    monkeypatch.setattr(integrity,'operation',lambda *args: nullcontext(SimpleNamespace(fd=0)))
    monkeypatch.setattr(integrity,'bind',lambda value,*args,**kwargs:dict(value,baseline=None))
    monkeypatch.setattr(integrity,'scrub_state',lambda store:{'intents':{},'pending':{}})
    class Scrub:
        def __init__(self,store):
            assert store.catalog_bytes == 4*G
            assert store.scrub_metadata_records == 16
        def step(self,**kwargs):
            assert kwargs['max_bytes'] == G and kwargs['max_seconds'] == 60
            return {'completed_batches_this_step':0,'population_bytes':0,'enrollment_complete':True}
    monkeypatch.setattr(integrity,'Scrubber',Scrub)
    assert integrity.run(setting)['state'] == 'complete'
    setting['integrity']['max_bytes']=4*G
    with pytest.raises(ValueError,match='reservation must cover'):
        integrity.validate(setting['integrity'],setting['backend'])
    setting['integrity']['catalog_bytes']=5*G
    with pytest.raises(ValueError,match='selected repository ceiling'):
        integrity.validate(setting['integrity'],setting['backend'])


def test_installer_effective_catalog_preserves_preparation_cap():
    # Inspect only the expression; importing installer is outside this fixture.
    root=Path(checkpoint.__file__).resolve().parents[1]
    tree=ast.parse((root/'ops/install.py').read_text())
    calls=[n for n in ast.walk(tree) if isinstance(n,ast.Call) and isinstance(n.func,ast.Name) and n.func.id=='Checkpoints']
    assert len(calls)==1
    value=next(k.value for k in calls[0].keywords if k.arg=='catalog_bytes')
    for preparation,expected in ((8*G,4*G),(2*G,2*G)):
        actual=eval(compile(ast.Expression(value),'<installer-catalog-bound>','eval'),
            {'min':min,'repo':SimpleNamespace(limits=RepositoryLimits(catalog_bytes=4*G)),
             'current_preparation_limits':lambda:SimpleNamespace(spool_bytes=preparation)})
        assert actual==expected
