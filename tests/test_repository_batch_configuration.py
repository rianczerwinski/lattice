"""Operational count propagation and frozen-request boundaries; no native calls."""
from contextlib import nullcontext
from dataclasses import asdict, replace
from pathlib import Path
from types import SimpleNamespace

import pytest

from lattice import backup_integrity as integrity, backup_operator as operator
from lattice import backup_recovery as recovery, backup_repository as bridge
from lattice import payload_scratch, snapshot_repository as native
from lattice.repository_checkpoint import Checkpoints
from lattice.snapshot_repository import RepositoryLimits, atomic, document
from test_repository_catalog_configuration import Repo, config


@pytest.mark.parametrize('count', [2048, 8192])
def test_explicit_batch_limit_is_frozen_in_backend(tmp_path, count):
    setting = config(tmp_path)
    backend = setting['backend']
    backend['limits']['batch_files'] = count
    retained = bridge._bind(backend, Path(setting['source']))
    assert retained['limits']['batch_files'] == count
    assert bridge.bind(backend, Path(setting['source']), retained=retained) == retained
    backend['limits']['batch_files'] = 8192 if count == 2048 else 2048
    with pytest.raises(OSError, match='binding changed'):
        bridge.bind(backend, Path(setting['source']), retained=retained)


@pytest.mark.parametrize('count', [2048, 8192])
def test_operator_submission_retains_explicit_count(tmp_path, monkeypatch, count):
    setting = config(tmp_path)
    setting['backend']['limits']['batch_files'] = count
    path = tmp_path/'operator.json'
    atomic(path, setting)
    class Controller:
        def __init__(self, root): self.root = root
        def home(self, job): return self.root/job
        def submit(self, source, **kwargs):
            assert kwargs['backend']['limits']['batch_files'] == count
            assert kwargs['consumer']['configuration'] == setting
            return 'a'*32
    monkeypatch.setattr(operator.worker, 'BackupWorker', Controller)
    assert operator.start(path)['state'] == 'submitted'


@pytest.mark.parametrize('count', [2048, 8192])
def test_online_publication_uses_frozen_count(tmp_path, monkeypatch, count):
    setting = config(tmp_path)
    setting['backend']['limits']['batch_files'] = count
    request = {'backend':setting['backend'], 'capture_limits':asdict(operator.CaptureLimits(**setting['capture_limits'])),
               'limits':asdict(operator.worker.WorkerLimits(**setting['worker_limits'])), 'job_id':'b'*32}
    attempt = tmp_path/'attempt'; attempt.mkdir(); atomic(attempt/'launch.json', {'operation_fd':123})
    monkeypatch.setattr(bridge, 'Repository', Repo)
    monkeypatch.setattr(bridge.OperationLease, 'inherited', lambda *args: object())
    monkeypatch.setattr(payload_scratch, 'PayloadScratch', lambda *args: SimpleNamespace(close=lambda:None, ready=lambda path:None))
    monkeypatch.setattr(bridge, 'generation', lambda request:None)
    monkeypatch.setattr(bridge, 'payload_binding', lambda request:{})
    def capture(request, attempt, repo, store, lease):
        assert store.repo is repo
        assert repo.limits.batch_files == count
        assert repo.limits.batch_bytes == 64*1024**2
        assert repo.limits.catalog_bytes == 4*1024**3
        return {'count':count}
    monkeypatch.setattr(bridge, '_capture_owned', capture)
    assert bridge.capture(request, attempt, inherited_fds=())['count'] == count


@pytest.mark.parametrize('count', [2048, 8192])
def test_source_free_recovery_preserves_selected_limit(tmp_path, monkeypatch, count):
    setting = config(tmp_path)
    setting['backend']['limits']['batch_files'] = count
    monkeypatch.setattr(native, 'Repository', Repo)
    fresh = tmp_path/'new-control'; fresh.mkdir()
    with recovery.repository_store(source=tmp_path/'absent-source', operator=setting,
            repository=setting['backend']['repository'], kit=setting['backend']['kit'], control=fresh) as store:
        assert store.repo.limits.batch_files == count
        assert store.repo.limits.batch_bytes == 64*1024**2
        assert store.catalog_bytes == 4*1024**3


@pytest.mark.parametrize('count', [2048, 8192])
def test_scrub_uses_selected_count(tmp_path, monkeypatch, count):
    setting = config(tmp_path)
    setting['backend']['limits']['batch_files'] = count
    monkeypatch.setattr(integrity, 'Repository', Repo)
    monkeypatch.setattr(integrity, 'operation', lambda *args:nullcontext(SimpleNamespace(fd=0)))
    monkeypatch.setattr(integrity, 'bind', lambda value,*args,**kwargs:dict(value,baseline=None))
    monkeypatch.setattr(integrity, 'scrub_state', lambda store:{'intents':{},'pending':{}})
    class Scrub:
        def __init__(self, store):
            assert store.repo.limits.batch_files == count
            assert store.repo.limits.batch_bytes == 64*1024**2
        def step(self, **kwargs):
            assert kwargs['max_bytes'] == setting['integrity']['max_bytes']
            return {'completed_batches_this_step':0, 'population_bytes':0, 'enrollment_complete':True}
    monkeypatch.setattr(integrity, 'Scrubber', Scrub)
    assert integrity.run(setting)['state'] == 'complete'


def test_frozen_checkpoint_limit_cannot_be_reinterpreted(tmp_path):
    class Boundary(Exception): pass
    class BeforeAdmission(SimpleNamespace):
        @property
        def metrics(self): raise Boundary()
    repo = BeforeAdmission(control=tmp_path, repository_id='a'*64, limits=RepositoryLimits(batch_files=2048),
                           check=lambda:None, operation=lambda lease:nullcontext(lease),
                           locked=lambda:nullcontext(), commands=0, command_seconds=0)
    store = Checkpoints(repo)
    # Stop after the real request-binding write, before any native work.
    store.selected = lambda:None
    try:
        with pytest.raises(Boundary): store.publish('frozen', {}, expected={})
        request = tmp_path/'checkpoint-frozen/request.json'
        before = request.read_bytes()
        assert document(request)['binding']['limits']['batch_files'] == 2048
        with pytest.raises(Boundary): store.publish('frozen', {}, expected={})
        repo.limits = replace(repo.limits, batch_files=8192)
        with pytest.raises(OSError, match='checkpoint resume binding differs'):
            store.publish('frozen', {}, expected={})
        assert request.read_bytes() == before
    finally:
        store.close()


def test_committed_scheduler_resolves_exact_count_and_rejects_drift(tmp_path):
    from lattice.scheduled_settings import resolve
    from lattice.snapshot_repository import identity
    setting = config(tmp_path)
    setting['backend']['limits']['batch_files'] = 8192
    setting['volume_reservation_required'] = True
    runtime = tmp_path/'runtime'; runtime.mkdir()
    home = runtime/'scheduled-backup'/'fixed'; home.mkdir(parents=True)
    python = runtime/'.venv/bin/python'; python.parent.mkdir(parents=True)
    python.write_bytes(b'inert interpreter identity')
    atomic(runtime/'runtime.json', {'runtime':'synthetic'})
    atomic(home/'operator.json', setting)
    for name in ('lattice_backup.py','storage.py'):
        (home/name).write_bytes(b'inert scheduled component')
    atomic(runtime/'scheduled-backup.json', {
        'contract_version':'LatticeScheduledComponents/1.0', 'runtime':str(runtime),
        'data_root':setting['source'], 'generation':'fixed',
        'runtime_manifest_sha256':identity(runtime/'runtime.json')[0],
        'interpreter_sha256':identity(python)[0],
        'files':{name:identity(home/name)[0] for name in ('operator.json','lattice_backup.py','storage.py')}})
    selected = resolve(runtime, data_root=Path(setting['source']))
    assert selected.operator['backend']['limits']['batch_files'] == 8192
    setting['backend']['limits']['batch_files'] = 2048
    atomic(home/'operator.json', setting)
    with pytest.raises(RuntimeError, match='component identity differs'):
        resolve(runtime, data_root=Path(setting['source']))
