"""Exact native publication becomes a resumable installer rollback baseline.

Native Restic and independent Backup/5 validators supply authority; only the
completed CLI result is injected. No installed services or private data run.
"""
from contextlib import closing
import copy
import hashlib
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import os

import pytest

from ops import install
from lattice import backup_repository, backup_worker, snapshot
from lattice.canonical import canonical_bytes
from lattice.repository_backup import RepositoryBackups
from lattice.repository_checkpoint import Checkpoints
from lattice.snapshot_repository import Repository, RepositoryLimits, atomic, document
from lattice.snapshot_verification import verified_repository_baseline
from test_cli_activation_dispatch import installed, rebind
from ops.source_verification import native_restic


@pytest.fixture
def native_result(lattice_env, tmp_path, monkeypatch):
    root = lattice_env['config'].data_root
    target, scheduled = installed(tmp_path, root, monkeypatch)
    monkeypatch.setattr(sys, 'prefix', str(target / '.venv'))
    (target / '.venv/bin/lattice').touch()
    repo = Repository.initialize(tmp_path/'repo', tmp_path/'kit', tmp_path/'native',
        binary=native_restic(),
        limits=RepositoryLimits(command_seconds=40, min_free_bytes=1024))
    config = json.loads((scheduled/'operator.json').read_bytes())
    config['backend'] = {'kind':backup_repository.KIND, 'repository':str(repo.path),
        'kit':str(repo.kit), 'control':str(repo.control), 'limits':vars(repo.limits)}
    (scheduled/'operator.json').write_text(json.dumps(config))
    rebind(target, scheduled)
    backend = backup_repository.bind(config['backend'], root)
    saved = snapshot.create_online_snapshot(root, reason='pre-runtime-upgrade')
    with closing(Checkpoints(repo)) as store:
        result = RepositoryBackups(store).import_snapshot('a'*32, saved)
        body = verified_repository_baseline(store, result['snapshot'])
    manifest = document(saved/'snapshot.json')
    request = {'generation_root':str(saved.parent), 'source':str(root),
        'source_identity':backup_worker._input_identity(root), 'job_id':'a'*32}
    receipt = backup_worker._receipt(request, saved, manifest)
    receipt.update(path='restic:'+result['snapshot'], backend=backend,
        repository_snapshot=result['snapshot'], checkpoint_sha256=result['checkpoint_sha256'],
        namespace=result['namespace'], independent_validation={
            'result':body['semantic_qualification']['source_conclusion'],
            'native_checkpoint_sha256':result['checkpoint_sha256']})
    response = {'state':'complete', 'job_id':'a'*32, 'snapshot':receipt['path'],
        'artifact_id':receipt['artifact_id'], 'publication':receipt}
    calls = []
    def run(argv, **kwargs):
        calls.append(argv)
        return subprocess.CompletedProcess(argv, 0, json.dumps(response).encode())
    monkeypatch.setattr(install, 'run', run)
    monkeypatch.setattr(install, 'CURRENT_LINK', target)
    monkeypatch.setattr(install, 'DEFAULT_DATA_ROOT', root)
    return root, target, repo, saved, response, calls


def exact_files(root):
    return {str(p.relative_to(root)):(hashlib.sha256(p.read_bytes()).hexdigest(), p.stat().st_mode & 0o777)
            for p in root.rglob('*') if p.is_file()}


def test_normal_native_rollback_retains_root_and_completed_units(native_result, monkeypatch):
    root, target, repo, original, response, calls = native_result
    truth = exact_files(original)
    source_database = (root/'lattice.sqlite3').read_bytes()
    # The installer child dies after a synchronized engine file receipt. The
    # parent interpreter resumes with native resource/operation locks released.
    request = original.parent/'installer-child.json'
    request.write_text(json.dumps({'root':str(root), 'runtime':str(target), 'response':response}))
    child = r"""
import json, os, subprocess, sys
from pathlib import Path
from ops import install
from lattice.repository_backup import RepositoryBackups
from lattice.snapshot_repository import document
request=json.loads(Path(sys.argv[1]).read_bytes())
install.CURRENT_LINK=Path(request['runtime']); install.DEFAULT_DATA_ROOT=Path(request['root'])
sys.prefix=str(install.CURRENT_LINK / '.venv')
install.run=lambda argv,**kwargs:subprocess.CompletedProcess(argv,0,json.dumps(request['response']).encode())
original=RepositoryBackups.materialize
def stopped(self,selected,destination,**kwargs):
    assert document(install._native_rollback_home()/'request.json')['response']==request['response']
    def stop(phase,unit):
        if phase=='restore-unit': os._exit(76)
    self.store.repo.fault=stop
    return original(self,selected,destination,**kwargs)
RepositoryBackups.materialize=stopped
install.backup_before_upgrade()
raise AssertionError('real process death seam not reached')
"""
    stopped = subprocess.run([sys.executable, '-B', '-c', child, str(request)],
        env={**os.environ, 'PYTHONPATH':str(Path(install.__file__).resolve().parents[1])},
        capture_output=True, timeout=120)
    assert stopped.returncode == 76, stopped.stderr.decode()
    home = install._native_rollback_home()
    operation = home/'.snapshot.repository-restore'
    with closing(sqlite3.connect(operation/'state.sqlite3')) as db:
        row = db.execute('SELECT raw FROM completed').fetchone()
        assert row
        forbidden = json.loads(row[0])[2]
        assert db.execute('SELECT count(*) FROM completed').fetchone()[0] == 1
    original_root = response['publication']['repository_snapshot']
    with closing(Checkpoints(repo)) as store:
        # A real later publication changes selected.json. Retry must ignore it.
        newer = store.publish('newer', [], baseline=original_root)['snapshot']
        assert newer != original_root
    response['snapshot'] = 'restic:'+newer
    response['publication']['repository_snapshot'] = newer
    monkeypatch.setattr(install, 'run', lambda *a, **k: pytest.fail('backup redispatched on materialization retry'))
    original_dump = Repository.dump
    def no_repeat(self, native, member, **kwargs):
        assert member != forbidden, 'completed payload fetched again'
        return original_dump(self, native, member, **kwargs)
    monkeypatch.setattr(Repository, 'dump', no_repeat)
    result = install.backup_before_upgrade()
    assert result == home/'snapshot'
    assert exact_files(result) == truth
    assert exact_files(original) == truth
    assert (root/'lattice.sqlite3').read_bytes() == source_database
    assert document(home/'result.json')['snapshot'] == original_root
    assert not calls  # failed call ran in the dead interpreter
    install.verify_rollback_snapshot_current(result)
    from lattice.contracts import ProjectCreate
    # Native admission is not permission to waive final source currentness.
    from lattice import LatticeConfig, LatticeStore
    LatticeStore(LatticeConfig(data_root=root, axisvi_root=None)).create_project(ProjectCreate(title='late accepted write'))
    with pytest.raises(install.RollbackSnapshotStale, match='stale|differ'):
        install.verify_rollback_snapshot_current(result)


def test_native_rollback_receipt_and_custody_refusals(native_result, monkeypatch):
    _root, _target, _repo, original, response, _calls = native_result
    good = copy.deepcopy(response)
    real_home = install._native_rollback_home()
    for number, fault in enumerate(('locator','job','artifact','checkpoint','proof','source','custody','namespace','root-job','baseline')):
        home = real_home.with_name('refusal-'+str(number))
        monkeypatch.setattr(install, '_native_rollback_home', lambda: home)
        response.clear(); response.update(copy.deepcopy(good))
        pub = response['publication']
        if fault == 'locator': response['snapshot'] = 'restic:latest'
        elif fault == 'job': pub['job_id'] = 'b'*32
        elif fault == 'artifact': response['artifact_id'] = 'other'
        elif fault == 'checkpoint': pub['checkpoint_sha256'] = '0'*64
        elif fault == 'proof': pub['independent_validation']['result']['capture_verified'] = False
        elif fault == 'source': pub['source'] += '-other'
        elif fault == 'custody': pub['backend']['repository_id'] = '0'*64
        elif fault == 'namespace': pub['namespace'] = '0'*64
        elif fault == 'root-job': response['job_id'] = pub['job_id'] = 'b'*32
        elif fault == 'baseline': pub['backend']['baseline'] = pub['repository_snapshot']
        with pytest.raises((RuntimeError, OSError), match='native|retained repository'):
            install.backup_before_upgrade()
        assert not (home/'snapshot').exists()
    assert (original/'snapshot.json').is_file()


def test_native_rollback_resume_refuses_changed_schedule_and_bytes(native_result, monkeypatch):
    root, target, _repo, _original, _response, _calls = native_result
    saved = install.backup_before_upgrade()
    monkeypatch.setattr(install, 'run', lambda *a, **k: pytest.fail('new backup after retained intent'))
    receipt = target/'scheduled-backup.json'
    raw = receipt.read_bytes()
    receipt.write_bytes(raw+b' ')
    with pytest.raises(RuntimeError, match='resume binding changed'):
        install.backup_before_upgrade()
    receipt.write_bytes(raw)
    real_digest = install.exact_sha256
    with monkeypatch.context() as drift:
        drift.setattr(install, 'exact_sha256', lambda p: '0'*64 if p == Path(install.__file__).resolve() else real_digest(p))
        with pytest.raises(RuntimeError, match='resume binding changed'):
            install.backup_before_upgrade()
    # Exact materialization revalidates published bytes before reuse.
    with (saved/'lattice.sqlite3').open('ab') as output:
        output.write(b'planted corruption')
    with pytest.raises(OSError):
        install.backup_before_upgrade()
    assert document(install._native_rollback_home()/'request.json')['response']['snapshot'].startswith('restic:')


def test_incremental_failure_never_uses_legacy_full_capture(tmp_path, monkeypatch):
    root = tmp_path/'data'
    root.mkdir()
    target, home = installed(tmp_path, root, monkeypatch)
    monkeypatch.setattr(sys, 'prefix', str(target / '.venv'))
    (target/'.venv/bin/lattice').touch()
    config = json.loads((home/'operator.json').read_bytes())
    config['backend'] = {'kind':'restic-online-v1',
        'repository':str(tmp_path/'repository'), 'kit':str(tmp_path/'kit'),
        'control':str(tmp_path/'repository-control')}
    (home/'operator.json').write_text(json.dumps(config))
    rebind(target, home)
    monkeypatch.setattr(install, 'CURRENT_LINK', target)
    monkeypatch.setattr(install, 'DEFAULT_DATA_ROOT', root)
    def failed(*args, **kwargs):
        raise RuntimeError('canonical JSON exceeds structural nodes')
    monkeypatch.setattr(install, 'run', failed)
    monkeypatch.setattr(snapshot, 'create_online_snapshot', lambda *a, **k: pytest.fail('full capture fallback reached'))
    with pytest.raises(RuntimeError, match='canonical JSON'):
        install.backup_before_upgrade()


def test_native_rollback_home_excluded_from_snapshot_content(tmp_path, monkeypatch):
    root = tmp_path / 'data'
    target = root / 'runtime/versions/pinned-predecessor'
    target.mkdir(parents=True)
    monkeypatch.setattr(install, 'DEFAULT_DATA_ROOT', root)
    monkeypatch.setattr(install, 'CURRENT_LINK', target)
    home = install._native_rollback_home()
    key = hashlib.sha256(str(target.resolve()).encode()).hexdigest()
    assert home.name == key  # The predecessor/request identity is unchanged.
    protected = [root / name for name in snapshot.SNAPSHOT_CONTENT_ROOTS]
    assert not any(home == path or home.is_relative_to(path) for path in protected), (
        'native rollback workspace is captured as source content', home)
    assert home == root / 'backups/native-upgrade-backups' / key
    assert install._native_rollback_home() == home


def test_native_rollback_workspace_absent_from_actual_capture_census(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from lattice.snapshot_capture import Capture, ROOTS
    from lattice.snapshot_index import DEFAULT_LIMITS

    root = tmp_path / 'data'
    target = root / 'runtime/versions/pinned-predecessor'
    target.mkdir(parents=True)
    monkeypatch.setattr(install, 'DEFAULT_DATA_ROOT', root)
    monkeypatch.setattr(install, 'CURRENT_LINK', target)
    home = install._native_rollback_home()
    # Every local destination written by the adapter is beneath this home.
    members = ('request.json', 'status.json', 'result.json',
               'snapshot/lattice.sqlite3', '.snapshot.repository-restore/state.sqlite3')
    for name in members:
        path = home / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b'local rollback state')
    # Frozen52's location is a negative control: acceptance is retained content.
    prior = root / 'acceptance/native-upgrade-backups' / home.name / 'snapshot/lattice.sqlite3'
    prior.parent.mkdir(parents=True, exist_ok=True)
    prior.write_bytes(b'historical misplaced rollback; retained, never migrated')
    marker = root / 'acceptance/retained-evidence.txt'
    marker.write_bytes(b'canonical evidence must remain captured')
    assert tuple(ROOTS) == snapshot.SNAPSHOT_CONTENT_ROOTS
    observed = {}
    progress = {}
    # Exercise the actual producer census and bounded filesystem walker. Only
    # persistence/status sinks are substituted; membership selection is real.
    capture = SimpleNamespace(source=root, rows=DEFAULT_LIMITS,
        get=progress.get, put=lambda key, value: progress.update({key: value}),
        phase=lambda phase: None, check=lambda: None, barrier=lambda: None,
        remember=lambda relative, kind, source: observed.update({relative: kind}))
    Capture.census(capture)
    assert progress['census_done'] is True
    assert observed[str(prior.relative_to(root))] == 'file'
    assert observed[str(marker.relative_to(root))] == 'file'
    assert not any(str((home / name).relative_to(root)) in observed for name in members), (
        'native rollback bytes recursively enter capture membership', home)
    assert all((home / name).read_bytes() == b'local rollback state' for name in members)
