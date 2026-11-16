"""Standalone operator checks; external wrapper checks use backup_wrapper_checks.py."""
import fcntl
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import time

import pytest

from lattice import backup_operator as operator, backup_worker as worker

ROOT = Path(__file__).resolve().parents[1]


# This module is not shipped and does not verify content. It exercises only the
# established return/binding seam while tests independently inspect payloads.
INSTALL_DOUBLE = r'''
import types, json
from pathlib import Path
from lattice import backup_worker as w
module = types.ModuleType('lattice.snapshot_verification')
module.__file__ = str(Path(w.__file__).resolve().parents[1] / 'ops/verify_snapshot_v5.py')
module.ValidationLimits = lambda **values: types.SimpleNamespace(**values)
def verify(root, **kwargs):
    import time
    block = root.parent.parent / 'block-validation'
    if block.exists():
        (root.parent.parent / 'validation-blocked').write_text(str(root))
        while block.exists():
            time.sleep(0.02)  # Deliberately noncooperative: supervisor must settle.
    manifest = w._read(root / 'snapshot.json')
    return {'capture_verified': True, 'manifest_sha256': w._digest(root / 'snapshot.json'),
            'snapshot_artifact_id': manifest['generated_object']['artifact_id'],
            'database_sha256': manifest['database']['sha256'],
            'proof_limits': ['TEST DOUBLE: routing/binding only; no semantic verification'],
            'test_validation_limits': vars(kwargs['limits']),
            'test_maintenance_lock_held': w._held(Path(manifest['generation_binding']['source']) / 'snapshot-maintenance.lock') if 'generation_binding' in manifest else None}
module.verify_snapshot_v5 = verify
sys.modules[module.__name__] = module
'''

HARNESS = 'import sys, os, time, subprocess\n' + INSTALL_DOUBLE + r'''
from lattice import snapshot_capture as c
original = subprocess.Popen
def launch(args, **kwargs):
    marker = args.index('-m') if '-m' in args else -1
    if marker >= 0 and args[marker+1:marker+3] == ['lattice.backup_worker', 'capture']:
        args = [sys.executable, '-c', sys.argv[1], sys.argv[1], 'capture', *args[marker+3:], *map(str, kwargs.get('pass_fds', ())[1:])]
    return original(args, **kwargs)
w.subprocess.Popen = launch
if sys.argv[2] == 'capture':
    home = Path(sys.argv[3])
    leases = []
    for descriptor in map(int, sys.argv[5:]):
        try:
            info = os.fstat(descriptor)
            leases.append({'device': info.st_dev, 'inode': info.st_ino})
        except OSError as error:
            leases.append({'error': str(error)})
    (home / 'child-lease-observation.json').write_text(json.dumps(leases))
    old = c.Capture.status
    def status(self, **kwargs):
        old(self, **kwargs)
        block = home.parent / 'block'
        if block.exists() and self.get('checkpoint'):
            (home.parent / 'blocked').write_text(str(home))
            while block.exists():
                c.check_resources()
                time.sleep(0.02)
    c.Capture.status = status
    raise SystemExit(w._capture(home, sys.argv[4]))
w._supervise(Path(sys.argv[3]), sys.argv[4], int(sys.argv[5]), tuple(map(int, sys.argv[6:])))
'''


def source(tmp_path):
    root = tmp_path / 'source'
    root.mkdir()
    with sqlite3.connect(root / 'lattice.sqlite3') as db:
        db.execute('CREATE TABLE planted(value)')
        db.execute("INSERT INTO planted VALUES('exact source bytes')")
    (root / 'model-runs').mkdir()
    (root / 'model-runs' / 'one').write_bytes(b'finite diagnostic extent')
    return root


def config(tmp_path, root, *, reservation=False):
    path = tmp_path / 'operator.json'
    path.write_text(json.dumps({'contract_version': 'BackupOperator/1.0', 'source': str(root),
        'control_root': str(tmp_path / 'jobs'), 'reason': 'synthetic-scheduled',
        'worker_limits': {'wall_seconds': 25, 'poll_seconds': 0.05, 'terminate_seconds': 0.1},
        'capture_limits': {'deadline_seconds': 25, 'min_free_bytes': 0, 'checkpoint_files': 1},
        'volume_reservation_required': reservation, 'max_age_seconds': 3600}))
    return path


def wait(check, seconds=35):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        result = check()
        if result:
            return result
        time.sleep(0.025)
    raise AssertionError('synthetic process boundary not reached')


def settled(controller, job):
    def check():
        status = controller.status(job)
        return status if not status['ownership_held'] else None
    return wait(check)


@pytest.fixture
def assembly(monkeypatch):
    namespace = {'sys': sys}
    exec(INSTALL_DOUBLE.replace('sys.modules[module.__name__] = module', ''), namespace)
    module = namespace['module']
    monkeypatch.setitem(sys.modules, module.__name__, module)
    original = subprocess.Popen
    def launch(args, **kwargs):
        marker = args.index('-m') if '-m' in args else -1
        if marker >= 0 and args[marker+1:marker+3] == ['lattice.backup_worker', 'supervise']:
            args = [sys.executable, '-c', HARNESS, HARNESS, 'supervise', *args[marker+3:]]
        return original(args, **kwargs)
    monkeypatch.setattr(worker.subprocess, 'Popen', launch)
    return module


def test_missing_verifier_defers_before_request_or_launch(tmp_path, monkeypatch, capsys):
    root = source(tmp_path)
    path = config(tmp_path, root)
    monkeypatch.setattr(worker.subprocess, 'Popen', lambda *_a, **_k: pytest.fail('launched despite unavailable verifier'))
    monkeypatch.delitem(sys.modules, 'lattice.snapshot_verification', raising=False)
    original_import = operator.importlib.import_module
    def missing(name, *args, **kwargs):
        if name == 'lattice.snapshot_verification':
            raise ModuleNotFoundError('planted absent assembly', name=name)
        return original_import(name, *args, **kwargs)
    monkeypatch.setattr(operator.importlib, 'import_module', missing)
    assert operator.main(['start', '--config', str(path)]) == 75
    assert 'not assembled' in capsys.readouterr().out
    assert not (tmp_path / 'jobs').exists()


def test_unsupported_verifier_defers_before_request_or_launch(tmp_path, assembly, monkeypatch, capsys):
    path = config(tmp_path, source(tmp_path))
    monkeypatch.delattr(assembly, 'ValidationLimits')
    monkeypatch.setattr(worker.subprocess, 'Popen', lambda *_a, **_k: pytest.fail('unsupported verifier launched'))
    assert operator.main(['start', '--config', str(path)]) == 75
    assert 'interface is absent' in capsys.readouterr().out
    assert not (tmp_path / 'jobs').exists()


def test_real_store_with_supplied_independent_verifier(lattice_env, tmp_path, monkeypatch):
    root = lattice_env['config'].data_root
    path = config(tmp_path, root)
    result = operator.start(path)
    controller = worker.BackupWorker(tmp_path / 'jobs')
    status = settled(controller, result['job_id'])
    assert status['state'] == 'complete', status
    proof = status['publication']['independent_validation']
    assert proof['result']['capture_verified'] is True
    assert not any('TEST DOUBLE' in item for item in proof['result']['proof_limits'])
    assert proof['result']['database_sha256'] == status['publication']['database']['sha256']
    retained = worker._read(controller.home(result['job_id']) / 'request.json')
    assert proof['limits'] == retained['consumer']['validation_limits']
    assert proof['limits']['spool_bytes'] == retained['capture_limits']['max_spool_bytes']
    assert status['independent_validation']['state'] == 'complete'
    # Real verifier allocation refusal, after successful capture, must not be
    # accepted as a semantic conclusion or change the protected receipt.
    previous = (controller.root / 'last-good.json').read_bytes()
    with pytest.raises(OSError, match='full'):
        operator.verify_publication(Path(status['publication']['path']), spool_directory=tmp_path,
                                    limits={**proof['limits'], 'spool_bytes': 4096})
    assert (controller.root / 'last-good.json').read_bytes() == previous
    assert operator.protection(controller.root, max_age_seconds=3600)['status'] == 'protected'



def test_real_scheduled_capture_and_retained_controls(tmp_path, assembly):
    root = source(tmp_path)
    path = config(tmp_path, root)
    configuration = json.loads(path.read_text())
    configuration['capture_limits']['max_spool_bytes'] = 16 * 1024 * 1024
    configuration['row_limits'] = {'row_bytes': 32768, 'document_bytes': 1024 * 1024,
                                   'path_bytes': 1024, 'path_depth': 64}
    path.write_text(json.dumps(configuration))
    external = tmp_path / 'fixture-wrapper.py'
    external.write_text('fixture-owned external entry path; never executed\n')
    result = operator.start(path, external_paths=(external,))
    controller = worker.BackupWorker(tmp_path / 'jobs')
    job = result['job_id']
    status = settled(controller, job)
    assert status['state'] == 'complete', status
    request = worker._read(controller.home(job) / 'request.json')
    assert request['consumer']['configuration'] == json.loads(path.read_text())
    assert request['consumer']['external_bindings'][str(path)] == hashlib.sha256(path.read_bytes()).hexdigest()
    assert request['consumer']['external_bindings'][str(external)] == hashlib.sha256(external.read_bytes()).hexdigest()
    saved = Path(status['publication']['path'])
    with sqlite3.connect(saved / 'lattice.sqlite3') as db:
        assert db.execute('SELECT value FROM planted').fetchone() == ('exact source bytes',)
    assert (saved / 'model-runs/one').read_bytes() == b'finite diagnostic extent'
    assert operator.protection(controller.root, max_age_seconds=3600)['status'] == 'protected'
    assert 'TEST DOUBLE' in status['publication']['independent_validation']['result']['proof_limits'][0]
    assert status['publication']['independent_validation']['result']['test_maintenance_lock_held'] is True
    assert status['publication']['independent_validation']['result']['test_validation_limits'] == request['consumer']['validation_limits']


def test_exact_resume_cancel_and_unknown_outcome_not_retried(tmp_path, assembly):
    root = source(tmp_path)
    path = config(tmp_path, root)
    jobs = tmp_path / 'jobs'
    jobs.mkdir()
    (jobs / 'block').write_text('fixture-owned blocker')
    result = operator.start(path)
    controller = worker.BackupWorker(jobs)
    job = result['job_id']
    wait(lambda: (jobs / 'blocked').exists())
    before = controller.status(job)
    generation = before['generation']
    state_path = Path(generation).with_name(Path(generation).name + '.work') / 'state.sqlite3'
    sealed = hashlib.sha256((Path(generation) / 'lattice.sqlite3').read_bytes()).hexdigest()
    controller.cancel(job)
    assert settled(controller, job)['state'] == 'cancelled'
    with pytest.raises(worker.BackupJobActive, match='no automatic successor'):
        operator.start(path)
    # Ordinary scheduling never selects an unknown interrupted outcome to retry.
    # A cancelled terminal request may have a successor, but a prepared orphan may not.
    retained = (controller.home(job) / 'request.json').read_bytes()
    (jobs / 'block').rename(jobs / 'block.released')
    operator.resume(jobs, job)
    after = settled(controller, job)
    assert after['state'] == 'complete', after
    assert (controller.home(job) / 'request.json').read_bytes() == retained
    assert after['generation'] == generation
    assert hashlib.sha256((Path(after['publication']['path']) / 'lattice.sqlite3').read_bytes()).hexdigest() == sealed
    assert state_path.exists()


def test_legacy_maintenance_lock_refuses_capture_without_blocking_writer(tmp_path, assembly):
    root = source(tmp_path)
    path = config(tmp_path, root)
    with (root / 'snapshot-maintenance.lock').open('w') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        result = operator.start(path)
        with sqlite3.connect(root / 'lattice.sqlite3', timeout=0.1) as db:
            db.execute("INSERT INTO planted VALUES('foreground progresses')")
        status = settled(worker.BackupWorker(tmp_path / 'jobs'), result['job_id'])
        assert status['state'] == 'failed'
        assert 'another snapshot is active' in status['failure']
    with sqlite3.connect(root / 'lattice.sqlite3') as db:
        assert db.execute('SELECT count(*) FROM planted').fetchone()[0] == 2


@pytest.mark.parametrize('field,value', [('manifest_sha256', '0' * 64), ('snapshot_artifact_id', 'wrong'),
                                       ('capture_verified', False), ('database_sha256', 'f' * 64)])
def test_consumer_seam_rejects_rebound_result(tmp_path, assembly, field, value):
    path = tmp_path / 'publication'
    path.mkdir()
    (path / 'snapshot.json').write_text(json.dumps({'generated_object': {'artifact_id': 'fixture'}, 'database': {'sha256': 'a' * 64}}))
    original = assembly.verify_snapshot_v5
    assembly.verify_snapshot_v5 = lambda *args, **kwargs: dict(original(*args, **kwargs), **{field: value})
    with pytest.raises(OSError, match='binding differs'):
        operator.verify_publication(path, spool_directory=tmp_path, limits={'spool_bytes': 1024})


def test_consumer_seam_passes_explicit_limits(tmp_path, assembly):
    path = tmp_path / 'publication'
    path.mkdir()
    (path / 'snapshot.json').write_text(json.dumps({'generated_object': {'artifact_id': 'fixture'}, 'database': {'sha256': 'a' * 64}}))
    limits = {'spool_bytes': 16 * 1024 * 1024, 'document_bytes': 1024 * 1024,
              'row_bytes': 32768, 'path_bytes': 1024, 'path_depth': 64}
    proof = operator.verify_publication(path, spool_directory=tmp_path, limits=limits)
    assert proof['result']['test_validation_limits'] == limits
    assert proof['limits'] == limits


@pytest.mark.parametrize('field,value', [('capture_verified', False), ('manifest_sha256', '0' * 64),
                                       ('snapshot_artifact_id', 'wrong'), ('database_sha256', 'f' * 64)])
def test_protection_rejects_unqualified_conclusion(tmp_path, assembly, field, value):
    path = config(tmp_path, source(tmp_path))
    result = operator.start(path)
    controller = worker.BackupWorker(tmp_path / 'jobs')
    assert settled(controller, result['job_id'])['state'] == 'complete'
    proof_path = controller.root / 'last-good.json'
    proof = worker._read(proof_path)
    proof['independent_validation']['result'][field] = value
    worker._atomic(proof_path, proof)
    assert operator.protection(controller.root, max_age_seconds=3600)['status'] == 'unqualified'


def test_protection_requires_available_verifier_and_preserves_legacy_bytes(tmp_path, assembly, monkeypatch):
    result = operator.start(config(tmp_path, source(tmp_path)))
    controller = worker.BackupWorker(tmp_path / 'jobs')
    assert settled(controller, result['job_id'])['state'] == 'complete'
    receipt_path = controller.root / 'last-good.json'
    original = receipt_path.read_bytes()
    monkeypatch.setattr(operator, 'verifier_module', lambda: (_ for _ in ()).throw(operator.VerifierUnavailable('planted missing verifier')))
    assert operator.protection(controller.root, max_age_seconds=3600)['status'] == 'unqualified'
    assert receipt_path.read_bytes() == original
    legacy = worker._read(receipt_path)
    del legacy['independent_validation']
    worker._atomic(receipt_path, legacy)
    historical = receipt_path.read_bytes()
    assert operator.protection(controller.root, max_age_seconds=3600)['status'] == 'unqualified'
    assert receipt_path.read_bytes() == historical


@pytest.mark.parametrize('stop', ['cancel', 'deadline'])
def test_validation_is_supervised_and_resume_keeps_exact_publication(tmp_path, assembly, stop):
    path = config(tmp_path, source(tmp_path))
    first = operator.start(path)
    controller = worker.BackupWorker(tmp_path / 'jobs')
    assert settled(controller, first['job_id'])['state'] == 'complete'
    previous = (controller.root / 'last-good.json').read_bytes()
    value = json.loads(path.read_text())
    value['worker_limits']['wall_seconds'] = 5
    path.write_text(json.dumps(value))
    (controller.root / 'block-validation').write_text('noncooperative verifier fixture')
    second = operator.start(path)
    job = second['job_id']
    try:
        wait(lambda: (controller.root / 'validation-blocked').exists())
        live = controller.status(job)
        assert live['ownership_held'] and live['independent_validation']['state'] == 'running'
        assert live['phase'] == 'independent-validation'
        assert live['independent_validation']['capture_complete'] is True
        publication = Path(live['independent_validation']['path'])
        manifest_bytes = (publication / 'snapshot.json').read_bytes()
        database_hash = worker._digest(publication / 'lattice.sqlite3')
        request_bytes = (controller.home(job) / 'request.json').read_bytes()
        with sqlite3.connect(Path(value['source']) / 'lattice.sqlite3', timeout=0.1) as db:
            db.execute("INSERT INTO planted VALUES('during independent validation')")
        if stop == 'cancel':
            controller.cancel(job)
        terminal = settled(controller, job)
        assert terminal['state'] == ('cancelled' if stop == 'cancel' else 'refused'), terminal
        assert terminal['independent_validation']['state'] == 'interrupted'
        assert (controller.root / 'last-good.json').read_bytes() == previous
        assert operator.protection(controller.root, max_age_seconds=3600)['status'] != 'protected'
        with pytest.raises(RuntimeError, match='supervised exact-generation resume'):
            controller.reconcile(job)
        assert (controller.root / 'last-good.json').read_bytes() == previous
        (controller.root / 'block-validation').rename(controller.root / 'block-validation.released')
        operator.resume(controller.root, job)
        resumed = settled(controller, job)
        assert resumed['state'] == 'complete', resumed
        assert resumed['publication']['path'] == str(publication)
        assert (publication / 'snapshot.json').read_bytes() == manifest_bytes
        assert worker._digest(publication / 'lattice.sqlite3') == database_hash
        assert (controller.home(job) / 'request.json').read_bytes() == request_bytes
        assert resumed['independent_validation']['state'] == 'complete'
    finally:
        controller.cancel(job)
        wait(lambda: not worker._held(controller.root / 'worker.lock'))


def test_live_descriptor_required_before_launch(tmp_path, assembly):
    path = config(tmp_path, source(tmp_path), reservation=True)
    with pytest.raises(ValueError, match='live volume reservation'):
        operator.start(path)
    assert not (tmp_path / 'jobs').exists()
