"""Explicit external checks; see BACKUP_TESTING.md for the candidate/hash setup.

This filename is outside pytest's default discovery patterns. Selecting it runs
both wrapper checks; missing or mismatched setup fails rather than skipping.
"""
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import threading
import time

import pytest

from lattice import backup_worker as worker
from test_backup_operator import ROOT, INSTALL_DOUBLE, HARNESS, config, source, wait, settled


@pytest.fixture
def storage_integration(tmp_path, monkeypatch):
    names = ('LATTICE_TEST_STORAGE_DIR', 'LATTICE_TEST_STORAGE_SHA256', 'LATTICE_TEST_BACKUP_SHA256')
    missing = [name for name in names if not os.environ.get(name)]
    if missing:
        pytest.fail('External wrapper setup required: set ' + ', '.join(missing)
                    + '; see tests/BACKUP_TESTING.md. No live wrapper is selected implicitly.', pytrace=False)
    directory = Path(os.environ[names[0]])
    if not directory.is_absolute():
        pytest.fail('LATTICE_TEST_STORAGE_DIR must be an absolute candidate directory', pytrace=False)
    # Bind both files before executing either, regardless of sys.path or any
    # pre-existing module named storage/lattice_backup in the pytest process.
    sources = {}
    for name, key in (('storage', names[1]), ('lattice_backup', names[2])):
        path = directory / (name + '.py')
        try:
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
        except OSError as error:
            pytest.fail(f'External candidate unavailable: {path}: {error}', pytrace=False)
        if digest != os.environ[key]:
            pytest.fail(f'External candidate hash mismatch: {path}; expected {key}', pytrace=False)
        sources[name] = path
    modules = {}
    for name, path in sources.items():
        spec = importlib.util.spec_from_file_location(name, path)
        module = importlib.util.module_from_spec(spec)
        monkeypatch.setitem(sys.modules, name, module)
        spec.loader.exec_module(module)
        if name == 'storage':
            # Bind wrapper defaults to fixture state before importing it.
            monkeypatch.setattr(module, 'STATE', tmp_path / 'storage-state')
        modules[name] = module
    return modules['storage'], modules['lattice_backup'], directory


def test_wrapper_real_verifier_active_source_and_foreground_progress(lattice_env, tmp_path, monkeypatch, storage_integration):
    storage, lattice_backup, _directory = storage_integration
    from test_snapshot_active import provider
    monkeypatch.delitem(sys.modules, 'lattice.snapshot_verification', raising=False)
    attempt, _, _, _ = provider(lattice_env, empty=True)
    root = lattice_env['config'].data_root
    path = config(tmp_path, root, reservation=True)
    monkeypatch.setenv('LATTICE_DATA_DIR', str(root))
    monkeypatch.setattr(sys, 'argv', ['lattice_backup', '--data-root', str(root), '--operator-config', str(path)])
    monkeypatch.setattr(storage, 'STATE', tmp_path / 'storage-state')
    stopped = threading.Event()
    commits, failures = [], []
    def foreground():
        try:
            while not stopped.is_set():
                lattice_env['store'].record_event(project_id=lattice_env['project']['project_id'],
                    event_type='fixture.foreground', subject_type='project',
                    subject_id=lattice_env['project']['project_id'], payload={'fixture': 'foreground'})
                commits.append(time.monotonic())
                stopped.wait(0.05)
        except Exception as error:
            failures.append(str(error))
    thread = threading.Thread(target=foreground)
    thread.start()
    try:
        assert lattice_backup.main() == 0
    finally:
        stopped.set()
        thread.join(timeout=5)
    assert not failures and len(commits) >= 2
    status = json.loads((storage.STATE / 'lattice-backup.json').read_text())
    assert status['phase'] == 'complete'
    assert status['job']['publication']['independent_validation']['result']['capture_verified'] is True
    with sqlite3.connect(root / 'lattice.sqlite3') as db:
        assert db.execute('SELECT state FROM attempts WHERE attempt_id=?', (attempt['attempt_id'],)).fetchone() == ('running',)


def test_wrapper_death_retains_volume_lease_in_supervisor_and_capture(tmp_path, storage_integration):
    _storage, _wrapper, directory = storage_integration
    root = source(tmp_path)
    path = config(tmp_path, root, reservation=True)
    jobs = tmp_path / 'jobs'
    jobs.mkdir()
    (jobs / 'block').write_text('hold completed capture checkpoint')
    script = 'import sys, os, subprocess\n' + INSTALL_DOUBLE + '\nHARNESS = ' + repr(HARNESS) + r'''
original = subprocess.Popen
def launch(args, **kwargs):
    if args[1:4] == ['-m', 'lattice.backup_worker', 'supervise']:
        args = [sys.executable, '-c', HARNESS, HARNESS, 'supervise', *args[4:]]
    return original(args, **kwargs)
w.subprocess.Popen = launch
sys.path.insert(0, sys.argv[1])
import lattice_backup, storage
storage.STATE = Path(sys.argv[2])
sys.argv = ['lattice_backup', '--data-root', sys.argv[3], '--operator-config', sys.argv[4]]
raise SystemExit(lattice_backup.main())
'''
    env = dict(os.environ, PYTHONPATH=str(ROOT), LATTICE_DATA_DIR=str(root))
    log = (tmp_path / 'wrapper.log').open('wb')
    process = subprocess.Popen([sys.executable, '-c', script, str(directory), str(tmp_path / 'storage-state'), str(root), str(path)],
                               env=env, stdout=log, stderr=log)
    controller = worker.BackupWorker(jobs)
    try:
        wait(lambda: (jobs / 'blocked').exists() or process.poll() is not None)
        assert process.poll() is None, (tmp_path / 'wrapper.log').read_text()
        job = worker._read(jobs / 'active.json')['job_id']
        request_bytes = (controller.home(job) / 'request.json').read_bytes()
        process.kill()  # Only this fixture-owned Popen; no saved-PID authority.
        process.wait(timeout=5)
        records = list((tmp_path / 'storage-state/reservations' / str(root.stat().st_dev)).glob('*.json'))
        assert len(records) == 1
        observed = json.loads((controller.home(job) / 'child-lease-observation.json').read_text())
        assert observed == [{'device': records[0].stat().st_dev, 'inode': records[0].stat().st_ino}]
        assert worker._held(records[0]), 'dead wrapper released the live capture volume lease'
        assert controller.status(job)['ownership_held']
        with sqlite3.connect(root / 'lattice.sqlite3', timeout=0.1) as db:
            db.execute("INSERT INTO planted VALUES('after wrapper death')")
        (jobs / 'block').rename(jobs / 'block.released')
        status = settled(controller, job)
        assert status['state'] == 'complete', status
        assert not worker._held(records[0]), 'lease leaked after proven child exit'
        assert (controller.home(job) / 'request.json').read_bytes() == request_bytes
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)
        if (jobs / 'active.json').exists():
            controller.cancel(worker._read(jobs / 'active.json')['job_id'])
            wait(lambda: not worker._held(jobs / 'worker.lock'))
        log.close()
