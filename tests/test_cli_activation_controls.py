"""Actual normal CLI controls, real durable batches and inherited kernel leases."""
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import sqlite3
import subprocess
import sys
import time

import pytest

from lattice import backup_worker as worker
from test_cli_activation_dispatch import installed, rebind
from test_snapshot_active import provider


# Installed only into a private pre-launch package copy, included in its normal
# code binding. Pause after the real status writer has exposed a committed batch.
# No production fault switch, mocked capture, provider or synthetic completion.
CHECKPOINT_GATE = '''
_control_status = Capture.status
def _gated_status(self, **kwargs):
    _control_status(self, **kwargs)
    gate = Path(GATE_PATH)
    value = strict_json_loads(gate.read_bytes())
    if self.get('checkpoint') and value['pause']:
        label = value['label']
        descriptors = []
        for fd in range(256):
            try:
                stat = os.fstat(fd)
            except OSError:
                continue
            descriptors.append([str(stat.st_dev), str(stat.st_ino)])
        tick = 0
        while value['pause'] and value['label'] == label:
            _atomic(gate.with_name('reached-' + label + '.json'), {
                'staging': str(self.staging), 'checkpoint': self.get('checkpoint'),
                'descriptors': descriptors, 'tick': tick}, durable=False)
            tick += 1
            time.sleep(.05)
            value = strict_json_loads(gate.read_bytes())
Capture.status = _gated_status
'''


def wait_for(check, *, seconds=20, label='owned CLI boundary'):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(.025)
    raise AssertionError('not reached: ' + label)


def read(path):
    return json.loads(path.read_bytes())


def held(path):
    with path.open('rb') as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
    return False


def invoke(target, root, *args):
    command = [str(target/'.venv/bin/python'), '-B', '-m', 'lattice.cli',
               'backup', '--runtime', str(target), '--json', *args]
    return command, {'LATTICE_DATA_DIR': str(root), 'PATH': os.defpath,
                     'PYTHONDONTWRITEBYTECODE': '1'}


def control(target, root, *args, success=True):
    command, env = invoke(target, root, *args)
    result = subprocess.run(command, cwd=target, env=env, capture_output=True,
                            text=True, timeout=25)
    assert (result.returncode == 0) == success, result.stdout + result.stderr
    return json.loads(result.stdout) if success else result.stderr


def completed_rows(staging):
    with sqlite3.connect(staging.with_name(staging.name+'.work')/'state.sqlite3') as db:
        return db.execute('SELECT path,sha256,completed_at FROM files WHERE completed_at IS NOT NULL ORDER BY path').fetchall()


@pytest.mark.oracle
@pytest.mark.concurrency
@pytest.mark.parametrize('lose_parent', [False, True], ids=['cancel-resume', 'parent-loss-cancel-resume'])
def test_actual_cli_cancel_exact_resume_and_parent_loss(lattice_env, tmp_path, monkeypatch, lose_parent):
    provider(lattice_env, empty=True)
    root = lattice_env['config'].data_root
    package = tmp_path/'bound-package'
    shutil.copytree(Path(__file__).resolve().parents[1]/'lattice', package/'lattice',
                    ignore=shutil.ignore_patterns('__pycache__'))
    gate = tmp_path/'gate.json'
    worker._atomic(gate, {'pause': True, 'label': 'first'})
    path = package/'lattice/snapshot_capture.py'
    path.write_text(path.read_text() + '\nGATE_PATH = '+repr(str(gate))+'\n'+CHECKPOINT_GATE)
    target, home = installed(tmp_path, root, monkeypatch, package_root=package)
    # A legacy fallthrough must fail through the actual separately executed CLI.
    path = package/'lattice/cli.py'
    path.write_text(path.read_text().replace('    snapshot = create_snapshot(', "    raise AssertionError('legacy capture reached')\n    snapshot = create_snapshot("))
    command, env = invoke(target, root, '--reason', 'pre-upgrade')
    controller = worker.BackupWorker(tmp_path/'jobs')
    parents = []
    job_id = None
    try:
        with (tmp_path/'caller-first.stdout').open('w') as out, (tmp_path/'caller-first.stderr').open('w') as err:
            parent = subprocess.Popen(command, cwd=target, env=env, stdout=out, stderr=err,
                                      start_new_session=True)
        parents.append(parent)
        marker = wait_for(lambda: read(tmp_path/'reached-first.json') if (tmp_path/'reached-first.json').exists() else None,
                          label='real durable first capture checkpoint')
        job_id = read(controller.root/'active.json')['job_id']
        job_home = controller.home(job_id)
        request_bytes = (job_home/'request.json').read_bytes()
        request = json.loads(request_bytes)
        assert request['reason'] == 'pre-upgrade'
        status = control(target, root, '--action', 'status', '--job', job_id)
        assert status['job_id'] == job_id and status['ownership_held']
        staging = Path(marker['staging'])
        rows = completed_rows(staging)
        assert rows and marker['checkpoint']
        database_sha = hashlib.sha256((staging/'lattice.sqlite3').read_bytes()).hexdigest()
        reservations = list((tmp_path/'storage-state/reservations').rglob('*.json'))
        assert len(reservations) == 1 and held(reservations[0])
        original_reservation = reservations[0]
        identity = lambda p: [str(p.stat().st_dev), str(p.stat().st_ino)]
        original_identity = identity(original_reservation)
        assert original_identity in marker['descriptors'], 'capture child did not inherit real reservation'
        if lose_parent:
            # Only the new group owned by this unreaped Popen: CLI + synchronous
            # wrapper. The worker promises a separate session and must survive.
            os.killpg(parent.pid, signal.SIGKILL)
            assert parent.wait(timeout=5) == -signal.SIGKILL
            tick = marker['tick']
            wait_for(lambda: read(tmp_path/'reached-first.json')['tick'] > tick+2,
                     seconds=5, label='capture advances after caller and wrapper loss')
            assert held(original_reservation), 'parent loss freed an active job reservation'
            status = control(target, root, '--action', 'status', '--job', job_id)
            assert status['ownership_held'] and status['supervisor_alive']
            assert status['latest_durable_checkpoint'] == marker['checkpoint']
        cancelled = control(target, root, '--action', 'cancel', '--job', job_id)
        assert cancelled['job_id'] == job_id
        terminal = wait_for(lambda: (s if s['state'] in worker.TERMINAL and not s['ownership_held'] else None)
                            if (s := controller.status(job_id)) else None, label='actual CLI cancellation terminal')
        assert terminal['state'] == 'cancelled', terminal
        if not lose_parent:
            assert parent.wait(timeout=5) == 1
            assert 'no automatic retry: cancelled' in (tmp_path/'caller-first.stderr').read_text()
        assert not held(original_reservation)
        assert completed_rows(staging) == rows
        assert terminal['latest_durable_checkpoint'] == marker['checkpoint']
        assert not (controller.root/'last-good.json').exists()
        assert not list((controller.root/'generations').glob('*/snapshot.json'))
        original_attempts = sorted(p.name for p in (job_home/'attempts').iterdir())
        assert len(original_attempts) == 1
        # Wrong job/config/source must fail without new attempts or publication.
        assert 'No such file' in control(target, root, '--resume-job', '0'*32, success=False)
        operator_path = home/'operator.json'
        operator_bytes = operator_path.read_bytes()
        changed = json.loads(operator_bytes); changed['reason'] = 'different retained configuration'
        operator_path.write_text(json.dumps(changed)); rebind(target, home)
        assert 'configuration differs' in control(target, root, '--resume-job', job_id, success=False)
        operator_path.write_bytes(operator_bytes); rebind(target, home)
        assert 'reason differs' in control(target, root, '--resume-job', job_id, '--reason', 'other', success=False)
        database = root/'lattice.sqlite3'
        parked = tmp_path/'original.sqlite3'
        database.rename(parked); shutil.copyfile(parked, database)
        assert 'source identity changed' in control(target, root, '--resume-job', job_id, success=False)
        database.rename(tmp_path/'replacement.sqlite3'); parked.rename(database)
        assert sorted(p.name for p in (job_home/'attempts').iterdir()) == original_attempts
        assert (job_home/'request.json').read_bytes() == request_bytes
        assert completed_rows(staging) == rows
        worker._atomic(gate, {'pause': True, 'label': 'resume'})
        command, env = invoke(target, root, '--resume-job', job_id, '--reason', 'pre-upgrade')
        with (tmp_path/'caller-resume.stdout').open('w') as out, (tmp_path/'caller-resume.stderr').open('w') as err:
            resumed = subprocess.Popen(command, cwd=target, env=env, stdout=out, stderr=err, start_new_session=True)
        parents.append(resumed)
        resumed_marker = wait_for(lambda: read(tmp_path/'reached-resume.json') if (tmp_path/'reached-resume.json').exists() else None,
                                 label='exact resumed capture checkpoint')
        assert resumed_marker['staging'] == str(staging)
        assert completed_rows(staging) == rows
        assert (job_home/'request.json').read_bytes() == request_bytes
        fresh = [p for p in (tmp_path/'storage-state/reservations').rglob('*.json') if held(p)]
        assert len(fresh) == 1 and identity(fresh[0]) != original_identity
        fresh_identity = identity(fresh[0])
        assert fresh_identity in resumed_marker['descriptors'], 'resumed child lacks freshly admitted lease'
        worker._atomic(gate, {'pause': False, 'label': 'resume'})
        assert resumed.wait(timeout=25) == 0, (tmp_path/'caller-resume.stderr').read_text()
        result = read(tmp_path/'caller-resume.stdout')
        assert result['state'] == 'complete' and result['job_id'] == job_id
        publication = Path(result['snapshot'])
        assert result['generation'] == str(staging)
        assert read(publication/'snapshot.json')['generated_object']['artifact_id'] == read(staging.with_name(staging.name+'.work')/'status.json')['artifact_id']
        assert hashlib.sha256((publication/'lattice.sqlite3').read_bytes()).hexdigest() == database_sha
        assert result['request_sha256'] == hashlib.sha256(request_bytes).hexdigest()
        assert result['publication']['independent_validation']['result']['capture_verified'] is True
        final_rows = {row[0]: row[1:] for row in completed_rows(staging)}
        assert all(final_rows[p] == (sha, at) for p, sha, at in rows)
        assert len(list((job_home/'attempts').iterdir())) == 2
        assert (job_home/'attempts'/original_attempts[0]/'terminal.json').is_file()
        assert not held(fresh[0])
        # Re-check bytes with the independent verifier, outside worker receipts.
        from lattice.snapshot_verification import verify_snapshot_v5
        independent_spool = tmp_path/'post-run-independent'
        independent_spool.mkdir()
        independent = verify_snapshot_v5(publication, spool_directory=independent_spool)
        assert independent['capture_verified'] and independent['snapshot_artifact_id'] == result['artifact_id']
        assert 'complete/abandoned' in control(target, root, '--resume-job', job_id, success=False)
        assert len(list((job_home/'attempts').iterdir())) == 2
        worker._atomic(tmp_path/'consequences.json', {'job_id': job_id,
            'parent_lost': lose_parent, 'request_sha256': result['request_sha256'],
            'checkpoint_before': marker['checkpoint'], 'retained_rows': rows,
            'original_reservation_identity': original_identity,
            'fresh_reservation_identity': fresh_identity,
            'artifact_id': result['artifact_id'], 'independent': independent})
    finally:
        worker._atomic(gate, {'pause': False, 'label': 'teardown'})
        if job_id:
            controller.cancel(job_id)
            wait_for(lambda: not worker._held(controller.root/'worker.lock'), label='owned job quiescent')
        for process in parents:
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=5)
