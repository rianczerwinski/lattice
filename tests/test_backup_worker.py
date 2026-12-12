"""Real owned child, checkpoint and source-state oracles; no live runtime."""
import asyncio
import fcntl
import hashlib
import json
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
import time

import pytest

from lattice import backup_worker as worker
from lattice.snapshot_capture import CaptureLimits


def source(tmp_path, count=4):
    root = tmp_path / 'source'
    root.mkdir()
    with sqlite3.connect(root / 'lattice.sqlite3') as connection:
        connection.execute('CREATE TABLE example(value TEXT)')
        connection.execute("INSERT INTO example VALUES('independent planted source')")
    (root / 'model-runs').mkdir()
    for n in range(count):
        (root / 'model-runs' / str(n)).write_bytes(bytes([n % 256]) * 2048)
    return root


def wait_for(check, seconds=20):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        value = check()
        if value:
            return value
        time.sleep(0.025)
    raise AssertionError('owned synthetic job did not reach expected boundary')


def oracle_child_alive(home):
    # Kernel lifetime oracle unknown to the production supervisor. No numeric
    # PID, producer terminal status, or production ownership lock is the oracle.
    path = home / 'oracle-child.lock'
    if not path.exists():
        return False
    with path.open('rb') as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
    return False


def settled(controller, job_id, seconds=20):
    def check():
        status = controller.status(job_id)
        return status if status['state'] in worker.TERMINAL and not status['ownership_held'] else None
    return wait_for(check, seconds)


def submit(controller, root, *, wall=10, capture_limits=None, grace=0.15, **kwargs):
    return controller.submit(root, limits=worker.WorkerLimits(wall_seconds=wall, poll_seconds=0.05,
                                terminate_seconds=grace, **kwargs),
                             capture_limits=capture_limits or CaptureLimits(deadline_seconds=30, min_free_bytes=0,
                                                          checkpoint_files=1), reason='synthetic resource qualification')


@pytest.fixture
def jobs(tmp_path):
    controller = worker.BackupWorker(tmp_path / 'jobs')
    yield controller
    # Only the deliberate fixture-owned job is cancelled. No PID enumeration.
    active = controller.root / 'active.json'
    if active.exists():
        job_id = worker._read(active)['job_id']
        controller.cancel(job_id)
        wait_for(lambda: not worker._held(controller.root / 'worker.lock'))


@pytest.mark.oracle
def test_real_capture_and_public_status(jobs, tmp_path):
    root = source(tmp_path)
    started = time.monotonic()
    job_id = submit(jobs, root)
    result = settled(jobs, job_id)
    assert result['state'] == 'complete', result
    receipt = result['publication']
    saved = Path(receipt['path'])
    with sqlite3.connect(saved / 'lattice.sqlite3') as connection:
        assert connection.execute('SELECT value FROM example').fetchone() == ('independent planted source',)
    for original in (root / 'model-runs').iterdir():
        assert (saved / 'model-runs' / original.name).read_bytes() == original.read_bytes()
    assert hashlib.sha256((saved / 'snapshot.json').read_bytes()).hexdigest() == receipt['manifest_sha256']
    status = jobs.protection(max_age_seconds=3600)
    assert status['status'] == 'protected'
    assert status['latest_verified_publication'] == receipt
    assert status['recovery_boundary_age_seconds'] >= 0
    assert jobs.protection(max_age_seconds=0.000001)['status'] == 'overdue'
    assert result['capture']['remaining_files'] == 0
    request = worker._read(jobs.home(job_id) / 'request.json')
    assert request['code'][str(Path(worker.__file__).resolve())] == hashlib.sha256(Path(worker.__file__).read_bytes()).hexdigest()
    print('REAL_CAPTURE_SAMPLE', json.dumps({'elapsed': time.monotonic() - started,
        'files': result['capture']['completed_files'], 'payload_bytes': result['capture']['completed_bytes'],
        'observations': result.get('observations'), 'capture': result['capture']}, sort_keys=True))


# Inject faults inside an actual separately supervised child, before its real
# online entry point. Production code has no arbitrary runner or fault switch.
SUPERVISOR_HARNESS = r'''
import os, sys, subprocess
from pathlib import Path
from lattice import backup_worker as w
fault = sys.argv[1]
original = subprocess.Popen
child_script = r"""
import os, sys, time, signal, fcntl
from pathlib import Path
from lattice import backup_worker as w
from lattice import snapshot_capture as c
fault = sys.argv[1]
home = Path(sys.argv[2])
oracle = (home / 'oracle-child.lock').open('wb')
fcntl.flock(oracle, fcntl.LOCK_EX)
original = c.Capture.phase
def phase(self, name):
    original(self, name)
    if name == 'copying-finite-extents':
        (home / 'fault-reached').write_text(str(os.getpid()))
        if fault == 'stall':
            signal.signal(signal.SIGTERM, signal.SIG_IGN)
            while True: time.sleep(0.05)
if fault == 'stall': c.Capture.phase = phase
if fault in {'checkpoint-stall', 'cooperative-cancel'}:
    original_status = c.Capture.status
    def status(self, **kwargs):
        original_status(self, **kwargs)
        if self.get('checkpoint') and not (home / 'fault-reached').exists():
            (home / 'fault-reached').write_text(str(os.getpid()))
            while True:
                if fault == 'cooperative-cancel':
                    c.check_resources()
                time.sleep(0.01)
    c.Capture.status = status
    original_check = c.Capture.check
    def check(self, **kwargs):
        # A durable first batch is the fault boundary. Status throttling must
        # not let the whole tiny source complete before the planted stall.
        if self.get('checkpoint'):
            kwargs['force'] = True
        return original_check(self, **kwargs)
    c.Capture.check = check
if fault == 'fail':
    def fail(self):
        (home / 'fault-reached').write_text(str(os.getpid()))
        time.sleep(0.75)
        raise OSError('planted capture failure')
    c.Capture.copy_files = fail
if fault == 'force-copy': c._try_clone_extent = lambda *args: False
if fault == 'sqlite-heap-excess':
    original_copy = c.Capture.copy_files
    def exhaust(self):
        original_copy(self)
        import sqlite3
        with sqlite3.connect(':memory:') as db:
            db.execute('SELECT hex(zeroblob(67108864))').fetchone()
        raise AssertionError('SQLite heap limit failed')
    c.Capture.copy_files = exhaust
if fault == 'nested-spool':
    original_copy = c.Capture.copy_files
    def grow(self):
        original_copy(self)
        from lattice.snapshot_index import SnapshotIndex
        with SnapshotIndex() as outer, SnapshotIndex() as inner:
            for index in (outer, inner):
                index.connection.execute('PRAGMA cache_size=1')
                index.connection.execute('CREATE TABLE growth(value BLOB)')
            for n in range(1000):
                index = outer if n % 2 else inner
                index.connection.execute('INSERT INTO growth VALUES(?)', (b'x' * 16384,))
                self.resources.poll(force=True)
        raise AssertionError('required nested spool budget did not refuse')
    c.Capture.copy_files = grow
if fault == 'post-publication-stall':
    atomic = w._atomic
    def after_result(path, value, **kwargs):
        atomic(path, value, **kwargs)
        if path.name == 'result.json':
            (home / 'fault-reached').write_text(str(os.getpid()))
            while True: time.sleep(0.05)
    w._atomic = after_result
raise SystemExit(w._capture(home, sys.argv[3]))
"""
def launch(args, **kwargs):
    marker = args.index('-m') if '-m' in args else -1
    if marker >= 0 and args[marker+1:marker+3] == ['lattice.backup_worker', 'capture']:
        args = [sys.executable, '-c', child_script, fault, *args[marker+3:marker+5]]
    return original(args, **kwargs)
w.subprocess.Popen = launch
if fault == 'missing-resources':
    original_observe = w._observe_filesystem
    def observe(*args):
        result = original_observe(*args)
        result['free_bytes'] = None
        result['errors']['free'] = 'planted unreadable volume observation'
        return result
    w._observe_filesystem = observe
if fault == 'known-rss-excess':
    original_observe = w._observe
    def observe(*args):
        result = original_observe(*args)
        result['rss_bytes'] = 1001
        result['errors'].pop('process', None)
        return result
    w._observe = observe
if fault == 'unreadable-capture-status':
    def unreadable(*args): raise OSError('planted unreadable capture telemetry')
    w._capture_status = unreadable
if fault == 'full-status-disk':
    original_atomic = w._atomic
    def atomic(path, value, **kwargs):
        if path.name == 'status.json' and value.get('child_pid'):
            raise OSError('planted ENOSPC during child identity/status write')
        return original_atomic(path, value, **kwargs)
    w._atomic = atomic
if fault == 'source-replaced':
    original_promote = w._promote
    def promote(root, request, receipt):
        import sqlite3
        source = Path(request['source'])
        replacement = source / 'replacement.sqlite3'
        with sqlite3.connect(replacement) as db: db.execute('CREATE TABLE replacement(value)')
        os.replace(replacement, source / 'lattice.sqlite3')
        return original_promote(root, request, receipt)
    w._promote = promote
w._supervise(Path(sys.argv[2]), sys.argv[3], int(sys.argv[4]))
'''


def fault_supervisor(monkeypatch, fault, handles=None):
    original = subprocess.Popen
    def launch(args, **kwargs):
        marker = args.index('-m') if '-m' in args else -1
        if marker >= 0 and args[marker+1:marker+3] == ['lattice.backup_worker', 'supervise']:
            args = [sys.executable, '-c', SUPERVISOR_HARNESS, fault, *args[marker+3:]]
            process = original(args, **kwargs)
            if handles is not None:
                handles.append(process)
            return process
        return original(args, **kwargs)
    monkeypatch.setattr(worker.subprocess, 'Popen', launch)


@pytest.mark.oracle
def test_status_does_not_pair_an_alive_supervisor_with_released_ownership(jobs, monkeypatch):
    job_id = 'a' * 32
    home = jobs.home(job_id)
    home.mkdir()
    worker._atomic(home / 'request.json', {'job_id': job_id, 'limits': {}})
    worker._atomic(home / 'status.json', {'state': 'refused', 'attempt_id': None})
    supervisor_path = home / 'supervisor.lock'
    ownership_path = jobs.root / 'worker.lock'
    ownership = worker._lock(ownership_path)
    supervisor = worker._lock(supervisor_path)
    held = worker._held
    locks = [supervisor, ownership]
    idle_probe = []

    def release_after_supervisor_observation(path):
        observed = held(path)
        if path == supervisor_path and observed:
            while locks:
                os.close(locks.pop(0))
        elif path == supervisor_path:
            idle_probe.append(held(ownership_path))
        return observed

    try:
        monkeypatch.setattr(worker, '_held', release_after_supervisor_observation)
        during_release = jobs.status(job_id)
        assert not locks, 'fixture must release both actual kernel locks during the sample'
        assert during_release['supervisor_alive'] and during_release['ownership_held']
        after_release = jobs.status(job_id)
        assert not after_release['supervisor_alive'] and not after_release['ownership_held']
        assert idle_probe == [True], 'an idle status sample must fence new ownership during the supervisor probe'
        assert not held(ownership_path), 'status releases its observation descriptor'
    finally:
        for descriptor in locks:
            os.close(descriptor)


@pytest.mark.oracle
def test_stalled_child_deadline_and_no_duplicate(jobs, tmp_path, monkeypatch):
    fault_supervisor(monkeypatch, 'stall')
    root = source(tmp_path)
    # Include cold child imports and sealing before the planted unresponsive
    # capture. Still require bounded TERM-to-KILL escalation after admission.
    wall = 10
    job_id = submit(jobs, root, wall=wall)
    home = jobs.home(job_id)
    wait_for(lambda: (home / 'fault-reached').exists())
    assert oracle_child_alive(home)
    with pytest.raises(worker.BackupJobActive, match='ownership is active'):
        submit(jobs, root)
    result = settled(jobs, job_id, seconds=wall + 5)
    assert result['state'] == 'refused' and 'wall-time' in result['failure'], result
    assert result['returncode'] == -signal.SIGKILL
    assert not oracle_child_alive(home)
    assert not result['supervisor_alive']
    assert result['elapsed_seconds'] < wall + 3
    assert not (jobs.root / 'last-good.json').exists()
    assert result['generation'] and (Path(result['generation']) / 'lattice.sqlite3').is_file()


@pytest.mark.oracle
def test_cancel_completed_batches_and_resume_exact_generation(jobs, tmp_path, monkeypatch):
    fault_supervisor(monkeypatch, 'checkpoint-stall')
    root = source(tmp_path, 12)
    job_id = submit(jobs, root)
    home = jobs.home(job_id)
    wait_for(lambda: (home / 'fault-reached').exists())
    before = jobs.status(job_id)
    generation = Path(before['generation'])
    checkpoint = before['latest_durable_checkpoint']
    sealed_sha = hashlib.sha256((generation / 'lattice.sqlite3').read_bytes()).hexdigest()
    with sqlite3.connect(generation.with_name(generation.name + '.work') / 'state.sqlite3') as db:
        rows = db.execute('SELECT path,sha256,completed_at FROM files WHERE completed_at IS NOT NULL').fetchall()
    assert rows and checkpoint
    jobs.cancel(job_id)
    cancelled = settled(jobs, job_id)
    assert cancelled['state'] == 'cancelled'
    assert not oracle_child_alive(home)
    assert not list((home / 'capture').glob('*/snapshot.json'))
    assert jobs.status(job_id)['latest_durable_checkpoint'] == checkpoint
    # Source changes after sealing must not silently replace the sealed image.
    with sqlite3.connect(root / 'lattice.sqlite3') as db:
        db.execute("UPDATE example SET value='newer live source'")
    monkeypatch.undo()
    jobs.resume(job_id)
    completed = settled(jobs, job_id)
    assert completed['state'] == 'complete', completed
    publication = Path(completed['publication']['path'])
    assert hashlib.sha256((publication / 'lattice.sqlite3').read_bytes()).hexdigest() == sealed_sha
    with sqlite3.connect(generation.with_name(generation.name + '.work') / 'state.sqlite3') as db:
        for path, sha, at in rows:
            assert db.execute('SELECT sha256,completed_at FROM files WHERE path=?', (path,)).fetchone() == (sha, at)
    assert len(list((home / 'attempts').iterdir())) == 2
    assert (home / 'attempts' / cancelled['attempt_id'] / 'terminal.json').exists()


@pytest.mark.oracle
def test_launcher_loss_reattach_and_supervisor_loss(jobs, tmp_path, monkeypatch):
    # The launcher is a separate process that exits abruptly without waiting.
    # Four files leave both completed and unfinished work at the planted first
    # checkpoint. This tests ownership/recovery, not bulk-copy throughput.
    root = source(tmp_path, 4)
    script = '''
import os, sys
from pathlib import Path
from lattice.backup_worker import BackupWorker, WorkerLimits
from lattice.snapshot_capture import CaptureLimits
w = BackupWorker(Path(sys.argv[1]))
print(w.submit(Path(sys.argv[2]), limits=WorkerLimits(wall_seconds=15,poll_seconds=.05),
 capture_limits=CaptureLimits(deadline_seconds=20,min_free_bytes=0), reason='detached'), flush=True)
os._exit(0)
'''
    launched = subprocess.run([sys.executable, '-c', script, str(jobs.root), str(root)],
                              capture_output=True, text=True, timeout=5, check=True)
    job_id = launched.stdout.strip()
    fresh = worker.BackupWorker(jobs.root)
    assert settled(fresh, job_id)['state'] == 'complete'
    handles = []
    fault_supervisor(monkeypatch, 'checkpoint-stall', handles)
    orphan_id = submit(jobs, root)
    home = jobs.home(orphan_id)
    wait_for(lambda: (home / 'fault-reached').exists())
    before = jobs.status(orphan_id)
    generation = Path(before['generation'])
    work = generation.with_name(generation.name + '.work') / 'state.sqlite3'
    with sqlite3.connect(work) as db:
        retained = db.execute("SELECT path,sha256,completed_at FROM files WHERE path LIKE 'model-runs/%' AND completed_at IS NOT NULL").fetchall()
    assert before['latest_durable_checkpoint'] and 0 < len(retained) < 4
    supervisor = handles[0]  # Deliberately owned Popen, no PID lookup/signalling.
    supervisor.kill()
    supervisor.wait(timeout=5)
    wait_for(lambda: not worker._held(jobs.root / 'worker.lock'))
    orphan = fresh.status(orphan_id)
    assert orphan['state'] == 'orphaned'
    assert not oracle_child_alive(home)
    assert orphan['latest_durable_checkpoint'] == before['latest_durable_checkpoint']
    with pytest.raises(RuntimeError, match='inspection'):
        submit(fresh, root)
    monkeypatch.undo()
    fresh.resume(orphan_id)
    assert settled(fresh, orphan_id)['state'] == 'complete'
    with sqlite3.connect(work) as db:
        for path, digest, completed_at in retained:
            assert db.execute('SELECT sha256,completed_at FROM files WHERE path=?', (path,)).fetchone() == (digest, completed_at)


@pytest.mark.oracle
def test_resource_observation_policy():
    capture = CaptureLimits(min_free_bytes=10, max_wal_bytes=100)
    limits = worker.WorkerLimits(wall_seconds=10, max_rss_bytes=1000, max_volume_growth_bytes=100)
    known = {'free_bytes': 1000, 'wal_bytes': 0, 'rss_bytes': 50}
    assert worker._refusal(known, 1000, limits, capture) is None
    for key in ('free_bytes', 'wal_bytes', 'rss_bytes'):
        result = worker._refusal(dict(known, **{key: None}), 1000, limits, capture)
        assert 'unavailable' in result
    for key, value, reason in [('free_bytes', 5, 'free disk'), ('wal_bytes', 101, 'WAL'),
                               ('rss_bytes', 1001, 'RSS'), ('free_bytes', 850, 'allocation')]:
        assert reason in worker._refusal(dict(known, **{key: value}), 1000, limits, capture)


@pytest.mark.oracle
def test_missing_resource_observation_stops_before_capture(jobs, tmp_path, monkeypatch):
    fault_supervisor(monkeypatch, 'missing-resources')
    job_id = submit(jobs, source(tmp_path))
    result = settled(jobs, job_id)
    assert result['state'] == 'refused' and 'observation unavailable' in result['failure']
    assert result['observations']['free_bytes'] is None
    assert 'unreadable' in result['observations']['errors']['free']
    assert result['generation'] is None
    assert not oracle_child_alive(jobs.home(job_id))


@pytest.mark.oracle
def test_budget_refusal_preserves_last_good(jobs, tmp_path):
    root = source(tmp_path)
    good_id = submit(jobs, root)
    assert settled(jobs, good_id)['state'] == 'complete'
    good = (jobs.root / 'last-good.json').read_bytes()
    # A budget of one byte is either exceeded or unobservable, both refuse.
    refused_id = submit(jobs, root, max_rss_bytes=1)
    refused = settled(jobs, refused_id)
    assert refused['state'] == 'refused' and 'RSS' in refused['failure']
    assert (jobs.root / 'last-good.json').read_bytes() == good
    status = jobs.protection(max_age_seconds=0.000001)
    assert status['status'] == 'overdue' and status['overdue']
    assert status['latest_verified_publication']['job_id'] == good_id


@pytest.mark.oracle
@pytest.mark.parametrize('budget', ['wal', 'staging'])
def test_real_capture_resource_refusal(jobs, tmp_path, budget):
    root = source(tmp_path)
    with sqlite3.connect(root / 'lattice.sqlite3') as connection:
        connection.execute('PRAGMA journal_mode=WAL')
        connection.execute("INSERT INTO example VALUES('visible WAL write')")
        connection.commit()
        assert (root / 'lattice.sqlite3-wal').stat().st_size > 0
        limits = CaptureLimits(deadline_seconds=30, min_free_bytes=0,
            max_wal_bytes=1 if budget == 'wal' else 1024 * 1024,
            max_staging_bytes=1 if budget == 'staging' else 1024 * 1024)
        job_id = submit(jobs, root, capture_limits=limits)
        result = settled(jobs, job_id)
    assert result['state'] == 'refused', result
    assert ('WAL' if budget == 'wal' else 'staging') in result['failure']
    assert not (jobs.root / 'last-good.json').exists()
    assert not list((jobs.home(job_id) / 'capture').glob('*/snapshot.json'))


@pytest.mark.oracle
def test_code_drift_refuses_exact_generation_resume(jobs, tmp_path, monkeypatch):
    fault_supervisor(monkeypatch, 'checkpoint-stall')
    root = source(tmp_path)
    job_id = submit(jobs, root)
    wait_for(lambda: (jobs.home(job_id) / 'fault-reached').exists())
    jobs.cancel(job_id)
    prior = settled(jobs, job_id)
    attempts = set((jobs.home(job_id) / 'attempts').iterdir())
    monkeypatch.setattr(worker, '_code', lambda: {'planted-code-drift': '0' * 64})
    with pytest.raises(OSError, match='binding changed'):
        jobs.resume(job_id)
    assert set((jobs.home(job_id) / 'attempts').iterdir()) == attempts
    assert jobs.status(job_id)['latest_durable_checkpoint'] == prior['latest_durable_checkpoint']


@pytest.mark.asyncio
async def test_failed_capture_does_not_change_foreground_health(jobs, lattice_env, tmp_path, monkeypatch):
    import httpx
    from lattice import server
    from lattice.contracts import ProjectCreate
    fault_supervisor(monkeypatch, 'fail')
    app = server.create_app(lattice_env['config'])
    latencies = []
    owned_samples = 0
    # Real synthetic runtime and its lifecycle; no substitute readiness object.
    # No fixture contains dispatchable work and no listening socket is opened.
    async with app.router.lifespan_context(app):
        job_id = submit(jobs, lattice_env['config'].data_root)
        await asyncio.to_thread(wait_for, lambda: (jobs.home(job_id) / 'fault-reached').exists())
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://testserver') as client:
            for n in range(12):
                owned_samples += int(oracle_child_alive(jobs.home(job_id)))
                started = time.monotonic()
                response = await client.get('/api/health')
                # Real FULL-ledger writes on the captured source, alongside ASGI.
                project = await asyncio.to_thread(app.state.store.create_project,
                    ProjectCreate(title=f'foreground-{n}', purpose='synthetic contention'))
                assert app.state.store.get_project(project['project_id'])['title'] == f'foreground-{n}'
                latencies.append(time.monotonic() - started)
                assert response.status_code == 200 and response.json()['conversation_ready'] is True
                await asyncio.sleep(0.025)
            result = await asyncio.to_thread(settled, jobs, job_id)
            assert result['state'] == 'failed'
            assert jobs.protection(max_age_seconds=3600)['status'] == 'unprotected'
            assert (await client.get('/api/health')).json()['status'] == 'ok'
    assert owned_samples > 0
    print('FOREGROUND_REQUEST_AND_COMMIT_SAMPLE', json.dumps({'seconds': latencies, 'owned_child_samples': owned_samples}))


def prepared_job(controller, root, monkeypatch):
    launches = []
    def launch(home, lease, *, resume):
        launches.append(resume)
        attempt_id = 'a' * 32
        attempt = home / 'attempts' / attempt_id
        attempt.mkdir(exist_ok=True)
        worker._atomic(attempt / 'launch.json', {'started_epoch': time.time()})
        worker._atomic(home / 'status.json', {'state': 'prepared', 'attempt_id': attempt_id})
    monkeypatch.setattr(controller, '_launch', launch)
    job_id = submit(controller, root)
    return job_id, launches


@pytest.mark.oracle
def test_orphan_before_generation_resumes_without_manual_file_edits(jobs, tmp_path, monkeypatch):
    job_id, launches = prepared_job(jobs, source(tmp_path), monkeypatch)
    assert jobs.status(job_id)['state'] == 'orphaned'
    jobs.resume(job_id)
    assert launches == [None, None]


@pytest.mark.oracle
def test_missing_status_is_inspectable_and_abandonable(jobs, tmp_path, monkeypatch):
    monkeypatch.setattr(jobs, '_launch', lambda *args, **kwargs: None)
    root = source(tmp_path)
    job_id = submit(jobs, root)
    assert jobs.status(job_id)['state'] == 'orphaned'
    result = jobs.abandon(job_id, reason='operator retains incomplete launch after upgrade')
    assert result['state'] == 'abandoned'
    assert worker._read(jobs.home(job_id) / 'request.json')['source'] == str(root)
    assert submit(jobs, root) != job_id


@pytest.mark.oracle
def test_complete_resume_refused_and_database_replacement_allows_new_job(jobs, tmp_path, monkeypatch):
    root = source(tmp_path)
    job_id, _ = prepared_job(jobs, root, monkeypatch)
    worker._atomic(jobs.home(job_id) / 'status.json', {'state': 'complete', 'attempt_id': 'a' * 32})
    with pytest.raises(RuntimeError, match='complete'):
        jobs.resume(job_id)
    replacement = root / 'replacement.sqlite3'
    with sqlite3.connect(replacement) as db:
        db.execute('CREATE TABLE replacement(value)')
    os.replace(replacement, root / 'lattice.sqlite3')
    assert submit(jobs, root) != job_id


@pytest.mark.oracle
def test_incompatible_orphan_can_be_abandoned_and_successor_submitted(jobs, tmp_path, monkeypatch):
    root = source(tmp_path)
    job_id, _ = prepared_job(jobs, root, monkeypatch)
    monkeypatch.setattr(worker, '_code', lambda: {'changed-code': '0' * 64})
    with pytest.raises(OSError, match='binding changed'):
        jobs.resume(job_id)
    result = jobs.abandon(job_id, reason='new runtime; retain incompatible generation')
    assert result['state'] == 'abandoned'
    assert result['disposition']['request_sha256'] == worker._digest(jobs.home(job_id) / 'request.json')
    assert submit(jobs, root) != job_id


@pytest.mark.oracle
def test_poll_probe_cannot_kill_supervisor_startup(jobs, tmp_path, monkeypatch):
    original = jobs._launch
    probes = []
    def launch(home, lease, *, resume):
        probes.append(worker._lock(home / 'supervisor.lock'))
        original(home, lease, resume=resume)
    monkeypatch.setattr(jobs, '_launch', launch)
    job_id = submit(jobs, source(tmp_path))
    try:
        time.sleep(0.15)  # Deliberately longer than a status probe's critical section.
        assert worker._held(jobs.root / 'worker.lock')
    finally:
        os.close(probes.pop())
    assert settled(jobs, job_id)['state'] == 'complete'


@pytest.mark.oracle
def test_transient_worker_probe_and_typed_active_error(jobs):
    descriptor = worker._lock(jobs.root / 'worker.lock')
    def release():
        time.sleep(0.025)
        os.close(descriptor)
    import threading
    thread = threading.Thread(target=release)
    thread.start()
    acquired = worker._control_lock(jobs.root / 'worker.lock')
    thread.join()
    try:
        with pytest.raises(worker.BackupJobActive):
            worker._control_lock(jobs.root / 'worker.lock')
    finally:
        os.close(acquired)


@pytest.mark.oracle
def test_launch_failure_without_generation_can_retry(jobs, tmp_path, monkeypatch):
    root = source(tmp_path)
    def fail(*args, **kwargs):
        raise OSError('planted Popen launch failure')
    monkeypatch.setattr(worker.subprocess, 'Popen', fail)
    with pytest.raises(OSError, match='Popen launch'):
        submit(jobs, root)
    job_id = worker._read(jobs.root / 'active.json')['job_id']
    assert jobs.status(job_id)['state'] == 'orphaned'
    assert jobs.status(job_id)['generation'] is None
    assert 'not active' in jobs.cancel(job_id)['cancellation']
    monkeypatch.undo()
    jobs.resume(job_id)
    result = settled(jobs, job_id)
    assert result['state'] == 'complete' and result['generation'], result


@pytest.mark.oracle
def test_sigterm_is_interruption_and_resumes_exact_generation(jobs, tmp_path, monkeypatch):
    handles = []
    fault_supervisor(monkeypatch, 'checkpoint-stall', handles)
    job_id = submit(jobs, source(tmp_path))
    home = jobs.home(job_id)
    wait_for(lambda: (home / 'fault-reached').exists())
    generation = jobs.status(job_id)['generation']
    handles[0].terminate()
    handles[0].wait(timeout=5)
    result = jobs.status(job_id)
    assert result['state'] == 'interrupted' and result.get('failure', '').startswith('supervisor shutdown'), result
    terminal = worker._read(home / 'attempts' / result['attempt_id'] / 'terminal.json')
    assert terminal['state'] == 'interrupted'
    assert not oracle_child_alive(home)
    monkeypatch.undo()
    jobs.resume(job_id)
    completed = settled(jobs, job_id)
    assert completed['state'] == 'complete' and completed['generation'] == generation


@pytest.mark.oracle
def test_shared_generation_root_capacity_preserves_history(jobs, tmp_path, monkeypatch):
    root = source(tmp_path)
    first = submit(jobs, root)
    saved = settled(jobs, first)
    assert saved['state'] == 'complete', saved
    publication = Path(saved['publication']['path'])
    retained = {p.name: (p / 'snapshot.json').read_bytes() for p in publication.parent.iterdir()
                if (p / 'snapshot.json').is_file()}
    second = submit(jobs, root)
    completed = settled(jobs, second)
    assert completed['state'] == 'complete', completed
    assert Path(completed['publication']['path']).parent == publication.parent == jobs.root / 'generations'
    assert jobs.status(first)['generation'] == saved['generation']
    # The actual capture fallback consumer can resolve prior CAS in the shared root.
    from lattice.snapshot_capture import Capture
    payload = b'independently planted retained CAS for cross-job reuse'
    digest = hashlib.sha256(payload).hexdigest()
    blob = publication.parent / 'planted-independent-history' / 'blobs' / digest[:2] / digest
    blob.parent.mkdir(parents=True, exist_ok=True)
    blob.write_bytes(payload)
    consumer = object.__new__(Capture)
    consumer.backup = publication.parent
    consumer.check = lambda: None
    assert consumer.fallback(digest) == blob
    capacity = len(list(publication.parent.iterdir()))
    with pytest.raises(worker.SnapshotResourceRefusal, match='capacity'):
        jobs.submit(root, limits=worker.WorkerLimits(wall_seconds=10, max_generation_entries=capacity),
                    capture_limits=CaptureLimits(min_free_bytes=0), reason='capacity refusal')
    assert worker._read(jobs.root / 'active.json')['job_id'] == second
    protection = jobs.protection(max_age_seconds=3600)
    assert protection['status'] == 'refused' and 'capacity' in protection['latest_admission_refusal']['reason']
    for name, content in retained.items():
        assert (publication.parent / name / 'snapshot.json').read_bytes() == content
    assert blob.read_bytes() == payload


@pytest.mark.oracle
def test_source_replacement_prevents_last_good_promotion(jobs, tmp_path, monkeypatch):
    fault_supervisor(monkeypatch, 'source-replaced')
    root = source(tmp_path)
    job_id = submit(jobs, root)
    result = settled(jobs, job_id)
    assert result['state'] == 'complete', result
    assert result['publication_scope'].startswith('historical')
    assert Path(result['publication']['path']).is_dir()
    assert not (jobs.root / 'last-good.json').exists()
    assert jobs.protection(max_age_seconds=3600)['status'] == 'unprotected'
    monkeypatch.undo()
    successor = submit(jobs, root)
    assert settled(jobs, successor)['state'] == 'complete'


@pytest.mark.oracle
def test_capture_observation_failure_is_advisory(jobs, tmp_path, monkeypatch):
    fault_supervisor(monkeypatch, 'unreadable-capture-status')
    job_id = submit(jobs, source(tmp_path))
    result = settled(jobs, job_id)
    assert result['state'] == 'complete', result
    assert 'unreadable capture telemetry' in result['capture_observation_error']
    assert result['spool_accounting'].startswith('partial')


@pytest.mark.oracle
def test_known_rss_excess_distinct_from_missing_observation(jobs, tmp_path, monkeypatch):
    fault_supervisor(monkeypatch, 'known-rss-excess')
    job_id = submit(jobs, source(tmp_path), max_rss_bytes=1000)
    result = settled(jobs, job_id)
    assert result['state'] == 'refused' and result['failure'] == 'RSS budget exceeded'
    assert result['observations']['rss_bytes'] == 1001
    assert result['generation'] is None


@pytest.mark.oracle
def test_status_enospc_cannot_skip_child_cleanup(jobs, tmp_path, monkeypatch):
    handles = []
    fault_supervisor(monkeypatch, 'full-status-disk', handles)
    job_id = submit(jobs, source(tmp_path))
    handles[0].wait(timeout=6)
    wait_for(lambda: not worker._held(jobs.root / 'worker.lock'))
    assert not oracle_child_alive(jobs.home(job_id))
    result = jobs.status(job_id)
    assert result['state'] == 'orphaned', result
    assert jobs.abandon(job_id, reason='retain full-volume launch failure')['state'] == 'abandoned'


@pytest.mark.oracle
def test_metric_status_has_no_sync_but_transition_does(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(worker, 'sync_file', lambda fd: calls.append('file'))
    monkeypatch.setattr(worker, 'sync_directory', lambda path: calls.append('directory'))
    path = tmp_path / 'status.json'
    worker._atomic(path, {'observed': 1}, durable=False)
    assert worker._read(path) == {'observed': 1} and calls == []
    worker._atomic(path, {'state': 'interrupted'})
    assert calls == ['file', 'directory']


@pytest.mark.oracle
def test_raced_publication_abandon_and_reconcile_preserve_all_bytes(jobs, tmp_path, monkeypatch):
    handles = []
    fault_supervisor(monkeypatch, 'post-publication-stall', handles)
    root = source(tmp_path)
    job_id = submit(jobs, root)
    home = jobs.home(job_id)
    wait_for(lambda: (home / 'fault-reached').exists())
    handles[0].terminate()
    handles[0].wait(timeout=5)
    interrupted = jobs.status(job_id)
    assert interrupted['state'] == 'interrupted'
    candidate = worker._publication_candidate(home, Path(interrupted['generation']))
    assert candidate and Path(candidate).is_dir()
    manifest_bytes = (Path(candidate) / 'snapshot.json').read_bytes()
    assert not (jobs.root / 'last-good.json').exists()
    abandoned = jobs.abandon(job_id, reason='preserve raced publication for explicit verification')
    assert abandoned['disposition']['unreconciled_publication'] == candidate
    receipt = jobs.reconcile(job_id)
    assert receipt['promoted'] is True
    assert receipt['manifest_sha256'] == hashlib.sha256(manifest_bytes).hexdigest()
    good = (jobs.root / 'last-good.json').read_bytes()
    assert jobs.reconcile(job_id)['artifact_id'] == receipt['artifact_id']
    assert (jobs.root / 'last-good.json').read_bytes() == good
    assert jobs.status(job_id)['state'] == 'abandoned'
    assert len(list((home / 'attempts').iterdir())) == 1
    assert (Path(candidate) / 'snapshot.json').read_bytes() == manifest_bytes
    monkeypatch.undo()
    successor = submit(jobs, root)
    assert settled(jobs, successor)['state'] == 'complete'
    newer = (jobs.root / 'last-good.json').read_bytes()
    # Reconciliation of history cannot silently replace the newer boundary.
    old = jobs.reconcile(job_id)
    assert not old['promoted'] and (jobs.root / 'last-good.json').read_bytes() == newer


@pytest.mark.oracle
def test_missing_source_is_historical_and_last_good_scope_is_not_another_root(jobs, tmp_path, monkeypatch):
    root = source(tmp_path)
    job_id, _ = prepared_job(jobs, root, monkeypatch)
    request = worker._read(jobs.home(job_id) / 'request.json')
    prior = {'source': str(root), 'source_identity': request['source_identity'], 'sealed_epoch': time.time(),
             'verified_epoch': time.time(), 'manifest_sha256': 'a' * 64, 'path': '/synthetic/retained', 'job_id': job_id}
    worker._atomic(jobs.root / 'last-good.json', prior)
    retained = (jobs.root / 'last-good.json').read_bytes()
    os.rename(root, tmp_path / 'preserved-source')
    assert not worker._promote(jobs.root, request, prior)
    assert (jobs.root / 'last-good.json').read_bytes() == retained
    assert jobs.protection(max_age_seconds=3600)['status'] == 'unprotected'
    os.rename(tmp_path / 'preserved-source', root)
    worker._atomic(jobs.home(job_id) / 'status.json', {'state': 'complete', 'attempt_id': 'a' * 32})
    assert jobs.protection(max_age_seconds=3600)['status'] == 'protected'
    other = tmp_path / 'other'
    other.mkdir()
    with sqlite3.connect(other / 'lattice.sqlite3') as db: db.execute('CREATE TABLE different(value)')
    submit(jobs, other)
    assert jobs.protection(max_age_seconds=3600)['status'] == 'unprotected'


@pytest.mark.oracle
def test_corrupt_generation_control_can_be_abandoned_without_rewriting_it(jobs, tmp_path, monkeypatch):
    root = source(tmp_path)
    job_id, _ = prepared_job(jobs, root, monkeypatch)
    corrupt = jobs.home(job_id) / 'generation.json'
    corrupt.write_bytes(b'not a control document')
    result = jobs.abandon(job_id, reason='retain corrupt generation control; start successor')
    assert result['disposition']['unreconciled_observation_error']
    assert corrupt.read_bytes() == b'not a control document'
    successor = submit(jobs, root)
    assert successor != job_id
    assert corrupt.read_bytes() == b'not a control document'


@pytest.mark.oracle
def test_metrics_polls_are_unsynced_and_process_samples_have_separate_cadence(jobs, tmp_path, monkeypatch):
    # Instrument the actual supervisor in its child interpreter, rather than
    # asserting only that a helper accepts a durable=False argument.
    harness = SUPERVISOR_HARNESS.replace("w._supervise(Path(sys.argv[2]), sys.argv[3], int(sys.argv[4]))", r'''
original_atomic = w._atomic
original_observe = w._observe
counts = {'synced_status': 0, 'metric_status': 0, 'process_samples': 0}
def atomic(path, value, **kwargs):
    if path.name == 'status.json':
        counts['synced_status' if kwargs.get('durable', True) else 'metric_status'] += 1
        (Path(sys.argv[2]) / 'cost-counts.json').write_text(__import__('json').dumps(counts))
    return original_atomic(path, value, **kwargs)
def observe(*args):
    counts['process_samples'] += 1
    return original_observe(*args)
w._atomic, w._observe = atomic, observe
w._supervise(Path(sys.argv[2]), sys.argv[3], int(sys.argv[4]))
''')
    monkeypatch.setattr(sys.modules[__name__], 'SUPERVISOR_HARNESS', harness)
    fault_supervisor(monkeypatch, 'stall')
    job_id = submit(jobs, source(tmp_path), wall=3)
    result = settled(jobs, job_id, seconds=6)
    counts = json.loads((jobs.home(job_id) / 'cost-counts.json').read_text())
    assert result['state'] == 'refused' and 'wall-time' in result['failure']
    assert counts['metric_status'] >= 10 and counts['synced_status'] < counts['metric_status']
    assert counts['process_samples'] <= 3
    print('WORKER_POLL_COST_SAMPLE', json.dumps(counts, sort_keys=True))


@pytest.mark.oracle
def test_reconcile_other_source_preserves_selected_last_good(jobs, tmp_path):
    first_root = tmp_path / 'first'
    second_root = tmp_path / 'second'
    first_root.mkdir()
    second_root.mkdir()
    first = submit(jobs, source(first_root))
    assert settled(jobs, first)['state'] == 'complete'
    second = submit(jobs, source(second_root))
    assert settled(jobs, second)['state'] == 'complete'
    protected = (jobs.root / 'last-good.json').read_bytes()
    receipt = jobs.reconcile(first)
    assert receipt['promoted'] is False
    assert (jobs.root / 'last-good.json').read_bytes() == protected
    assert jobs.protection(max_age_seconds=3600)['status'] == 'protected'


def publication_fixture(jobs, root, monkeypatch, capture):
    job_id, _ = prepared_job(jobs, root, monkeypatch)
    request = worker._read(jobs.home(job_id) / 'request.json')
    publication = Path(request['generation_root']) / 'independent-publication'
    publication.mkdir()
    worker._atomic(publication / 'snapshot.json', {'independent fixture': True})
    manifest = {'capture': capture, 'database': {'sha256': 'b' * 64},
        'generated_object': {'artifact_id': 'artifact:00000000-0000-4000-8000-000000000001'},
        'generation_binding': {'source': str(root),
            'source_identity': [v for pair in request['source_identity'] for v in pair]}}
    receipt = worker._receipt(request, publication, manifest)
    worker._atomic(jobs.root / 'last-good.json', receipt)
    worker._atomic(jobs.home(job_id) / 'status.json', {'state': 'complete', 'attempt_id': 'a' * 32})
    return receipt


@pytest.mark.oracle
def test_legacy_receipt_age_is_unknown_in_any_timezone(jobs, tmp_path, monkeypatch):
    old_zone = os.environ.get('TZ')
    try:
        for zone in ('UTC', 'Asia/Kolkata'):
            monkeypatch.setenv('TZ', zone)
            time.tzset()
            # Each zone uses an independent control root and source.
            unit = tmp_path / zone.replace('/', '-')
            unit.mkdir()
            controller = worker.BackupWorker(unit / 'jobs')
            receipt = publication_fixture(controller, source(unit), monkeypatch,
                {'sealed_at': '20261026T000000'})
            assert receipt['sealed_epoch'] is None
            assert receipt['sealed_at_utc'] is None
            status = controller.protection(max_age_seconds=3600)
            assert status['status'] == 'time-unknown'
            assert status['recovery_boundary_age_seconds'] is None
            assert status['recovery_boundary_time_state'] == 'legacy-unknown'
    finally:
        if old_zone is None:
            os.environ.pop('TZ', None)
        else:
            os.environ['TZ'] = old_zone
        time.tzset()


@pytest.mark.oracle
@pytest.mark.parametrize('offset,state', [(-1, 'clock-before-seal'), (1, 'clock-before-verification')])
def test_backward_clock_cannot_make_protection_fresh(jobs, tmp_path, monkeypatch, offset, state):
    epoch = 1792980000.25
    from datetime import datetime, timezone
    utc = datetime.fromtimestamp(epoch, timezone.utc).strftime('%Y%m%dT%H%M%SZ+00')
    receipt = publication_fixture(jobs, source(tmp_path), monkeypatch,
        {'sealed_at': '20261026T000000', 'sealed_epoch': epoch,
         'sealed_at_utc': utc, 'sealed_clock_basis': 'independent seal observation'})
    assert receipt['sealed_at_utc'] == utc
    assert receipt['sealed_clock_basis'] == 'independent seal observation'
    monkeypatch.setattr(worker.time, 'time', lambda: epoch + offset)
    result = jobs.protection(max_age_seconds=3600)
    assert result['status'] == 'clock-uncertain'
    assert result['recovery_boundary_age_seconds'] is None
    assert result['recovery_boundary_time_state'] == state


@pytest.mark.oracle
def test_cooperative_cancel_records_typed_cause_and_retains_batches(jobs, tmp_path, monkeypatch):
    fault_supervisor(monkeypatch, 'cooperative-cancel')
    job_id = submit(jobs, source(tmp_path), grace=1.0)
    home = jobs.home(job_id)
    wait_for(lambda: (home / 'fault-reached').exists())
    saved = jobs.status(job_id)
    assert saved['latest_durable_checkpoint']
    jobs.cancel(job_id)
    result = settled(jobs, job_id)
    assert result['state'] == 'cancelled', result
    # A recorded cooperative cancellation may be followed by bounded TERM
    # cleanup before Python finishes unwinding. The typed cause below, rather
    # than interpreter exit timing, proves the cooperative path was reached.
    assert result['returncode'] in {1, -signal.SIGTERM}, result
    assert result['failure_type'] == 'SnapshotCancelled'
    failure = result['child_failure']
    assert failure['cancelled'] is True and failure['refused'] is False
    assert failure['resources']['cancelled'] > 0
    assert result['latest_durable_checkpoint'] == saved['latest_durable_checkpoint']
    generation = result['generation']
    monkeypatch.undo()
    jobs.resume(job_id)
    resumed = settled(jobs, job_id)
    assert resumed['state'] == 'complete' and resumed['generation'] == generation


@pytest.mark.oracle
def test_worker_nested_spool_refusal_preserves_publication_and_checkpoint(jobs, tmp_path, monkeypatch):
    root = source(tmp_path)
    previous = submit(jobs, root)
    assert settled(jobs, previous)['state'] == 'complete'
    good = (jobs.root / 'last-good.json').read_bytes()
    fault_supervisor(monkeypatch, 'nested-spool')
    job_id = submit(jobs, root, capture_limits=CaptureLimits(deadline_seconds=30, min_free_bytes=0,
        checkpoint_files=1, max_spool_bytes=3 * 1024 * 1024))
    result = settled(jobs, job_id)
    assert result['state'] == 'refused', result
    assert 'known/anonymous spool' in result['failure']
    assert result['child_failure']['resources']['opened_units'] >= 2
    assert result['child_failure']['resources']['refused'] > 0
    assert result['latest_durable_checkpoint'] and result['capture']['completed_files'] >= 1
    assert result['capture']['resources']['dropped_required'] == 0
    assert result['hard_total_job_cap'] is False
    assert result['spool_bytes_complete'] is False
    assert (jobs.root / 'last-good.json').read_bytes() == good
    generation = result['generation']
    monkeypatch.undo()
    jobs.resume(job_id)
    resumed = settled(jobs, job_id)
    assert resumed['state'] == 'complete' and resumed['generation'] == generation


@pytest.mark.oracle
def test_actual_worker_capture_resources_and_foreground_sqlite(jobs, tmp_path):
    import threading
    root = source(tmp_path, count=24)
    with sqlite3.connect(root / 'lattice.sqlite3') as db:
        db.execute('PRAGMA journal_mode=WAL')
    stop = threading.Event()
    commits, errors = [], []
    def foreground():
        try:
            with sqlite3.connect(root / 'lattice.sqlite3', timeout=1) as db:
                while not stop.is_set():
                    started = time.monotonic()
                    db.execute('INSERT INTO example VALUES(?)', ('foreground-' + str(len(commits)),))
                    db.commit()
                    assert db.execute('SELECT count(*) FROM example').fetchone()[0] > 0
                    commits.append(time.monotonic() - started)
                    stop.wait(0.02)
        except Exception as error:
            errors.append(repr(error))
    writer = threading.Thread(target=foreground)
    writer.start()
    try:
        job_id = submit(jobs, root, wall=20, max_sqlite_heap_bytes=16 * 1024 * 1024)
        result = settled(jobs, job_id)
    finally:
        stop.set()
        writer.join(timeout=5)
    assert not writer.is_alive() and not errors and len(commits) >= 2, (errors, commits)
    assert result['state'] == 'complete', result
    receipt = result['publication']
    manifest = worker._read(Path(receipt['path']) / 'snapshot.json')
    for key in ('sealed_epoch', 'sealed_at_utc', 'sealed_clock_basis'):
        assert receipt[key] == manifest['capture'][key]
    assert receipt['sealed_epoch'] < receipt['verified_epoch']
    assert receipt['generated_object']['schema']['version'] == 2
    request = worker._read(jobs.home(job_id) / 'request.json')
    assert request['generated_object']['schema']['version'] == 3
    controls = receipt['resource_controls']
    assert 0 < controls['sqlite_heap_limit_bytes'] <= 16 * 1024 * 1024
    metrics = receipt['resource_accounting']['capture_resources']
    assert metrics['opened_units'] >= 2 and metrics['dropped_required'] == 0
    assert metrics['hard_total_job_cap'] is False
    assert metrics['copy_allocation']['incremental_physical_bytes'] is None
    assert metrics['copy_allocation']['clone_files'] + metrics['copy_allocation']['fallback_files'] >= 24
    assert result['staging_bytes_complete'] is False
    print('WORKER_COMPOSITION_SAMPLE', json.dumps({'foreground_commits': len(commits),
        'max_commit_seconds': max(commits), 'commit_seconds': commits,
        'resource_controls': controls, 'resources': metrics}, sort_keys=True))


@pytest.mark.oracle
def test_reconciliation_cancellation_keeps_publication_and_good_pointer(jobs, tmp_path):
    job_id = submit(jobs, source(tmp_path))
    assert settled(jobs, job_id)['state'] == 'complete'
    good = (jobs.root / 'last-good.json').read_bytes()
    calls = []
    def cancelled():
        calls.append(1)
        return True
    with pytest.raises(worker.SnapshotCancelled):
        jobs.reconcile(job_id, cancel=cancelled)
    assert calls and (jobs.root / 'last-good.json').read_bytes() == good
    assert not worker._held(jobs.root / 'worker.lock')


@pytest.mark.oracle
def test_sqlite_heap_ceiling_applies_to_all_child_connections(tmp_path):
    script = r'''
import json, sqlite3
from lattice import backup_worker as w
result = w._sqlite_heap_budget(w.WorkerLimits(wall_seconds=10, max_rss_bytes=2*1024*1024))
first, second = sqlite3.connect(':memory:'), sqlite3.connect(':memory:')
assert first.execute('PRAGMA hard_heap_limit').fetchone()[0] == result['sqlite_heap_limit_bytes']
assert second.execute('PRAGMA hard_heap_limit').fetchone()[0] == result['sqlite_heap_limit_bytes']
try:
    second.execute('SELECT hex(zeroblob(4194304))').fetchone()
except MemoryError:
    result['rejected_allocation'] = 'MemoryError'
else:
    raise AssertionError('SQLite allocation exceeded the configured ceiling')
print(json.dumps(result, sort_keys=True))
'''
    outcome = subprocess.run([sys.executable, '-c', script], capture_output=True, text=True, timeout=10)
    (tmp_path / 'sqlite-heap-result.json').write_text(outcome.stdout)
    assert outcome.returncode == 0, outcome.stderr
    assert json.loads(outcome.stdout)['rejected_allocation'] == 'MemoryError'
    # The process-global setting must not affect the test/service interpreter.
    with sqlite3.connect(':memory:') as db:
        assert db.execute('PRAGMA hard_heap_limit').fetchone() == (0,)


@pytest.mark.oracle
@pytest.mark.parametrize('mutation', ['missing-utc', 'wrong-utc', 'boolean-epoch', 'nan-epoch'])
def test_publication_receipt_refuses_invalid_epoch_pair(jobs, tmp_path, monkeypatch, mutation):
    epoch = 1792980000.25
    from datetime import datetime, timezone
    capture = {'sealed_at': '20261026T000000', 'sealed_epoch': epoch,
        'sealed_at_utc': datetime.fromtimestamp(epoch, timezone.utc).strftime('%Y%m%dT%H%M%SZ+00')}
    if mutation == 'missing-utc':
        capture.pop('sealed_at_utc')
    elif mutation == 'wrong-utc':
        capture['sealed_at_utc'] = '20261026T000000Z+00'
    elif mutation == 'boolean-epoch':
        capture['sealed_epoch'] = True
    else:
        capture['sealed_epoch'] = float('nan')
    with pytest.raises(OSError, match='seal epoch/UTC'):
        publication_fixture(jobs, source(tmp_path), monkeypatch, capture)


@pytest.mark.oracle
def test_worker_heap_exhaustion_is_refusal_with_retained_batches(jobs, tmp_path, monkeypatch):
    fault_supervisor(monkeypatch, 'sqlite-heap-excess')
    job_id = submit(jobs, source(tmp_path), max_sqlite_heap_bytes=16 * 1024 * 1024)
    result = settled(jobs, job_id)
    assert result['state'] == 'refused' and result['failure_type'] == 'MemoryError', result
    assert result['child_failure']['refused'] is True
    assert result['child_failure']['cancelled'] is False
    assert result['resource_controls']['sqlite_heap_limit_bytes'] == 16 * 1024 * 1024
    assert result['latest_durable_checkpoint'] and result['capture']['completed_files'] >= 1
    assert not (jobs.root / 'last-good.json').exists()
    generation = result['generation']
    monkeypatch.undo()
    jobs.resume(job_id)
    completed = settled(jobs, job_id)
    assert completed['state'] == 'complete' and completed['generation'] == generation


@pytest.mark.oracle
def test_worker_fallback_copy_reports_allocation_without_clone_ownership(jobs, tmp_path, monkeypatch):
    fault_supervisor(monkeypatch, 'force-copy')
    root = source(tmp_path)
    job_id = submit(jobs, root, max_sqlite_heap_bytes=16 * 1024 * 1024)
    result = settled(jobs, job_id)
    assert result['state'] == 'complete', result
    receipt = result['publication']
    allocation = receipt['resource_accounting']['capture_resources']['copy_allocation']
    assert allocation['clone_files'] == 0 and allocation['fallback_files'] == 4
    assert allocation['fallback_logical_bytes'] == 4 * 2048
    copied = Path(receipt['path']) / 'model-runs'
    assert allocation['fallback_reported_blocks_bytes'] == sum(p.stat().st_blocks * 512 for p in copied.iterdir())
    for original in (root / 'model-runs').iterdir():
        assert (copied / original.name).read_bytes() == original.read_bytes()
    assert allocation['incremental_physical_bytes'] is None


@pytest.mark.oracle
def test_old_worker_interpreted_local_epoch_remains_unknown(jobs, tmp_path, monkeypatch):
    epoch = time.time() - 10
    from datetime import datetime, timezone
    receipt = publication_fixture(jobs, source(tmp_path), monkeypatch,
        {'sealed_at': '20261026T000000', 'sealed_epoch': epoch,
         'sealed_at_utc': datetime.fromtimestamp(epoch, timezone.utc).strftime('%Y%m%dT%H%M%SZ+00')})
    receipt['age_basis'] = 'legacy local wall time interpreted in current timezone; not qualified for alerts'
    worker._atomic(jobs.root / 'last-good.json', receipt)
    result = jobs.protection(max_age_seconds=3600)
    assert result['recovery_boundary_age_seconds'] is None and result['status'] == 'time-unknown'
