"""One portable progress unit: synthetic roots only; no native/provider dispatch.

Independent readers use fresh SQLite connections and actual ownership locks.
Planted false-progress/owner rows check assertion sensitivity, not reliability.
"""
from lattice.file_birth import lstat as allocation_lstat

import copy
from dataclasses import asdict
import hashlib
import json
import multiprocessing
import os
from pathlib import Path
import sqlite3
import time
from types import SimpleNamespace

import pytest

from lattice import backup_allocation as allocation, backup_worker as worker
from lattice.repository_operation import operation
from lattice.snapshot_capture import CaptureLimits


@pytest.fixture(autouse=True)
def no_native_dispatch(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail('baseline progress attempted native/provider dispatch')
    monkeypatch.setattr(worker.subprocess, 'Popen', forbidden)
    monkeypatch.setattr(worker.subprocess, 'run', forbidden)
    monkeypatch.setattr(allocation, 'native_unlinked', forbidden)


def _reader(channel, root, job, database):
    """Fresh interpreter; neither cached checkpoint nor inherited lock owner."""
    try:
        status = worker.BackupWorker(Path(root)).status(job)
        with sqlite3.connect(Path(database).as_uri()+'?mode=ro', uri=True) as db:
            committed = json.loads(db.execute("SELECT v FROM state WHERE k='baseline-progress'").fetchone()[0])
            cursor = committed['cursor']
            stage = committed['stage']
            if stage == 'inventory':
                raw = db.execute('SELECT offset,skipped,scanned FROM dirs WHERE path=?', (cursor['path'],)).fetchone()
            elif stage == 'hash':
                raw = db.execute("SELECT v FROM state WHERE k='hash_cursor'").fetchone()
            elif stage == 'sealed':
                raw = db.execute("SELECT v FROM state WHERE k='phase'").fetchone()
            else:
                # The external reader checks the finite synthetic fence prefix.
                rows = db.execute('SELECT path,dev,ino,mtime,ctime FROM dirs WHERE path<=?', (cursor['path'],)).fetchall()
                raw = all(allocation.signature(Path(row[0]).stat()) == tuple(row[1:])
                          for row in rows if not Path(row[0]).is_relative_to(Path(root)/job))
        channel.send(('ok', status, committed, raw))
    except BaseException as error:
        channel.send(('error', type(error).__name__, str(error)))
    finally:
        channel.close()


def external_read(root, job, database):
    context = multiprocessing.get_context('spawn')
    parent, child = context.Pipe(duplex=False)
    process = context.Process(target=_reader, args=(child, str(root), job, str(database)))
    process.start()
    child.close()
    try:
        assert parent.poll(10), 'external status reader timed out'
        result = parent.recv()
        assert result[0] == 'ok', result
        return result[1:]
    finally:
        parent.close()
        process.join(3)
        if process.is_alive():
            process.terminate()
            process.join(3)
        assert process.exitcode == 0


def assert_committed(public, committed):
    assert public['sequence'] <= committed['sequence'], 'public progress ahead of commit'
    if public['sequence'] == committed['sequence']:
        for key in ('execution', 'stage', 'cursor', 'checkpoint_at', 'work_since_tracking'):
            assert public[key] == committed[key], key
    assert public['allocation_sample_complete'] is False
    assert public['total_entries'] is public['remaining_entries'] is public['eta_seconds'] is None


def assert_owner(status, active):
    row = status['baseline_progress']
    assert row['owner_active'] is active
    assert row['stale'] is (not active)
    if not active:
        assert status['state'] == 'orphaned'


def test_external_checkpoint_cursor_status_charges_and_owner_loss(tmp_path):
    root = tmp_path.resolve()
    repository, control, jobs = root/'repository', root/'control', root/'jobs'
    repository.mkdir(); control.mkdir(); jobs.mkdir()
    job = 'a'*32
    home = jobs/job
    home.mkdir()
    (repository/'retained').write_bytes(b'independent retained bytes')
    before = hashlib.sha256((repository/'retained').read_bytes()).hexdigest()
    worker._atomic(home/'request.json', {'limits': {}, 'backend': {}})
    worker._atomic(home/'generation.json', {'path': None})
    worker_fd = worker._lock(jobs/'worker.lock')
    supervisor_fd = worker._lock(home/'supervisor.lock')
    state = {'state': 'active', 'phase': 'allocation-baseline', 'attempt_id': 'attempt-a'}
    filesystem_measured = time.monotonic()
    publisher = worker._BaselineProgress(home, state, time.monotonic(),
        lambda: ({'free_bytes': 123456, 'wal_bytes': 0, 'errors': {}}, filesystem_measured))
    checkpoints, elapsed, stages = [], [], set()
    try:
        with operation(repository) as lease:
            ledger = allocation.AllocationLedger(control/'ledger', roots={repository: 'native-repository',
                control: 'control', home: 'control'}, excluded=(control/'ledger',),
                volatile_roots=(home,), execution='capture-'+job, lease=lease, repository=repository, max_entries=2)
            try:
                ledger.startup_check()
                def publish(checkpoint):
                    assert not ledger.db.in_transaction and ledger._depth == 0
                    publisher(checkpoint, ledger.note_startup_output)
                    metadata = list(ledger._startup_outputs)
                    ledger.charge_startup_outputs()
                    for _, info in metadata:
                        # Planted metadata oracle includes the renamed temporary.
                        charged = ledger.db.execute('SELECT amount FROM growth WHERE dev=? AND ino=? AND birth=?',
                            (info.st_dev, info.st_ino, allocation.birth(info))).fetchone()
                        assert charged[0] >= max(info.st_size, info.st_blocks*512)
                    status, committed, raw = external_read(jobs, job, ledger.home/'ledger.sqlite3')
                    public = status['baseline_progress']
                    assert_committed(public, committed)
                    assert_owner(status, True)
                    assert committed['sequence'] == checkpoint['sequence']
                    if committed['stage'] == 'inventory':
                        assert tuple(raw) == (checkpoint['cursor']['offset'], checkpoint['cursor']['skipped'],
                                              int(checkpoint['cursor']['directory_complete']))
                    elif committed['stage'] == 'hash':
                        assert raw[0] == checkpoint['cursor']['path']
                    elif committed['stage'] == 'sealed':
                        assert raw == ('sealed',)
                    else:
                        assert raw is True
                    assert public['filesystem']['free_bytes'] == 123456
                    assert public['filesystem']['age_seconds'] >= 0
                    assert public['process_resources']['rss_bytes'] is None
                    elapsed.append(status['elapsed_seconds'])
                    checkpoints.append(committed)
                    stages.add(public['stage'])
                for _ in range(100):
                    if ledger.inventory_step(progress=publish):
                        break
                else:
                    pytest.fail('finite baseline did not seal')
                assert stages == {'inventory', 'hash', 'fence', 'sealed'}
                assert elapsed == sorted(elapsed)
                assert ledger.last is None  # Baseline progress is never a sample.
                assert hashlib.sha256((repository/'retained').read_bytes()).hexdigest() == before
                assert len({row['sequence'] for row in checkpoints}) == len(checkpoints)
                status, _, _ = external_read(jobs, job, ledger.home/'ledger.sqlite3')
                bad = copy.deepcopy(status['baseline_progress'])
                bad['sequence'] = checkpoints[-1]['sequence']+1
                with pytest.raises(AssertionError, match='ahead of commit'):
                    assert_committed(bad, checkpoints[-1])
                bad = copy.deepcopy(status['baseline_progress'])
                bad['cursor'] = {'baseline': 'uncommitted'}
                with pytest.raises(AssertionError, match='cursor'):
                    assert_committed(bad, checkpoints[-1])
                os.close(supervisor_fd); supervisor_fd = None
                os.close(worker_fd); worker_fd = None
                stale, _, _ = external_read(jobs, job, ledger.home/'ledger.sqlite3')
                assert_owner(stale, False)
                assert stale['baseline_progress']['sequence'] == checkpoints[-1]['sequence']
                false_healthy = copy.deepcopy(stale)
                false_healthy['baseline_progress'].update(owner_active=True, stale=False)
                with pytest.raises(AssertionError):
                    assert_owner(false_healthy, False)
            finally:
                ledger.close()
    finally:
        if supervisor_fd is not None: os.close(supervisor_fd)
        if worker_fd is not None: os.close(worker_fd)


def test_throttle_keeps_stage_changes_and_failures_visible(tmp_path, monkeypatch):
    now = [100.0]
    monkeypatch.setattr(worker, 'time', SimpleNamespace(monotonic=lambda: now[0], time=lambda: 1000+now[0]))
    state = {'state': 'active', 'phase': 'allocation-baseline', 'attempt_id': 'a'}
    publish = worker._BaselineProgress(tmp_path, state, 90.0, lambda: (None, None))
    row = {'stage': 'inventory', 'sequence': 1}
    publish(row, lambda path: None)
    now[0] += .1
    publish(dict(row, sequence=2), lambda path: None)
    assert worker._read(tmp_path/'status.json')['baseline_progress']['sequence'] == 1
    now[0] += .5
    publish(dict(row, sequence=3), lambda path: None)
    assert worker._read(tmp_path/'status.json')['baseline_progress']['sequence'] == 3
    now[0] += .01
    publish(dict(row, stage='hash', sequence=4), lambda path: None)
    assert worker._read(tmp_path/'status.json')['baseline_progress']['sequence'] == 4
    def fail(*args, **kwargs):
        raise OSError('planted status publication failure')
    monkeypatch.setattr(worker, '_atomic', fail)
    with pytest.raises(OSError, match='publication failure'):
        publish(dict(row, stage='fence', sequence=5), lambda path: None)
    assert publish.last_stage == 'hash'


def test_legacy_partial_preserves_credit_and_restarts_fences(tmp_path):
    repository, control = tmp_path.resolve()/'repository', tmp_path.resolve()/'control'
    repository.mkdir(); control.mkdir()
    (repository/'retained').write_bytes(b'planted old credit')
    with operation(repository) as lease:
        def open_ledger():
            return allocation.AllocationLedger(control/'ledger', roots={repository: 'native-repository'},
                execution='legacy', lease=lease, repository=repository)
        ledger = open_ledger()
        row = ledger.db.execute('SELECT path,domain,dev,ino,mtime,ctime,offset,skipped FROM dirs LIMIT 1').fetchone()
        ledger._page(row, baseline=True, deadline=time.monotonic()+2)
        ledger.db.commit()  # Legacy partial: completed inventory, no counters.
        credit = ledger.db.execute('SELECT path,dev,ino,birth,base FROM files ORDER BY path').fetchall()
        ledger.close()
        ledger = open_ledger()
        class Paused(Exception): pass
        def pause(checkpoint):
            assert checkpoint['total_entries'] is None
            assert 'inventory_entry_visits' not in checkpoint['work_since_tracking']
            if checkpoint['stage'] == 'fence':
                raise Paused
        try:
            with pytest.raises(Paused):
                for _ in range(20):
                    ledger.inventory_step(progress=pause)
            assert ledger.get('phase') != 'sealed'
            assert ledger.db.execute('SELECT path,dev,ino,birth,base FROM files ORDER BY path').fetchall() == credit
        finally:
            ledger.close()
        (repository/'after-owner-loss').mkdir()
        resumed = open_ledger()
        try:
            with pytest.raises(OSError, match='fence changed'):
                for _ in range(20):
                    resumed.inventory_step()
            assert resumed.get('phase') != 'sealed'
            assert resumed.db.execute('SELECT path,dev,ino,birth,base FROM files ORDER BY path').fetchall() == credit
        finally:
            resumed.close()


def test_supervisor_startup_publication_failure_never_launches_payload(tmp_path, monkeypatch):
    root = tmp_path.resolve()
    source, repository, control, home = (root/name for name in ('source', 'repository', 'control', 'job'))
    for path in (source, repository, control, home): path.mkdir()
    (source/'lattice.sqlite3').write_bytes(b'synthetic source never opened')
    before = hashlib.sha256((source/'lattice.sqlite3').read_bytes()).hexdigest()
    attempt = home/'attempts'/'attempt-a'
    attempt.mkdir(parents=True)
    (home/'tmp').mkdir()
    repository_fd = os.open(repository, os.O_RDONLY|os.O_DIRECTORY)
    worker._atomic(attempt/'launch.json', {'operation_fd': repository_fd})
    worker._atomic(home/'request.json', {'job_id': 'b'*32, 'source': str(source),
        'backend': {'kind': 'restic-online-v1', 'repository': str(repository), 'control': str(control)},
        'limits': asdict(worker.WorkerLimits(wall_seconds=30)),
        'capture_limits': asdict(CaptureLimits(min_free_bytes=0))})
    monkeypatch.setattr(worker, '_check_binding', lambda request: None)
    monkeypatch.setattr(worker, '_generation', lambda home: None)
    monkeypatch.setattr(worker.signal, 'signal', lambda *args: None)
    original = worker._atomic
    reached = []
    failed_output = []
    def fail_once(path, value, **kwargs):
        if kwargs.get('startup_output') is not None and not reached:
            reached.append(True)
            def fail_after_temporary(temporary):
                kwargs['startup_output'](temporary)
                failed_output.append(allocation_lstat(temporary))
                raise OSError('planted baseline status failure')
            return original(path, value, **dict(kwargs, startup_output=fail_after_temporary))
        return original(path, value, **kwargs)
    monkeypatch.setattr(worker, '_atomic', fail_once)
    # _supervise takes and closes these exact fixture-owned descriptions.
    worker._supervise(home, 'attempt-a', worker._lock(root/'worker.lock'), (repository_fd,))
    assert reached == [True]
    terminal = worker._read(attempt/'terminal.json')
    assert terminal['state'] == 'failed'
    assert 'planted baseline status failure' in terminal['failure']
    assert 'child_pid' not in terminal
    assert not worker._held(home/'supervisor.lock')
    assert hashlib.sha256((source/'lattice.sqlite3').read_bytes()).hexdigest() == before
    database = control/('allocation-capture-'+'b'*32)/'ledger.sqlite3'
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT v FROM state WHERE k='writers_active'").fetchone() is None
        info = failed_output[0]
        charge = db.execute('SELECT amount FROM growth WHERE dev=? AND ino=? AND birth=?',
            (info.st_dev, info.st_ino, allocation.birth(info))).fetchone()
        assert charge[0] >= max(info.st_size, info.st_blocks*512)
