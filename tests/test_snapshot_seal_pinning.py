"""Real SQLite interleavings for the scheduled-seal starvation regression."""
from contextlib import closing
from dataclasses import replace
import json
from queue import Queue
import sqlite3
import threading
import time

import pytest

from lattice import snapshot
from lattice import snapshot_capture as online
from lattice.snapshot_index import SnapshotResourceRefusal
from test_snapshot_online import source


@pytest.mark.concurrency
@pytest.mark.oracle
def test_wal_seal_completes_at_original_boundary_under_repeated_commits(tmp_path, monkeypatch):
    root = source(tmp_path)
    path = root / 'lattice.sqlite3'
    with closing(sqlite3.connect(path)) as keeper:
        assert keeper.execute('PRAGMA journal_mode=WAL').fetchone() == ('wal',)
        keeper.execute('CREATE TABLE padding(data BLOB)')
        keeper.execute('INSERT INTO padding VALUES(zeroblob(262144))')
        keeper.commit()
        requests, replies = Queue(), Queue()
        errors = []

        def writer():
            try:
                with closing(sqlite3.connect(path, timeout=0.2)) as db:
                    while requests.get() is not None:
                        db.execute('UPDATE fixture SET n=n+1')
                        db.commit()
                        replies.put(db.execute('SELECT n FROM fixture').fetchone()[0])
            except Exception as error:
                errors.append(repr(error))
                replies.put(error)

        thread = threading.Thread(target=writer, daemon=True)
        thread.start()
        original_check = online.Capture.check
        real_time = time.time
        start = real_time()
        progress = []
        commits = []
        first_step = None

        def observe(capture, **kwargs):
            nonlocal first_step
            step = capture.db_progress
            if step and step['status'] == sqlite3.SQLITE_OK and step['remaining_pages'] > 0:
                if not progress or step['callbacks'] != progress[-1]['callbacks']:
                    if progress:
                        assert step['remaining_pages'] < progress[-1]['remaining_pages'], 'backup restarted or made no forward progress'
                    progress.append(dict(step))
                    if first_step is None:
                        first_step = real_time()
                        monkeypatch.setattr(online.time, 'time', lambda: start + 3600)
                    requests.put('commit')
                    reply = replies.get(timeout=3)
                    assert not isinstance(reply, Exception), errors
                    commits.append(reply)
            return original_check(capture, **kwargs)

        monkeypatch.setattr(online.Capture, 'check', observe)
        try:
            final = snapshot.create_online_snapshot(root, reason='pin-regression',
                limits=online.CaptureLimits(pages=8, max_restarts=2, deadline_seconds=15))
        finally:
            requests.put(None)
            thread.join(3)
        assert not thread.is_alive() and not errors
        assert len(commits) >= 4
        assert all(step['restarts'] == 0 for step in progress)
        with closing(sqlite3.connect(final / 'lattice.sqlite3')) as sealed:
            assert sealed.execute('SELECT n FROM fixture').fetchone() == (0,)
            assert sealed.execute('PRAGMA integrity_check').fetchone() == ('ok',)
        assert keeper.execute('SELECT n FROM fixture').fetchone() == (len(commits),)
        boundary = json.loads((final / 'snapshot.json').read_bytes())['capture']
        assert start <= boundary['sealed_epoch'] <= first_step
        assert 'read snapshot' in boundary['sealed_clock_basis']
        # A leaked read transaction would prevent full WAL truncation here.
        assert keeper.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone() == (0, 0, 0)
        snapshot.verify_snapshot(final, materialize_inventory=False)
        print(json.dumps({'commits_during_copy':len(commits), 'first_step_epoch':first_step,
            'boundary_epoch':boundary['sealed_epoch'], 'progress':progress}, sort_keys=True))


@pytest.mark.oracle
@pytest.mark.parametrize('fault', ['deadline', 'wal', 'cancel'])
def test_pinned_seal_refusal_releases_reader(tmp_path, monkeypatch, fault):
    root = source(tmp_path)
    with closing(sqlite3.connect(root / 'lattice.sqlite3', timeout=0.2)) as keeper:
        keeper.execute('PRAGMA journal_mode=WAL')
        keeper.execute('CREATE TABLE padding(data BLOB)')
        keeper.execute('INSERT INTO padding VALUES(zeroblob(65536))')
        keeper.commit()
        original_check = online.Capture.check
        reached = []

        def refuse(capture, **kwargs):
            if capture.db_progress and not reached:
                reached.append(dict(capture.db_progress))
                keeper.execute('UPDATE fixture SET n=1')
                keeper.commit()
                if fault == 'deadline':
                    capture.deadline = time.monotonic() - 1
                elif fault == 'wal':
                    capture.config = replace(capture.config, max_wal_bytes=1)
                else:
                    raise InterruptedError('planted capture cancellation')
            return original_check(capture, **kwargs)

        monkeypatch.setattr(online.Capture, 'check', refuse)
        error = InterruptedError if fault == 'cancel' else SnapshotResourceRefusal
        with pytest.raises(error, match={'deadline':'deadline','wal':'WAL','cancel':'cancellation'}[fault]):
            snapshot.create_online_snapshot(root, reason='pin-refusal', limits=online.CaptureLimits(pages=1))
        assert reached and reached[0]['remaining_pages'] > 0
        assert keeper.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone() == (0, 0, 0)
        work = next((root / 'backups').glob('*.work'))
        with closing(sqlite3.connect(work / 'state.sqlite3')) as state:
            assert state.execute("SELECT value FROM meta WHERE key='sealed'").fetchone() is None


@pytest.mark.concurrency
@pytest.mark.oracle
def test_rollback_journal_keeps_incremental_writer_access_and_completion_age(tmp_path, monkeypatch):
    root = source(tmp_path)
    with closing(sqlite3.connect(root / 'lattice.sqlite3', timeout=0.2)) as writer:
        assert writer.execute('PRAGMA journal_mode').fetchone() == ('delete',)
        writer.execute('CREATE TABLE padding(data BLOB)')
        writer.execute('INSERT INTO padding VALUES(zeroblob(65536))')
        writer.commit()
        original_check = online.Capture.check
        later = time.time() + 3600
        committed = []

        def commit_between_steps(capture, **kwargs):
            if capture.db_progress and not committed:
                assert capture.db_progress['remaining_pages'] > 0
                writer.execute('UPDATE fixture SET n=1')
                writer.commit()
                committed.append(True)
                monkeypatch.setattr(online.time, 'time', lambda: later)
            return original_check(capture, **kwargs)

        monkeypatch.setattr(online.Capture, 'check', commit_between_steps)
        final = snapshot.create_online_snapshot(root, reason='rollback-compatibility',
            limits=online.CaptureLimits(pages=1))
        assert committed
        with closing(sqlite3.connect(final / 'lattice.sqlite3')) as sealed:
            assert sealed.execute('SELECT n FROM fixture').fetchone() == (1,)
        boundary = json.loads((final / 'snapshot.json').read_bytes())['capture']
        assert boundary['sealed_epoch'] == later
        assert 'Backup API completion' in boundary['sealed_clock_basis']
