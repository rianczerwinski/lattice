"""Bounded actual-publication oracles; no installed/native qualification.

Reuse the retained small fixture rather than copying its qualification or
launching the 8200-member population. SQLite trace and independent connections
observe transactions, intent, charges and completion; wall time is diagnostic.
"""
from lattice.file_birth import lstat as allocation_lstat

from contextlib import closing
import json
import multiprocessing
import os
from pathlib import Path
import sqlite3
import time
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from lattice import allocation_members as implementation
from lattice import backup_allocation as ledger_module
from lattice import snapshot_capture as capture_module
from lattice.allocation_members import MemberAccounting, publication_group, settle_publication_group
from lattice.backup_allocation import AllocationLedger
from lattice.durability import sync_checkpoint
from lattice.snapshot_capture import Capture, CaptureLimits
from lattice.snapshot_index import DEFAULT_LIMITS, SnapshotResourceRefusal, JobResources
from test_backup_capture_members import prepared, observed_sample, read


def trace_counts(ledger):
    counts = dict(commit=0, begin=0, statements=0)
    def trace(sql):
        counts['statements'] += 1
        verb = sql.strip().split(None, 1)[0].lower()
        if verb in ('commit', 'begin'):
            counts[verb] += 1
    ledger.db.set_trace_callback(trace)
    return counts


def cost_gate(counts):
    assert counts['commit'] == 2, f"allocation commits: {counts}"
    assert counts['begin'] == 2, f"allocation begins: {counts}"
    assert counts['statements'] < 2000, f"allocation statements: {counts}"


def publish_group(ledger, capture, count=64):
    targets = [capture.staging/f'f{i:05d}' for i in range(count)]
    with publication_group(targets):
        for index, target in enumerate(targets):
            if index == 0:
                # One independent read proves all named intents are durable
                # before the first rename, not just queued in the writer DB.
                rows = read(ledger, 'SELECT paths,state FROM member_effects')
                assert len(rows) == count and all(state == 'active' for _, state in rows)
                covered = {path for paths, state in rows for path in json.loads(paths)}
                assert set(map(str, targets)) <= covered
                assert not any(target.exists() for target in targets)
            temporary = capture.work/'next'
            temporary.write_bytes(b'x')
            capture.publish_file(temporary, target, 1)
        sync_checkpoint(capture.staging, targets, {capture.staging})
        settle_publication_group()
    return targets


def test_64_actual_publications_use_two_transactions(prepared, record_property):
    ledger, members, q, scratch, capture = prepared
    baseline = ledger.baseline
    bases = read(ledger, 'SELECT domain,base FROM totals ORDER BY domain')
    counts = trace_counts(ledger)
    started = time.monotonic()
    try:
        targets = publish_group(ledger, capture)
    finally:
        ledger.db.set_trace_callback(None)
    record_property('publication_seconds_including_sync', time.monotonic()-started)
    record_property('allocation_sqlite_counts', json.dumps(counts, sort_keys=True))
    cost_gate(counts)
    assert read(ledger, 'SELECT token FROM member_effects') == []
    assert ledger.baseline == baseline
    assert read(ledger, 'SELECT domain,base FROM totals ORDER BY domain') == bases
    for target in targets:
        info = target.stat()
        rows = read(ledger, 'SELECT base,amount FROM files WHERE path=?', (str(target),))
        assert rows == [(0, max(info.st_size, info.st_blocks*512))]
    observed_sample(ledger, capture.staging)
    scratch.ready(capture.staging)
    assert scratch.db.execute('SELECT ready FROM roots WHERE path=?', (scratch.relative(capture.staging),)).fetchone() == (1,)


def test_cost_gate_rejects_actual_extra_per_member_commits(prepared):
    ledger, members, q, scratch, capture = prepared
    original = members.use
    def needless_commit(*args, **kwargs):
        original(*args, **kwargs)
        # Actual SQLite transactions, not fabricated counters. This control
        # preserves correct payloads but recreates per-member fsync overhead.
        ledger.db.execute('BEGIN IMMEDIATE')
        ledger.db.commit()
    counts = trace_counts(ledger)
    try:
        with patch.object(members, 'use', needless_commit):
            publish_group(ledger, capture)
    finally:
        ledger.db.set_trace_callback(None)
    assert counts['commit'] >= 66
    with pytest.raises(AssertionError, match='allocation commits:'):
        cost_gate(counts)


@pytest.mark.parametrize('count,byte_limit,time_step,settlements', [(64, 16*1024*1024, 0, 1), (4, 2, 0, 2), (4, 16*1024*1024, 1, 2)])
def test_actual_copy_cursor_wires_intent_sync_settlement_completion(prepared, tmp_path, count, byte_limit, time_step, settlements):
    ledger, members, q, scratch, _ = prepared
    source = tmp_path/'copy-source'
    source.mkdir()
    with closing(sqlite3.connect(source/'lattice.sqlite3')) as db:
        db.execute('CREATE TABLE planted(value TEXT)')
    for index in range(count):
        (source/f'f{index:05d}').write_bytes(b'x')
    home = scratch.control/'online-copy'
    home.mkdir()
    config = CaptureLimits(deadline_seconds=600, min_free_bytes=0,
        checkpoint_files=64, checkpoint_bytes=byte_limit)
    resources = JobResources(directory=home/'tmp', max_spool_bytes=config.max_spool_bytes,
        deadline=time.monotonic()+config.deadline_seconds)
    with resources.activate():
        capture = Capture(source, home, None, config, DEFAULT_LIMITS, 'fixture', 'revision', payload_scratch=scratch)
        assert capture.resources is resources
        assert resources.directory == capture.work/'spools'
        assert ledger.domain(resources.directory) == 'control'
        try:
            for index in range(count):
                name = f'f{index:05d}'
                capture.remember(name, 'file', source/name)
            capture.barrier()
            begun, finished, synced = [], [], []
            begin, finish, sync, publish = members.begin_many, members.finish_many, capture_module.sync_checkpoint, capture.publish_file
            def begin_group(scope, targets):
                targets = list(targets)
                result = begin(scope, targets)
                begun.append(len(result))
                assert len(read(ledger, 'SELECT token FROM member_effects WHERE scope=?', (str(capture.staging),))) == count
                return result
            def fs_sync(root, files, directories):
                files = list(files)
                assert read(ledger, 'SELECT 1 FROM member_effects LIMIT 1')
                with closing(sqlite3.connect((capture.work/'state.sqlite3').as_uri()+'?mode=ro', uri=True)) as db:
                    assert all(db.execute('SELECT completed_at FROM files WHERE path=?', (path.name,)).fetchone() == (None,) for path in files)
                sync(root, files, directories)
                synced.extend(map(str, files))
            def finish_group(effects):
                effects = list(effects)
                # Allocation settlement must be reached after the real FS barrier.
                paths = {path for token, revision in effects for (raw,) in read(ledger, 'SELECT paths FROM member_effects WHERE token=?', (token,)) for path in json.loads(raw)}
                assert {path for path in paths if Path(path).name.startswith('f')} <= set(synced)
                finish(effects)
                finished.append(len(effects))
            # Deterministic capture checkpoint clock; allocation's independent
            # six-second clock remains real. The third case reaches the time gate.
            now = [capture.started]
            def publication(*args, **kwargs):
                publish(*args, **kwargs)
                now[0] += time_step
            clock = SimpleNamespace(monotonic=lambda: now[0], process_time=time.process_time)
            with patch.object(members, 'begin_many', begin_group), patch.object(members, 'finish_many', finish_group), patch.object(capture_module, 'sync_checkpoint', fs_sync), patch.object(capture, 'publish_file', publication), patch.object(capture_module, 'time', clock):
                capture.copy_files()
            assert begun == [count]
            assert len(finished) == settlements and sum(finished) == count
            with closing(sqlite3.connect((capture.work/'state.sqlite3').as_uri()+'?mode=ro', uri=True)) as db:
                assert db.execute('SELECT count(*) FROM files WHERE completed_at IS NOT NULL').fetchone() == (count,)
            assert all((capture.staging/f'f{i:05d}').read_bytes() == b'x' for i in range(count))
            scratch.ready(capture.staging)
        finally:
            capture.db.close()
            if capture._status_paths is not None:
                resources.unregister(capture._status_paths)


def test_abrupt_exit_retains_exact_batch_then_requires_qualified_recovery(prepared):
    ledger, members, q, scratch, capture = prepared
    baseline = ledger.baseline
    before = read(ledger, 'SELECT domain,base FROM totals ORDER BY domain')
    targets = [capture.staging/f'crash{i}' for i in range(4)]
    def child():
        # A distinct SQLite connection and gate description; never operate the
        # inherited parent connection. The live lease is deliberately inherited.
        replacement = AllocationLedger(ledger.home, roots=ledger.roots, execution=ledger.execution,
            excluded=ledger.excluded, lease=ledger.lease, repository=ledger.repository,
            freshness=6, max_entries=256, max_sample_entries=8192)
        MemberAccounting(replacement, q)
        with replacement.activate(), publication_group(targets):
            for target in targets[:2]:
                temporary = capture.work/'crash-next'
                temporary.write_bytes(b'retained bytes')
                capture.publish_file(temporary, target, 14)
            os._exit(73)
    process = multiprocessing.get_context('fork').Process(target=child)
    process.start()
    try:
        process.join(20)
        assert process.exitcode == 73, 'child did not reach the intended durable-before-checkpoint boundary'
    finally:
        if process.is_alive():
            process.terminate()
            process.join(3)
    rows = read(ledger, 'SELECT token,paths,state FROM member_effects')
    assert len(rows) == 4 and all(state == 'active' for _, _, state in rows)
    assert all(any(str(target) in json.loads(paths) for _, paths, _ in rows) for target in targets)
    assert [target.exists() for target in targets] == [True, True, False, False]
    q.closed = False
    with pytest.raises(OSError, match='closure'):
        members.recover(rows[0][0])
    q.closed = True
    replacement = MemberAccounting(ledger, q)
    for token, paths, state in rows:
        replacement.recover(token)
    assert read(ledger, 'SELECT token FROM member_effects') == []
    assert ledger.baseline == baseline
    assert read(ledger, 'SELECT domain,base FROM totals ORDER BY domain') == before
    for target in targets[:2]:
        info = target.stat()
        assert read(ledger, 'SELECT base,amount FROM files WHERE path=?', (str(target),)) == [(0, max(info.st_size, info.st_blocks*512))]


def test_unplanned_and_stale_groups_cannot_publish_or_close_other_effects(prepared):
    ledger, members, q, scratch, capture = prepared
    root = capture.staging
    other, revision = members.begin(str(root), (root/'other',))
    (root/'other').write_bytes(b'independent')
    with pytest.raises(OSError, match='unplanned'):
        with publication_group([root/'planned']):
            temporary = capture.work/'next'
            temporary.write_bytes(b'x')
            capture.publish_file(temporary, root/'unplanned', 1)
    assert not (root/'unplanned').exists()
    assert read(ledger, 'SELECT state FROM member_effects WHERE token=?', (other,)) == [('active',)]
    with pytest.raises(OSError, match='stale'):
        members.finish_many([(other, revision-1)])
    assert read(ledger, 'SELECT state FROM member_effects WHERE token=?', (other,)) == [('active',)]
    q.available = False
    with pytest.raises(OSError, match='qualification'):
        members.begin_many(str(root), [(root/'forbidden',)])


def test_intent_commit_abort_prevents_effect_and_caught_writer_failure_stays_pending(prepared):
    ledger, members, q, scratch, capture = prepared
    target = capture.staging/'never-started'
    connection = ledger.db
    class AbortIntent:
        def __getattr__(self, name): return getattr(connection, name)
        def commit(self):
            connection.rollback()
            raise OSError('planted intent commit abort')
    ledger.db = AbortIntent()
    try:
        with pytest.raises(OSError, match='intent commit abort'):
            with publication_group([target]):
                pytest.fail('effect admitted before durable intent')
    finally:
        ledger.db = connection
    assert not target.exists()
    assert read(ledger, 'SELECT token FROM member_effects') == []
    with pytest.raises(OSError, match='failed capture group'):
        with publication_group([target]):
            try:
                with implementation.member_effect(target):
                    target.write_bytes(b'partial retained effect')
                    raise OSError('writer interrupted')
            except OSError:
                pass
    assert read(ledger, 'SELECT state FROM member_effects') == [('failed',)]
    with pytest.raises(OSError, match='failed capture effect'):
        ledger.sample()


@pytest.mark.parametrize('boundary', ['last-observation', 'commit'])
@pytest.mark.parametrize('refusal', ['freshness', 'resource'])
def test_six_second_settlement_result_is_refused(prepared, boundary, refusal):
    ledger, members, q, scratch, capture = prepared
    root, target = capture.staging, capture.staging/'slow'
    now, exhausted = [time.monotonic()], [False]
    original_check = ledger.check
    def delay():
        if refusal == 'freshness':
            now[0] += 6
        else:
            exhausted[0] = True
    def check():
        original_check()
        if exhausted[0]:
            raise SnapshotResourceRefusal('planted settlement resource refusal')
    original_observe, original_db = members._observe, ledger.db
    def observe(scope, path, **kwargs):
        original_observe(scope, path, **kwargs)
        if boundary == 'last-observation' and Path(path) == target:
            delay()
    class DelayedCommit:
        deleted = False
        def __getattr__(self, name): return getattr(original_db, name)
        def executemany(self, sql, args):
            result = original_db.executemany(sql, args)
            if sql.startswith('DELETE FROM member_effects'):
                self.deleted = True
            return result
        def commit(self):
            original_db.commit()
            if self.deleted and boundary == 'commit':
                delay()
                self.deleted = False
    clock = SimpleNamespace(monotonic=lambda: now[0])
    with patch.object(implementation, 'time', clock), patch.object(ledger_module, 'time', clock), patch.object(members, '_observe', observe), patch.object(ledger, 'check', check):
        ledger.db = DelayedCommit()
        try:
            with pytest.raises(SnapshotResourceRefusal, match='settlement stale|settlement resource refusal'):
                with publication_group([target]):
                    temporary = capture.work/'slow-next'
                    temporary.write_bytes(b'positive allocation')
                    capture.publish_file(temporary, target, 19)
                    sync_checkpoint(root, [target], {root})
                    settle_publication_group()
        finally:
            ledger.db = original_db
    assert read(ledger, 'SELECT base,amount FROM files WHERE path=?', (str(target),))[0][0] == 0
    assert read(ledger, 'SELECT base,amount FROM files WHERE path=?', (str(target),))[0][1] > 0
    if boundary == 'last-observation':
        assert read(ledger, 'SELECT state FROM member_effects') == [('failed',)]
    assert scratch.db.execute('SELECT ready FROM roots WHERE path=?', (scratch.relative(root),)).fetchone() == (0,)


@pytest.mark.parametrize('boundary', ['observation', 'commit'])
def test_settlement_abort_restores_drained_and_new_positive_measurements(prepared, boundary):
    ledger, members, q, scratch, capture = prepared
    prior, target = scratch.control/'queued-highwater', capture.staging/'aborted-highwater'
    prior.write_bytes(b'p'*32768)
    prior_info = allocation_lstat(prior)
    ledger.pending.append(('charge', prior, ledger.domain(prior), prior_info, False))
    connection, original_observe = ledger.db, members._observe
    def observe(scope, path, **kwargs):
        original_observe(scope, path, **kwargs)
        if boundary == 'observation' and Path(path) == target:
            connection.rollback()
            raise OSError('planted settlement observation abort')
    class AbortSettlement:
        deleted = False
        def __getattr__(self, name): return getattr(connection, name)
        def executemany(self, sql, args):
            result = connection.executemany(sql, args)
            if sql.startswith('DELETE FROM member_effects'):
                self.deleted = True
            return result
        def commit(self):
            if self.deleted and boundary == 'commit':
                self.deleted = False
                connection.rollback()
                raise OSError('planted settlement commit abort')
            connection.commit()
    ledger.db = AbortSettlement()
    try:
        with patch.object(members, '_observe', observe), pytest.raises(OSError, match='settlement (commit|observation) abort'):
            with publication_group([target]):
                temporary = capture.work/'aborted-next'
                temporary.write_bytes(b'x'*16384)
                capture.publish_file(temporary, target, 16384)
                sync_checkpoint(capture.staging, [target], {capture.staging})
                settle_publication_group()
    finally:
        ledger.db = connection
    target_info = allocation_lstat(target)
    assert read(ledger, 'SELECT state FROM member_effects') == [('failed',)]
    # Planted shrink after refusal cannot erase a measurement already drained
    # into the aborted transaction. The ordinary buffered-charge route owns it.
    prior.write_bytes(b'p')
    target.write_bytes(b'x')
    with pytest.raises(OSError, match='failed capture effect'):
        ledger.tick(force=True)
    for path, info in ((prior, prior_info), (target, target_info)):
        rows = read(ledger, 'SELECT amount FROM growth WHERE dev=? AND ino=? AND birth=?',
            (info.st_dev, info.st_ino, implementation.birth(info)))
        assert rows and rows[0][0] >= max(info.st_size, info.st_blocks*512)


def test_active_group_is_sampled_without_settling_or_scanning_siblings(prepared):
    ledger, members, q, scratch, capture = prepared
    targets = [capture.staging/f'live{i}' for i in range(4)]
    with publication_group(targets):
        for target in targets[:2]:
            temporary = capture.work/'live-next'
            temporary.write_bytes(b'live')
            capture.publish_file(temporary, target, 4)
        result, vm, visits = observed_sample(ledger, capture.staging)
        assert result['sampling_work']['by_stage']['capture-active-members'] == 8
        assert len(read(ledger, 'SELECT token FROM member_effects')) == 4
        with pytest.raises(OSError, match='overlaps unresolved'):
            scratch.ready(capture.staging)
        sync_checkpoint(capture.staging, targets[:2], {capture.staging})
        settle_publication_group()
        assert len(read(ledger, 'SELECT token FROM member_effects')) == 2
    assert read(ledger, 'SELECT token FROM member_effects') == []
    scratch.ready(capture.staging)
