"""Small transaction/work oracles; no native backup or provider dispatch.

The fixed population is 64 empty directories and 11 files in a paged directory.
Fresh read-only SQLite connections observe durable state, not ledger caches.
"""
from lattice.file_birth import lstat as allocation_lstat

import copy
import hashlib
import json
import multiprocessing
import os
from pathlib import Path
import sqlite3
from types import SimpleNamespace

import pytest

from lattice import backup_allocation as allocation
from lattice.repository_operation import operation


@pytest.fixture(autouse=True)
def no_native_dispatch(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail('inventory batching attempted native/provider dispatch')
    monkeypatch.setattr(allocation.subprocess, 'Popen', forbidden)
    monkeypatch.setattr(allocation.subprocess, 'run', forbidden)
    monkeypatch.setattr(allocation, 'native_unlinked', forbidden)


def population(root):
    repository = root / 'repository'
    repository.mkdir()
    retained = repository / 'retained'
    retained.write_bytes(b'b' * 4096)
    for number in range(64):
        (repository / ('empty-%02d' % number)).mkdir()
    partial = repository / 'partial'
    partial.mkdir()
    for number in range(11):
        (partial / ('member-%02d' % number)).write_bytes(b'x')
    expected = {str(repository), str(retained), str(partial)}
    expected.update(str(repository / ('empty-%02d' % number)) for number in range(64))
    expected.update(str(partial / ('member-%02d' % number)) for number in range(11))
    return repository, retained, expected


def open_ledger(root, repository, lease, **kwargs):
    return allocation.AllocationLedger(root / 'ledger',
        roots={repository: 'native-repository'}, execution='batching-fixture',
        lease=lease, repository=repository, max_entries=7, **kwargs)


def read_committed(home):
    with sqlite3.connect((home / 'ledger.sqlite3').as_uri() + '?mode=ro', uri=True) as db:
        state = dict(db.execute('SELECT k,v FROM state'))
        return {
            'state': state,
            'progress': json.loads(state['baseline-progress']) if 'baseline-progress' in state else None,
            'files': db.execute('SELECT path,dev,ino,birth,base FROM files ORDER BY path').fetchall(),
            'dirs': db.execute('SELECT path,offset,skipped,scanned FROM dirs ORDER BY path').fetchall(),
            'growth': db.execute('SELECT domain,dev,ino,birth,amount FROM growth ORDER BY dev,ino,birth').fetchall(),
            'totals': db.execute('SELECT domain,base,growth FROM totals ORDER BY domain').fetchall(),
        }


def assert_publication(public, saved):
    committed = saved['progress']
    for key in committed:
        assert public[key] == committed[key], 'publication mismatch: ' + key
    if public['stage'] == 'inventory':
        cursor = public['cursor']
        actual = next(row[1:] for row in saved['dirs'] if row[0] == cursor['path'])
        assert actual == (cursor['offset'], cursor['skipped'], int(cursor['directory_complete']))
    assert public['allocation_sample_complete'] is False
    assert public['total_entries'] is public['remaining_entries'] is public['eta_seconds'] is None


def assert_amortized(commits, pages):
    assert pages > 64, 'fixture did not reach multiple directory pages'
    assert commits == 1, 'inventory batch did not amortize SQL commits'


def measure_batch(ledger, monkeypatch, *, per_directory_commit=False):
    sql, page_rows, visits, calls = [], [], [], {'scandir': 0, 'fstat': 0, 'lseek': 0}
    page = ledger._page
    def measured(row, **kwargs):
        page_rows.append(row[0])
        visitor = kwargs['visit']
        def visit():
            visits.append(row[0])
            visitor()
        result = page(row, **dict(kwargs, visit=visit))
        if per_directory_commit:
            ledger.db.commit()
        return result
    monkeypatch.setattr(ledger, '_page', measured)
    for name in calls:
        original = getattr(allocation.os, name)
        def counted(*args, _original=original, _name=name, **kwargs):
            calls[_name] += 1
            return _original(*args, **kwargs)
        monkeypatch.setattr(allocation.os, name, counted)
    monkeypatch.setattr(allocation, 'time', SimpleNamespace(monotonic=lambda: 100.0))
    ledger.db.set_trace_callback(sql.append)
    done, checkpoint = ledger._inventory_checkpoint(100.25)
    ledger.db.set_trace_callback(None)
    commits = sum(statement.strip().upper() == 'COMMIT' for statement in sql)
    return done, checkpoint, {
        'commits': commits, 'pages': len(page_rows), 'entry_visits': len(visits),
        'sql_statements': len(sql), 'filesystem_calls': calls, 'page_paths': page_rows,
    }


def test_inventory_amortizes_commits_and_publishes_only_sqlite_state(tmp_path, monkeypatch):
    repository, retained, expected = population(tmp_path)
    with operation(repository) as lease:
        ledger = open_ledger(tmp_path, repository, lease)
        try:
            done, checkpoint, measured = measure_batch(ledger, monkeypatch)
            assert done is False and checkpoint['stage'] == 'inventory'
            assert_amortized(measured['commits'], measured['pages'])
            assert measured['pages'] <= 256
            assert measured['entry_visits'] < 2048
            assert measured['sql_statements'] < 5000
            assert measured['filesystem_calls']['scandir'] == measured['pages']
            assert measured['pages'] * 2 <= measured['filesystem_calls']['fstat'] <= measured['pages'] * 4 + 2
            counts = checkpoint['work_since_tracking']
            assert counts['inventory_pages'] == measured['pages']
            assert counts['inventory_entry_visits'] == measured['entry_visits']
            saved = read_committed(ledger.home)
            assert_publication(checkpoint, saved)
            assert {row[0] for row in saved['files']} == expected
            assert len(saved['dirs']) == 66 and all(row[3] for row in saved['dirs'])
            assert measured['page_paths'].count(str(repository / 'partial')) >= 2
            assert not ledger.db.in_transaction and ledger._depth == 0
            (tmp_path / 'work-counts.json').write_text(json.dumps(measured, indent=2) + '\n')
            # Exercise the public callback boundary separately from the direct
            # batch counter: it must run unlocked, after durable publication.
            class Published(Exception):
                pass
            def publish(public):
                assert ledger._depth == 0 and not ledger.db.in_transaction
                assert_publication(public, read_committed(ledger.home))
                raise Published
            with pytest.raises(Published):
                ledger.inventory_step(progress=publish)
        finally:
            ledger.close()


def test_oracle_rejects_per_directory_commit_mutation(tmp_path, monkeypatch):
    repository, _, _ = population(tmp_path)
    with operation(repository) as lease:
        ledger = open_ledger(tmp_path, repository, lease)
        try:
            _, _, measured = measure_batch(ledger, monkeypatch, per_directory_commit=True)
            assert measured['commits'] >= 64, 'per-page mutation was not reached'
            with pytest.raises(AssertionError, match='did not amortize SQL commits'):
                assert_amortized(measured['commits'], measured['pages'])
            (tmp_path / 'mutant-work-counts.json').write_text(json.dumps(measured, indent=2) + '\n')
        finally:
            ledger.close()


def test_oracle_rejects_false_public_cursor_mutation(tmp_path, monkeypatch):
    repository, _, _ = population(tmp_path)
    with operation(repository) as lease:
        ledger = open_ledger(tmp_path, repository, lease)
        try:
            monkeypatch.setattr(allocation, 'time', SimpleNamespace(monotonic=lambda: 100.0))
            checkpoint = ledger._baseline_checkpoint
            reached = []
            def false_progress(*args, **kwargs):
                public = copy.deepcopy(checkpoint(*args, **kwargs))
                public['cursor']['path'] = str(repository / 'never-committed')
                reached.append(True)
                return public
            monkeypatch.setattr(ledger, '_baseline_checkpoint', false_progress)
            with pytest.raises(AssertionError, match='publication mismatch: cursor'):
                ledger.inventory_step(progress=lambda public: assert_publication(public, read_committed(ledger.home)))
            assert reached == [True]
        finally:
            ledger.close()


def test_page_ceiling_bounds_empty_work_with_stationary_clock(tmp_path, monkeypatch):
    repository, _, _ = population(tmp_path)
    with operation(repository) as lease:
        ledger = open_ledger(tmp_path, repository, lease)
        try:
            monkeypatch.setattr(allocation, 'time', SimpleNamespace(monotonic=lambda: 100.0))
            pages, validations, checks = [], [], []
            validate = lease.validate
            def valid(path):
                validations.append(path)
                return validate(path)
            def page(row, **kwargs):
                pages.append(row[0])
                assert len(pages) <= 256, 'page ceiling removed'
                # Deliberately leave one directory pending. This isolates the
                # work bound from population size and from kernel clock speed.
                ledger.db.execute('UPDATE dirs SET skipped=skipped+1 WHERE path=?', (row[0],))
                return False
            monkeypatch.setattr(lease, 'validate', valid)
            monkeypatch.setattr(ledger, 'check', lambda: checks.append(True))
            monkeypatch.setattr(ledger, '_page', page)
            _, public = ledger._inventory_checkpoint(100.25)
            assert len(pages) == len(validations) == len(checks) == 256
            assert public['work_since_tracking']['inventory_pages'] == 256
            assert_publication(public, read_committed(ledger.home))
        finally:
            ledger.close()


def test_deadline_stops_before_starting_another_page(tmp_path, monkeypatch):
    repository, _, _ = population(tmp_path)
    with operation(repository) as lease:
        ledger = open_ledger(tmp_path, repository, lease)
        try:
            now, pages = [100.0], []
            monkeypatch.setattr(allocation, 'time', SimpleNamespace(monotonic=lambda: now[0]))
            page = ledger._page
            def measured(row, **kwargs):
                pages.append(row[0])
                result = page(row, **kwargs)
                now[0] = 100.3
                return result
            monkeypatch.setattr(ledger, '_page', measured)
            _, public = ledger._inventory_checkpoint(100.25)
            assert len(pages) == public['work_since_tracking']['inventory_pages'] == 1
            assert_publication(public, read_committed(ledger.home))
        finally:
            ledger.close()


@pytest.mark.parametrize('refusal', ['ownership', 'resource'])
def test_between_page_refusal_preserves_positive_charges_and_counters(tmp_path, monkeypatch, refusal):
    repository, retained, _ = population(tmp_path)
    with operation(repository) as lease:
        ledger = open_ledger(tmp_path, repository, lease)
        try:
            with ledger.serialized():
                ledger._record(retained, 'native-repository', baseline=True)
                ledger.db.commit()
            base = next(row for row in read_committed(ledger.home)['files'] if row[0] == str(retained))
            retained.write_bytes(b'g' * 32768)
            info = allocation_lstat(retained)
            expected = max(info.st_size, info.st_blocks * 512) - base[4]
            assert expected > 0
            monkeypatch.setattr(allocation, 'time', SimpleNamespace(monotonic=lambda: 100.0))
            pages = []
            page, validate = ledger._page, lease.validate
            class Refused(Exception):
                pass
            def measured(row, **kwargs):
                result = page(row, **kwargs)
                pages.append(row[0])
                return result
            def refuse():
                if len(pages) == 3:
                    # Queue through the ordinary resource-to-ledger boundary;
                    # the same inode already has real planted baseline credit.
                    ledger.record_anonymous({(info.st_dev, info.st_ino, allocation.birth(info)):
                                             max(info.st_size, info.st_blocks * 512)})
                    raise Refused(refusal)
            def valid(path):
                validate(path)
                if refusal == 'ownership':
                    refuse()
            monkeypatch.setattr(ledger, '_page', measured)
            monkeypatch.setattr(lease, 'validate', valid)
            monkeypatch.setattr(ledger, 'check', refuse if refusal == 'resource' else lambda: None)
            with pytest.raises(Refused, match=refusal):
                ledger._inventory_checkpoint(100.25)
            saved = read_committed(ledger.home)
            assert len(pages) == 3
            assert saved['progress']['work_since_tracking']['inventory_pages'] == 3
            assert_publication(saved['progress'], saved)
            assert next(row for row in saved['files'] if row[0] == str(retained)) == base
            charge = next(row[4] for row in saved['growth'] if tuple(row[1:4]) == (info.st_dev, info.st_ino, allocation.birth(info)))
            assert charge == expected
            assert next(row[2] for row in saved['totals'] if row[0] == 'native-repository') == expected
            assert not ledger.pending_anonymous
        finally:
            ledger.close()


def test_commit_abort_requeues_positive_measurements_for_close(tmp_path, monkeypatch):
    repository, retained, _ = population(tmp_path)
    info = allocation_lstat(retained)
    with operation(repository) as lease:
        ledger = open_ledger(tmp_path, repository, lease, volatile_roots=(retained,))
        real = ledger.db
        reached = []
        class AbortCommit:
            def __getattr__(self, name):
                return getattr(real, name)
            def commit(self):
                reached.append(True)
                # Model SQLite's transaction-abort behavior at the durable
                # boundary, after _flush drained its in-memory observations.
                real.rollback()
                raise sqlite3.OperationalError('planted transaction abort')
        try:
            monkeypatch.setattr(allocation, 'time', SimpleNamespace(monotonic=lambda: 100.0))
            ledger.db = AbortCommit()
            with pytest.raises(sqlite3.OperationalError, match='planted transaction abort'):
                ledger._inventory_checkpoint(100.25)
            assert reached == [True]
            assert read_committed(ledger.home)['progress'] is None
            assert any(event[1] == retained for event in ledger.pending)
        finally:
            ledger.db = real
            ledger.close()
        saved = read_committed(tmp_path / 'ledger')
        charge = next(row[4] for row in saved['growth'] if tuple(row[1:4]) == (info.st_dev, info.st_ino, allocation.birth(info)))
        assert charge == max(info.st_size, info.st_blocks * 512)
        assert next(row[4] for row in saved['files'] if row[0] == str(retained)) == 0


def _interrupt_batch(channel, root, repository):
    """Abrupt exit deliberately bypasses close() and its commit/flush path."""
    root, repository = Path(root), Path(repository)
    allocation.time = SimpleNamespace(monotonic=lambda: 100.0)
    with operation(repository) as lease:
        ledger = open_ledger(root, repository, lease)
        page = ledger._page
        pages = []
        def interrupted(row, **kwargs):
            result = page(row, **kwargs)
            pages.append(row[0])
            if len(pages) == 3:
                channel.send({'pages': pages, 'in_transaction': ledger.db.in_transaction})
                channel.close()
                os._exit(73)
            return result
        ledger._page = interrupted
        ledger._inventory_checkpoint(100.25)
    os._exit(74)


def test_abrupt_uncommitted_batch_reopens_without_omissions_or_rebasing(tmp_path, monkeypatch):
    repository, retained, expected = population(tmp_path)
    with operation(repository) as lease:
        ledger = open_ledger(tmp_path, repository, lease)
        try:
            with ledger.serialized():
                ledger._record(retained, 'native-repository', baseline=True)
                ledger.db.commit()
            base = next(row for row in read_committed(ledger.home)['files'] if row[0] == str(retained))
            now, pages = [100.0], []
            page = ledger._page
            def pause(row, **kwargs):
                result = page(row, **kwargs)
                pages.append(row[0])
                if len(pages) == 5:
                    now[0] = 101.0
                return result
            with monkeypatch.context() as patch:
                patch.setattr(allocation, 'time', SimpleNamespace(monotonic=lambda: now[0]))
                patch.setattr(ledger, '_page', pause)
                ledger._inventory_checkpoint(100.25)
            assert len(pages) == 5
            retained.write_bytes(b'g' * 32768)
            with ledger.serialized():
                ledger._record(retained, 'native-repository')
                ledger.db.commit()
            durable = read_committed(ledger.home)
            assert any(row[4] > 0 for row in durable['growth'])
            retained.write_bytes(b's')
        finally:
            ledger.close()
    context = multiprocessing.get_context('spawn')
    parent, child = context.Pipe(duplex=False)
    process = context.Process(target=_interrupt_batch, args=(child, str(tmp_path), str(repository)))
    process.start()
    child.close()
    try:
        assert parent.poll(15), 'interruption fixture did not reach its active batch'
        active = parent.recv()
        process.join(5)
        assert process.exitcode == 73 and active['in_transaction'] and len(active['pages']) == 3
    finally:
        parent.close()
        if process.is_alive():
            process.terminate()
            process.join(3)
    with operation(repository) as lease:
        resumed = open_ledger(tmp_path, repository, lease)
        try:
            recovered = read_committed(resumed.home)
            for key in ('progress', 'files', 'dirs', 'growth', 'totals'):
                assert recovered[key] == durable[key], key
            monkeypatch.setattr(allocation, 'time', SimpleNamespace(monotonic=lambda: 100.0))
            for _ in range(20):
                done, public = resumed._inventory_checkpoint(100.25)
                assert_publication(public, read_committed(resumed.home))
                if done:
                    break
            else:
                pytest.fail('bounded recovered inventory did not seal')
            final = read_committed(resumed.home)
            assert {row[0] for row in final['files']} == expected
            assert all(row[3] for row in final['dirs'])
            assert final['growth'] == durable['growth']
            assert next(row for row in final['files'] if row[0] == str(retained)) == base
            old_credit = {row[0]: row for row in durable['files']}
            assert all(row == old_credit[row[0]] for row in final['files'] if row[0] in old_credit)
            original_total = next(row for row in durable['totals'] if row[0] == 'native-repository')
            final_total = next(row for row in final['totals'] if row[0] == 'native-repository')
            assert final_total[2] == original_total[2]
            assert final_total[1] == sum(row[4] for row in final['files'])
            # Calculate the final ordered baseline independently from SQL rows.
            with sqlite3.connect((resumed.home / 'ledger.sqlite3').as_uri() + '?mode=ro', uri=True) as db:
                chain = hashlib.sha256(final['state']['config'].encode()).digest()
                for row in db.execute('SELECT path,domain,dev,ino,birth,base FROM files ORDER BY path'):
                    chain = hashlib.sha256(chain + json.dumps(row, separators=(',', ':')).encode() + b'\n').digest()
            assert final['state']['baseline'] == chain.hex()
        finally:
            resumed.close()
