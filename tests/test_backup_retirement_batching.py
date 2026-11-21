"""Fixed 64-directory adoption work and durable-cursor oracles.

No installed qualification, native backup, provider dispatch or power-loss claim.
"""
from lattice.file_birth import lstat as allocation_lstat

from contextlib import closing, contextmanager
import json
import multiprocessing
import os
from pathlib import Path
import sqlite3
from types import SimpleNamespace

import pytest

from lattice import allocation_retirement as retirement
from lattice import backup_allocation as allocation
from lattice.allocation_coverage import CoverageChanged, WriterCoverage
from lattice.repository_operation import operation
from test_backup_recurring_retirement import SyntheticQualification, finish, read


@pytest.fixture(autouse=True)
def no_native_dispatch(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail('retirement batching attempted native/provider dispatch')
    monkeypatch.setattr(allocation.subprocess, 'Popen', forbidden)
    monkeypatch.setattr(allocation.subprocess, 'run', forbidden)
    monkeypatch.setattr(allocation, 'native_unlinked', forbidden)


def plant(root):
    repo, control = root/'repo', root/'control'
    repo.mkdir(); control.mkdir()
    archive = control/'closed-history'
    archive.mkdir()
    for index in range(64):
        (archive/f'd{index:05d}').mkdir()
    partial = archive/'partial'
    partial.mkdir()
    for index in range(11):
        (partial/f'member-{index:02d}').write_bytes(b'p')
    retained = archive/'d00000'/'retained.bin'
    retained.write_bytes(b'b' * 4096)
    expected = {str(archive), str(partial), str(retained)}
    expected.update(str(archive/f'd{index:05d}') for index in range(64))
    expected.update(str(partial/f'member-{index:02d}') for index in range(11))
    return repo, control, archive, retained, expected


@contextmanager
def opened(root):
    repo, control = root/'repo', root/'control'
    archive = control/'closed-history'
    with operation(repo) as lease:
        ledger = allocation.AllocationLedger(control/'allocation-test',
            roots={repo:'native-repository', control:'control'},
            excluded=(control/'allocation-test',), execution='test', lease=lease,
            repository=repo, freshness=60, max_entries=7)
        try:
            if ledger.get('phase') != 'sealed':
                for _ in range(1000):
                    if ledger.inventory_step():
                        break
                else:
                    pytest.fail('small inventory did not seal within bounded steps')
            with closing(WriterCoverage(repo, control, lease)) as coverage:
                qualifier = SyntheticQualification(coverage)
                adapter = retirement.RecurringRetirement(ledger, coverage, qualifier)
                qualifier.adapter = adapter
                row = ledger.db.execute('SELECT binding FROM recurring_adoption WHERE scope=?', (str(archive),)).fetchone()
                if row:
                    qualifier.binding = json.loads(row[0])
                ledger.recurring_retirement = adapter
                yield ledger, coverage, adapter, archive, qualifier
        finally:
            ledger.close()


def saved(ledger):
    path = ledger.home/'ledger.sqlite3'
    return {
        'adoption': read(path, 'SELECT scope,token,phase,cursor,binding,captured FROM recurring_adoption ORDER BY scope'),
        'state': read(path, 'SELECT k,v FROM state ORDER BY k'),
        'files': read(path, 'SELECT path,domain,dev,ino,birth,base,amount FROM files ORDER BY path'),
        'dirs': read(path, 'SELECT path,offset,skipped,scanned,recurring FROM dirs ORDER BY path'),
        'growth': read(path, 'SELECT domain,dev,ino,birth,amount FROM growth ORDER BY dev,ino,birth'),
        'totals': read(path, 'SELECT domain,base,growth FROM totals ORDER BY domain'),
    }


def same_credit(before, after):
    assert [(r[0], r[1], r[4], r[5]) for r in after['adoption']] == [(r[0], r[1], r[4], r[5]) for r in before['adoption']]
    original = {row[0]: row[:6] for row in before['files']}
    current = {row[0]: row[:6] for row in after['files']}
    assert all(current[path] == row for path, row in original.items()), 'original inode credit changed'
    assert {row[0]: row[1] for row in before['totals']} == {row[0]: row[1] for row in after['totals']}
    old_growth = {tuple(row[:4]): row[4] for row in before['growth']}
    new_growth = {tuple(row[:4]): row[4] for row in after['growth']}
    assert all(new_growth[key] >= amount for key, amount in old_growth.items()), 'positive highwater lost'
    totals = {row[0]: row[2] for row in after['totals']}
    assert all(totals[row[0]] >= row[2] for row in before['totals']), 'charged total reduced'
    assert dict(after['state'])['baseline'] == dict(before['state'])['baseline']


def assert_completed_growth(before, after, namespace_keys):
    old_growth = {tuple(row[:4]): row[4] for row in before['growth']}
    new_growth = {tuple(row[:4]): row[4] for row in after['growth']}
    assert len(old_growth) == len(before['growth']) and len(new_growth) == len(after['growth'])
    assert all(new_growth.get(key) == amount for key, amount in old_growth.items()), 'pre-crash growth changed'
    # Completing the unchanged planted namespace observes every member, even
    # when its charge is zero. Pre-crash maxima override those zero defaults.
    expected = dict.fromkeys(namespace_keys, 0)
    expected.update(old_growth)
    assert new_growth == expected, 'completed growth differs from planted namespace and retained maxima'
    assert after['totals'] == before['totals'], 'completion changed retained bases or charged totals'


def test_completion_growth_oracle_rejects_positive_credit_loss():
    retained, observed, unfinished = ('control', 1, 10, 'birth-a'), ('control', 1, 11, 'birth-b'), ('control', 1, 12, 'birth-c')
    before = {'growth': [(*retained, 28672), (*observed, 0)], 'totals': [('control', 8192, 28672)]}
    after = {'growth': [(*retained, 28672), (*observed, 0), (*unfinished, 0)], 'totals': list(before['totals'])}
    namespace = {retained, observed, unfinished}
    assert_completed_growth(before, after, namespace)
    corrupted = dict(after, growth=[(*retained, 0), (*observed, 0), (*unfinished, 0)])
    assert corrupted['growth'][0][4] < before['growth'][0][4], 'positive-credit mutation not reached'
    with pytest.raises(AssertionError, match=r'^pre-crash growth changed(?:\n|$)'):
        assert_completed_growth(before, corrupted, namespace)


def assert_cursor(row, pages, *, exhausted):
    expected = ('files', '') if exhausted else ('directories', pages[-1][0] + ('\x01' if pages[-1][1] else ''))
    assert tuple(row[2:4]) == expected, 'adoption cursor differs from observed page'


def assert_amortized(ledger_commits, coverage_commits, pages):
    assert 64 < len(pages) <= 256, 'fixture did not exercise bounded multi-page adoption'
    assert ledger_commits == coverage_commits == 1, 'adoption did not amortize SQL commits'


def clock(monkeypatch, now=None):
    now = [100.0] if now is None else now
    fake = SimpleNamespace(monotonic=lambda: now[0])
    monkeypatch.setattr(retirement, 'time', fake)
    monkeypatch.setattr(allocation, 'time', fake)
    return now


def measured_step(ledger, coverage, adapter, archive, monkeypatch, *, per_page=False):
    clock(monkeypatch)
    ledger_sql, coverage_sql, pages, visits = [], [], [], []
    original = ledger._page
    def page(row, **kwargs):
        result = original(row, **dict(kwargs, visit=lambda: visits.append(row[0])))
        pages.append((row[0], result))
        if per_page:
            ledger.db.commit()
        return result
    monkeypatch.setattr(ledger, '_page', page)
    ledger.db.set_trace_callback(ledger_sql.append)
    coverage.db.set_trace_callback(coverage_sql.append)
    try:
        assert adapter.step(archive) is False
    finally:
        ledger.db.set_trace_callback(None)
        coverage.db.set_trace_callback(None)
    commits = lambda statements: sum(sql.strip().upper() == 'COMMIT' for sql in statements)
    work = dict(ledger_commits=commits(ledger_sql), coverage_commits=commits(coverage_sql),
                pages=pages, entry_visits=len(visits), sql_statements=len(ledger_sql)+len(coverage_sql))
    return work


def test_directory_adoption_amortizes_commits_with_partial_pages(tmp_path, monkeypatch):
    _, _, _, _, expected = plant(tmp_path)
    with opened(tmp_path) as (ledger, coverage, adapter, archive, _):
        adapter.start(archive)
        before = saved(ledger)
        work = measured_step(ledger, coverage, adapter, archive, monkeypatch)
        assert_amortized(work['ledger_commits'], work['coverage_commits'], work['pages'])
        assert work['entry_visits'] < 2048 and work['sql_statements'] < 12000
        assert sum(name == str(archive/'partial') for name, _ in work['pages']) >= 2
        after = saved(ledger)
        assert_cursor(after['adoption'][0], work['pages'], exhausted=True)
        assert read(coverage.path, 'SELECT state FROM wc_retired WHERE scope=?', (str(archive),)) == [('preparing',)]
        indexed = {row[0] for row in after['files'] if Path(row[0]).is_relative_to(archive)}
        assert indexed == expected
        assert len({name for name, _ in work['pages']}) == 66
        assert not ledger.db.in_transaction and ledger._depth == 0 and ledger.max_entries == 7
        assert not ledger.pending
        same_credit(before, after)
        (tmp_path/'adoption-work-counts.json').write_text(json.dumps(work, indent=2)+'\n')


def test_commit_oracle_rejects_per_directory_commit_mutation(tmp_path, monkeypatch):
    plant(tmp_path)
    with opened(tmp_path) as (ledger, coverage, adapter, archive, _):
        adapter.start(archive)
        work = measured_step(ledger, coverage, adapter, archive, monkeypatch, per_page=True)
        assert work['ledger_commits'] >= 64, 'per-page mutation was not reached'
        with pytest.raises(AssertionError, match='did not amortize SQL commits'):
            assert_amortized(work['ledger_commits'], work['coverage_commits'], work['pages'])
        (tmp_path/'mutant-work-counts.json').write_text(json.dumps(work, indent=2)+'\n')


def test_cursor_oracle_rejects_unobserved_durable_cursor_mutation(tmp_path, monkeypatch):
    plant(tmp_path)
    with opened(tmp_path) as (ledger, coverage, adapter, archive, _):
        adapter.start(archive)
        real, reached = ledger.db, []
        class FalseCursor:
            def __getattr__(self, name):
                return getattr(real, name)
            def execute(self, sql, args=()):
                if sql.startswith('UPDATE recurring_adoption SET phase=?,cursor=?'):
                    reached.append(True)
                    args = (args[0], str(archive/'never-observed'), args[2])
                return real.execute(sql, args)
        ledger.db = FalseCursor()
        try:
            work = measured_step(ledger, coverage, adapter, archive, monkeypatch)
            assert reached
            with pytest.raises(AssertionError, match='adoption cursor differs from observed page'):
                assert_cursor(saved(ledger)['adoption'][0], work['pages'], exhausted=True)
        finally:
            ledger.db = real


def test_stationary_clock_still_limits_batch_to_256_pages(tmp_path, monkeypatch):
    plant(tmp_path)
    with opened(tmp_path) as (ledger, _, adapter, archive, _):
        adapter.start(archive)
        clock(monkeypatch)
        pages, guards, checks = [], [], []
        guard = adapter._guard_one
        def guarded(*args):
            guards.append(True)
            return guard(*args)
        def page(row, **kwargs):
            pages.append((row[0], False))
            assert len(pages) <= 256, 'adoption page ceiling removed'
            ledger.db.execute('UPDATE dirs SET skipped=skipped+1 WHERE path=?', (row[0],))
            return False
        monkeypatch.setattr(adapter, '_guard_one', guarded)
        monkeypatch.setattr(ledger, '_page', page)
        monkeypatch.setattr(ledger, 'check', lambda: checks.append(True))
        assert adapter.step(archive) is False
        assert len(pages) == len(checks) == 256 and len(guards) == 257
        assert_cursor(saved(ledger)['adoption'][0], pages, exhausted=False)


def test_shared_deadline_stops_before_second_page(tmp_path, monkeypatch):
    plant(tmp_path)
    with opened(tmp_path) as (ledger, _, adapter, archive, _):
        adapter.start(archive)
        now = clock(monkeypatch)
        page, pages = ledger._page, []
        def delayed(row, **kwargs):
            complete = page(row, **kwargs)
            pages.append((row[0], complete))
            now[0] = 100.3
            return complete
        monkeypatch.setattr(ledger, '_page', delayed)
        assert adapter.step(archive) is False
        assert len(pages) == 1
        assert_cursor(saved(ledger)['adoption'][0], pages, exhausted=False)


@pytest.mark.parametrize('failure', ['qualification', 'ownership', 'resource'])
def test_between_page_refusal_preserves_cursor_credit_and_positive_charge(tmp_path, monkeypatch, failure):
    _, _, _, retained, _ = plant(tmp_path)
    with opened(tmp_path) as (ledger, _, adapter, archive, qualifier):
        adapter.start(archive)
        before = saved(ledger)
        base = next(row[5] for row in before['files'] if row[0] == str(retained))
        retained.write_bytes(b'g' * 32768)
        info = allocation_lstat(retained)
        expected = max(info.st_size, info.st_blocks*512) - base
        identity = (info.st_dev, info.st_ino, allocation.birth(info))
        assert expected > 0
        clock(monkeypatch)
        page, pages = ledger._page, []
        validate = ledger.lease.validate
        class Refused(Exception):
            pass
        def paged(row, **kwargs):
            complete = page(row, **kwargs)
            pages.append((row[0], complete))
            if len(pages) == 3:
                ledger._record(retained, 'control')
                if failure == 'qualification':
                    qualifier.available = False
            return complete
        def check():
            if len(pages) == 3 and failure == 'resource':
                raise Refused(failure)
        def owned(path):
            validate(path)
            if len(pages) == 3 and failure == 'ownership':
                raise Refused(failure)
        monkeypatch.setattr(ledger, '_page', paged)
        monkeypatch.setattr(ledger, 'check', check)
        monkeypatch.setattr(ledger.lease, 'validate', owned)
        with pytest.raises(CoverageChanged if failure == 'qualification' else Refused,
                           match='qualification' if failure == 'qualification' else failure):
            adapter.step(archive)
        assert len(pages) == 3
        after = saved(ledger)
        assert_cursor(after['adoption'][0], pages, exhausted=False)
        same_credit(before, after)
        assert next(row[4] for row in after['growth'] if tuple(row[1:4]) == identity) == expected
        assert dict((row[0], row[2]) for row in after['totals'])['control'] >= expected
        assert not ledger.pending
        qualifier.available = True


def test_commit_abort_retains_measurements_without_false_cursor(tmp_path, monkeypatch):
    _, _, _, retained, _ = plant(tmp_path)
    with opened(tmp_path) as (ledger, _, adapter, archive, _):
        adapter.start(archive)
        before = saved(ledger)
        base = next(row[5] for row in before['files'] if row[0] == str(retained))
        retained.write_bytes(b'g' * 32768)
        info = allocation_lstat(retained)
        expected = max(info.st_size, info.st_blocks*512) - base
        identity = (info.st_dev, info.st_ino, allocation.birth(info))
        assert expected > 0
        real, page, reached = ledger.db, ledger._page, []
        def measured(row, **kwargs):
            result = page(row, **kwargs)
            ledger._record(retained, 'control')
            return result
        class AbortCommit:
            def __getattr__(self, name):
                return getattr(real, name)
            def commit(self):
                reached.append(True)
                real.rollback()
                raise sqlite3.OperationalError('planted adoption commit abort')
        clock(monkeypatch)
        monkeypatch.setattr(ledger, '_page', measured)
        ledger.db = AbortCommit()
        try:
            with pytest.raises(sqlite3.OperationalError, match='planted adoption commit abort'):
                adapter.step(archive)
            assert reached == [True]
            assert saved(ledger)['adoption'] == before['adoption']
            assert any(event[1] == retained for event in ledger.pending)
        finally:
            ledger.db = real
        database = ledger.home/'ledger.sqlite3'
    # Ordinary close() has now persisted the saved positive observation.
    assert read(database, 'SELECT amount FROM growth WHERE dev=? AND ino=? AND birth=?', identity) == [(expected,)]
    assert read(database, 'SELECT base FROM files WHERE path=?', (str(retained),)) == [(base,)]


def _crash_active_batch(channel, root):
    root = Path(root)
    with opened(root) as (ledger, _, adapter, archive, _):
        fake = SimpleNamespace(monotonic=lambda: 100.0)
        retirement.time = allocation.time = fake
        page, pages = ledger._page, []
        def die(row, **kwargs):
            complete = page(row, **kwargs)
            pages.append((row[0], complete))
            if len(pages) == 3:
                channel.send(dict(pages=pages, in_transaction=ledger.db.in_transaction))
                channel.close()
                os._exit(73)
            return complete
        ledger._page = die
        adapter.step(archive)
    os._exit(74)


def test_abrupt_batch_reopens_from_committed_cursor_without_rebase_or_omission(tmp_path, monkeypatch):
    _, _, _, retained, expected = plant(tmp_path)
    with opened(tmp_path) as (ledger, _, adapter, archive, _):
        adapter.start(archive)
        original = saved(ledger)
        # Namespace and expected inode identities come from the planted paths,
        # independently of the candidate's discovered growth or file rows.
        namespace_keys = set()
        for name in expected:
            info = allocation_lstat(Path(name))
            namespace_keys.add(('control', info.st_dev, info.st_ino, allocation.birth(info)))
        base = next(row[5] for row in original['files'] if row[0] == str(retained))
        initial_info = allocation_lstat(retained)
        assert base == max(initial_info.st_size, initial_info.st_blocks * 512)
        retained.write_bytes(b'g' * 32768)
        grown_info = allocation_lstat(retained)
        planted_key = ('control', grown_info.st_dev, grown_info.st_ino, allocation.birth(grown_info))
        planted_growth = max(grown_info.st_size, grown_info.st_blocks * 512) - base
        assert planted_key in namespace_keys and planted_growth > 0
        with ledger.serialized():
            ledger._record(retained, 'control')
            ledger.db.commit()
        now, pages, page = [100.0], [], ledger._page
        def bounded(row, **kwargs):
            complete = page(row, **kwargs)
            pages.append((row[0], complete))
            if len(pages) == 5:
                now[0] = 100.3
            return complete
        with monkeypatch.context() as local:
            clock(local, now)
            local.setattr(ledger, '_page', bounded)
            assert adapter.step(archive) is False
        assert len(pages) == 5
        durable = saved(ledger)
        assert_cursor(durable['adoption'][0], pages, exhausted=False)
        same_credit(original, durable)
        assert any(row[4] > 0 for row in durable['growth'])
        assert {tuple(row[:4]): row[4] for row in durable['growth'] if row[4] > 0} == {planted_key: planted_growth}
        assert dict((row[0], row[2]) for row in durable['totals'])['control'] == planted_growth
        retained.write_bytes(b's')
    context = multiprocessing.get_context('spawn')
    parent, child = context.Pipe(duplex=False)
    process = context.Process(target=_crash_active_batch, args=(child, str(tmp_path)))
    process.start()
    child.close()
    try:
        assert parent.poll(15), 'crash fixture did not reach active adoption batch'
        active = parent.recv()
        process.join(5)
        assert process.exitcode == 73 and active['in_transaction'] and len(active['pages']) == 3
    finally:
        parent.close()
        if process.is_alive():
            process.terminate()
            process.join(3)
    with opened(tmp_path) as (ledger, coverage, adapter, archive, _):
        recovered = saved(ledger)
        assert recovered == durable, 'uncommitted batch changed durable state'
        with monkeypatch.context() as local:
            clock(local)
            finish(adapter, archive)
        final = saved(ledger)
        same_credit(durable, final)
        assert {row[0] for row in final['files'] if Path(row[0]).is_relative_to(archive)} == expected
        assert all(row[4] == 0 for row in final['dirs'] if Path(row[0]).is_relative_to(archive))
        assert final['adoption'][0][2] == 'ready'
        assert read(coverage.path, 'SELECT state FROM wc_retired WHERE scope=?', (str(archive),)) == [('ready',)]
        assert_completed_growth(durable, final, namespace_keys)
