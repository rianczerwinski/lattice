"""Prepared synthetic checks; no installed/native closure claim.

The oracle is planted metadata + independent SQLite reads, not the candidate's
status counters. Parent runs this only in a disposable composed source copy.
"""
from contextlib import closing, contextmanager
import json
from pathlib import Path
import sqlite3
from unittest.mock import patch
from types import SimpleNamespace

from lattice import allocation_retirement as retirement

import pytest

from lattice.allocation_coverage import CoverageChanged, WriterCoverage
from lattice.allocation_retirement import RecurringRetirement, before_effect, route_coverage
from lattice.backup_allocation import AllocationLedger
from lattice.backup_worker import _atomic
from lattice.repository_operation import operation
from lattice.snapshot_index import SnapshotResourceRefusal


class SyntheticQualification:
    """Only tests supply this authority. Not an installed-route verifier."""
    def __init__(self, coverage):
        self.coverage = coverage
        self.available = True
        self.binding = None

    def closed_scope(self, scope, lease):
        self.binding = dict(scope=str(scope), code='synthetic-code-binding', routes='synthetic-mediated-epoch',
                            barriers=RecurringRetirement._barriers(self.adapter, str(scope)))
        return self.binding

    def validate(self, binding, lease):
        return self.available and binding == self.binding


def read(path, sql, args=()):
    with closing(sqlite3.connect(path.as_uri()+'?mode=ro', uri=True)) as db:
        return db.execute(sql, args).fetchall()


@pytest.fixture
def prepared(tmp_path, request):
    repo, control = (tmp_path/name for name in ('repo', 'control'))
    repo.mkdir(); control.mkdir()
    archive = control/'closed-history'
    archive.mkdir()
    # Only these criteria require crossing the unchanged 8192 sample limit.
    large = request.node.name in {
        'test_large_closed_population_first_repeated_samples_preserve_charges',
        'test_real_atomic_route_is_dirty_before_effect_and_reopen_refuses',
    }
    for index in range(8200 if large else 64):
        (archive/f'd{index:05d}').mkdir()
    # Actual retained bytes exist before sealing the original allocation base.
    (archive/'d00000'/'retained.bin').write_bytes(b'base' * 2048)
    with operation(repo) as lease:
        ledger = AllocationLedger(control/'allocation-test', roots={repo:'native-repository', control:'control'},
            excluded=(control/'allocation-test',), execution='test', lease=lease, repository=repo,
            freshness=60, max_entries=256)
        try:
            while not ledger.inventory_step():
                pass
            with closing(WriterCoverage(repo, control, lease)) as coverage:
                qualifier = SyntheticQualification(coverage)
                adapter = RecurringRetirement(ledger, coverage, qualifier)
                qualifier.adapter = adapter
                ledger.recurring_retirement = adapter
                yield ledger, coverage, adapter, archive, qualifier
        finally:
            ledger.close()


def finish(adapter, scope):
    # Bounded fixture guard: a broken cursor must fail instead of hanging.
    for _ in range(10000):
        if adapter.step(scope):
            return
    pytest.fail('adoption did not finish its bounded checkpoints')


def test_large_closed_population_first_repeated_samples_preserve_charges(prepared):
    ledger, coverage, adapter, archive, _ = prepared
    baseline = ledger.baseline
    database = ledger.home/'ledger.sqlite3'
    retained = archive/'d00000'/'retained.bin'
    baseline_info = retained.lstat()
    expected_base = max(baseline_info.st_size, baseline_info.st_blocks * 512)
    assert baseline_info.st_size == 8192 and expected_base > 0
    original_file = read(database,
        'SELECT domain,dev,ino,birth,base FROM files WHERE path=?', (str(retained),))
    assert len(original_file) == 1
    domain, dev, ino, born, base = original_file[0]
    assert (domain, dev, ino, base) == ('control', baseline_info.st_dev, baseline_info.st_ino, expected_base)
    original_bases = read(database, 'SELECT path,domain,dev,ino,birth,base FROM files ORDER BY path')
    original_totals_bases = read(database, 'SELECT domain,base FROM totals ORDER BY domain')
    assert read(database, "SELECT v FROM state WHERE k='baseline'") == [(baseline,)]

    # Exercise the existing per-file accounting seam without sampling the still
    # unretired 8200-directory population. Expected amounts come from file stats.
    with retained.open('ab') as stream:
        stream.write(b'growth!!' * 8192)
    peak_info = retained.lstat()
    assert (peak_info.st_dev, peak_info.st_ino) == (dev, ino)
    expected_highwater = max(peak_info.st_size, peak_info.st_blocks * 512) - expected_base
    assert expected_highwater > 0
    with ledger.observation(), ledger.serialized():
        ledger._record(retained, domain)
        ledger.db.commit()
    identity = (dev, ino, born)
    assert read(database, 'SELECT amount FROM growth WHERE dev=? AND ino=? AND birth=?', identity) == [(expected_highwater,)]
    charged_totals = dict(read(database, 'SELECT domain,growth FROM totals ORDER BY domain'))
    assert charged_totals[domain] >= expected_highwater > 0

    with retained.open('r+b') as stream:
        stream.truncate(1024)
    shrink_info = retained.lstat()
    shrunk_amount = max(shrink_info.st_size, shrink_info.st_blocks * 512)
    assert (shrink_info.st_dev, shrink_info.st_ino) == (dev, ino)
    assert shrink_info.st_size == 1024
    assert max(0, shrunk_amount - expected_base) < expected_highwater
    with ledger.observation(), ledger.serialized():
        ledger._record(retained, domain)
        ledger.db.commit()
    assert read(database, 'SELECT base,amount FROM files WHERE path=?', (str(retained),)) == [(expected_base, shrunk_amount)]
    assert read(database, 'SELECT amount FROM growth WHERE dev=? AND ino=? AND birth=?', identity) == [(expected_highwater,)]
    assert dict(read(database, 'SELECT domain,growth FROM totals ORDER BY domain')) == charged_totals
    original = read(database, 'SELECT * FROM growth ORDER BY dev,ino,birth')
    adapter.start(archive)
    with pytest.raises(CoverageChanged, match='incomplete'):
        ledger.sample()
    finish(adapter, archive)
    assert read(ledger.home/'ledger.sqlite3', 'SELECT recurring FROM dirs WHERE path=?', (str(archive/'d08199'),)) == [(0,)]
    actual = Path.lstat
    visits = []
    def observed(path, *a, **k):
        # Parent-directory discovery may legitimately observe the archive root.
        if path != archive and path.is_relative_to(archive):
            visits.append(str(path))
        return actual(path, *a, **k)
    with patch.object(Path, 'lstat', observed):
        first = ledger.sample()
        second = ledger.sample()
    assert first['state'] == second['state'] == 'complete'
    assert first['sampling_work']['by_stage'].get('directories', 0) < 32
    assert visits == []
    assert ledger.baseline == baseline
    assert read(database, "SELECT v FROM state WHERE k='baseline'") == [(baseline,)]
    adopted_bases = {row[0]: row[1:] for row in read(database,
        'SELECT path,domain,dev,ino,birth,base FROM files ORDER BY path')}
    assert all(adopted_bases[row[0]] == row[1:] for row in original_bases)
    assert read(database, 'SELECT domain,base FROM totals ORDER BY domain') == original_totals_bases
    assert read(database, 'SELECT domain,dev,ino,birth,base FROM files WHERE path=?', (str(retained),)) == original_file
    assert read(database, 'SELECT amount FROM growth WHERE dev=? AND ino=? AND birth=?', identity) == [(expected_highwater,)]
    adopted_totals = dict(read(database, 'SELECT domain,growth FROM totals ORDER BY domain'))
    assert all(adopted_totals[name] >= amount for name, amount in charged_totals.items())
    now = read(ledger.home/'ledger.sqlite3', 'SELECT * FROM growth ORDER BY dev,ino,birth')
    indexed = {tuple(row[:4]): row[4] for row in now}
    assert all(indexed[tuple(row[:4])] >= row[4] for row in original)
    # False mutation: omission of the installed adapter must reject a sample,
    # including after reentry, instead of trusting persistent recurring=0 rows.
    ledger.recurring_retirement = None
    with pytest.raises(CoverageChanged, match='bound coverage adapter'):
        ledger.sample()


def test_real_atomic_route_is_dirty_before_effect_and_reopen_refuses(prepared):
    ledger, coverage, adapter, archive, _ = prepared
    adapter.start(archive); finish(adapter, archive)
    destination = archive/'late.json'
    with route_coverage(coverage):
        # Independent observation occurs before the actual helper's effect.
        original = coverage.begin
        def checked(*a, **k):
            registration = original(*a, **k)
            assert not destination.exists()
            assert read(coverage.path, 'SELECT state FROM wc_retired WHERE scope=?', (str(archive),)) == [('invalid',)]
            return registration
        with patch.object(coverage, 'begin', checked):
            _atomic(destination, {'planted': True}, observe=False)
    with pytest.raises(CoverageChanged, match='reopened/invalidated'):
        ledger.sample()
    # Restore old coverage in bounded pages; a large reopened scope is honestly
    # allowed to hit the old cap, rather than be mislabeled completely sampled.
    for _ in range(100):
        if adapter.reactivate_step(archive):
            break
    else:
        pytest.fail('reactivation failed to advance')
    assert read(ledger.home/'ledger.sqlite3', 'SELECT recurring FROM dirs WHERE path=?', (str(archive/'d08199'),)) == [(1,)]
    assert read(ledger.home/'ledger.sqlite3',
        'SELECT COUNT(*) FROM dirs WHERE path>=? AND path<? AND recurring=1',
        (str(archive)+'/', str(archive)+'0')) == [(8200,)]
    assert ledger.max_sample_entries == 8192
    # B4 has already permitted the write. Restoring conservative observation
    # must now refuse at the original sampling cap; it is not an admission gate.
    with pytest.raises(SnapshotResourceRefusal, match=r'^allocation sampling work bound exceeded: directories$'):
        ledger.sample()
    assert ledger.last is None
    assert not ledger.sampling_work['complete']
    assert ledger.sampling_work['refusals'] == 1


@contextmanager
def one_directory_page(ledger):
    """Keep the reentry criterion at a durable, unfinished directory cursor."""
    page = ledger._page
    clock = retirement.time.monotonic
    expired = [None]
    def bounded(*args, **kwargs):
        result = page(*args, **kwargs)
        expired[0] = clock() + 1.0
        return result
    with patch.object(ledger, '_page', bounded), patch.object(
            retirement, 'time', SimpleNamespace(monotonic=lambda: expired[0] if expired[0] is not None else clock())):
        yield


def test_overlap_stale_generation_legacy_and_process_loss_checkpoints(prepared):
    ledger, coverage, adapter, archive, qualifier = prepared
    parent = coverage.begin('parent', 'parent-token', (archive,), route='synthetic')
    child = coverage.begin('child', 'child-token', (archive/'d00001',), route='synthetic')
    with pytest.raises(CoverageChanged, match='active'):
        adapter.start(archive)
    parent = coverage.closed(parent, closure_ref='synthetic-independent-parent-closure')
    child = coverage.closed(child, closure_ref='synthetic-independent-child-closure')
    adapter.start(archive)
    with one_directory_page(ledger):
        adapter.step(archive)
    # A replacement adapter binds the durable cursor; no restart or new credit.
    replacement = RecurringRetirement(ledger, coverage, qualifier)
    qualifier.adapter = replacement
    ledger.recurring_retirement = replacement
    coverage.reopen(child)
    with pytest.raises(CoverageChanged):
        replacement.step(archive)
    assert read(coverage.path, 'SELECT state FROM wc_writers WHERE token=?', ('parent-token',)) == [('closed',)]
    assert read(ledger.home/'ledger.sqlite3', 'SELECT phase FROM recurring_adoption WHERE scope=?', (str(archive),)) == [('directories',)]
    qualifier.available = False
    with pytest.raises(CoverageChanged, match='qualification'):
        replacement.step(archive)


def test_missing_legacy_mediation_and_failed_intent_stop_actual_effect(prepared):
    ledger, coverage, adapter, archive, qualifier = prepared
    qualifier.available = False
    with pytest.raises(CoverageChanged, match='qualification'):
        adapter.start(archive)
    assert read(ledger.home/'ledger.sqlite3', 'SELECT recurring FROM dirs WHERE path=?', (str(archive/'d00063'),)) == [(1,)]
    target = archive/'forbidden.json'
    with route_coverage(coverage), patch.object(coverage, 'begin', side_effect=OSError('intent unavailable')):
        with pytest.raises(OSError, match='intent unavailable'):
            _atomic(target, {'must': 'not write'}, observe=False)
    assert not target.exists()


def test_interrupted_acceptance_keeps_checkpoint_and_reenters(prepared):
    ledger, coverage, adapter, archive, qualifier = prepared
    original_baseline = ledger.baseline
    adapter.start(archive)
    transaction = coverage._transaction
    interrupted = [False]

    @contextmanager
    def lose_acceptance():
        with transaction():
            yield
            phase = read(ledger.home/'ledger.sqlite3',
                         'SELECT phase FROM recurring_adoption WHERE scope=?', (str(archive),))
            if phase == [('ready',)] and not interrupted[0]:
                interrupted[0] = True
                raise OSError('planted shared acceptance interruption')

    with patch.object(coverage, '_transaction', lose_acceptance):
        with pytest.raises(OSError, match='acceptance interruption'):
            finish(adapter, archive)
    assert interrupted[0]
    assert read(coverage.path, 'SELECT state FROM wc_retired WHERE scope=?', (str(archive),)) == [('preparing',)]
    with pytest.raises(CoverageChanged, match='publication incomplete'):
        ledger.sample()
    replacement = RecurringRetirement(ledger, coverage, qualifier)
    qualifier.adapter = replacement
    ledger.recurring_retirement = replacement
    assert replacement.step(archive)
    assert ledger.sample()['state'] == 'complete'
    assert ledger.baseline == original_baseline
