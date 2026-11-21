"""Portable coverage boundary checks; no Restic/provider/installed operations.

Planted filesystem effects and independent SQLite readers supply the expected
truth. Assertions include deliberately omitted tokens and stale measurements.
These checks do not qualify real descendant closure or power-loss behavior.
"""
from lattice.file_birth import lstat as allocation_lstat

from contextlib import closing
from dataclasses import replace
import hashlib
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from unittest.mock import patch

import pytest

from lattice.allocation_coverage import CoverageChanged, Registration, WriterCoverage
from lattice.backup_allocation import AllocationLedger, allocation, birth, observed_operation
from lattice.repository_operation import operation
from lattice.snapshot_index import JobResources, SnapshotResourceRefusal


@pytest.fixture
def roots(tmp_path):
    repository, control, output = (tmp_path / name for name in ('repo', 'control', 'job'))
    for path in (repository, control, output):
        path.mkdir()
    (repository / 'retained').write_bytes(b'planted retained bytes')
    return repository.resolve(), control.resolve(), output.resolve()


def rows(path, sql, arguments=()):
    with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=0.1)) as db:
        return db.execute(sql, arguments).fetchall()


def state(coverage):
    return rows(coverage.path, 'SELECT token,owner,revision,state FROM wc_writers ORDER BY token')


def test_observed_block_commits_before_effect_and_refuses_failed_registration(roots):
    repository, control, output = roots
    retained = hashlib.sha256((repository / 'retained').read_bytes()).hexdigest()
    with operation(repository) as lease:
        with observed_operation(repository, control, lease, execution='original-route',
                resources=JobResources(max_spool_bytes=16 * 1024 * 1024), outputs=(output,), min_free_bytes=1):
            pass
        assert not (control / 'allocation-inventory').exists()
        resources = JobResources(max_spool_bytes=16 * 1024 * 1024)
        with observed_operation(repository, control, lease, execution='coverage-test',
                resources=resources, outputs=(output,), min_free_bytes=1, writer_coverage=True) as ledger:
            database = control / 'allocation-inventory' / 'ledger.sqlite3'
            # A separate interpreter observes committed intent before our first
            # planted payload write; it does not call the producing API.
            result = subprocess.run([sys.executable, '-B', '-c',
                "import sqlite3,sys; d=sqlite3.connect(sys.argv[1]+'?mode=ro',uri=True); "
                "r=d.execute('SELECT owner,state FROM wc_writers').fetchall(); "
                "assert r==[('coverage-test:unspecified','active')],r",
                database.as_uri()], capture_output=True, text=True, timeout=5)
            assert result.returncode == 0, result.stderr
            effect = output / 'effect'
            effect.write_bytes(b'planted effect')
            ledger.tick(force=True)
            info = allocation_lstat(database)
            key = (info.st_dev, info.st_ino, birth(info))
            # Aggregate growth could hide an omitted coverage database behind
            # the allocation ledger's own overhead. Require this exact inode.
            assert rows(ledger.home / 'ledger.sqlite3',
                'SELECT base FROM files WHERE path=?', (str(database),)) == [(0,)]
            charged = rows(ledger.home / 'ledger.sqlite3',
                'SELECT amount FROM growth WHERE dev=? AND ino=? AND birth=?', key)
            assert len(charged) == 1 and charged[0][0] >= allocation(info)
            assert rows(database, 'SELECT reason FROM wc_barriers WHERE scope=?', (str(output),))
        assert rows(database, 'SELECT state FROM wc_writers') == [('active',)]
        # Returning from the block/closing the DB must not fabricate closure.
        failed_effect = output / 'forbidden-effect'
        with patch.object(WriterCoverage, 'begin', side_effect=OSError('planted intent commit failure')):
            with pytest.raises(OSError, match='planted intent commit failure'):
                with observed_operation(repository, control, lease, execution='failed-intent',
                        resources=JobResources(max_spool_bytes=16 * 1024 * 1024),
                        outputs=(output,), min_free_bytes=1, writer_coverage=True):
                    failed_effect.write_bytes(b'must not run')
        assert not failed_effect.exists()
        failed = control / 'allocation-failed-intent' / 'ledger.sqlite3'
        assert rows(failed, "SELECT v FROM state WHERE k='writers_active'") == []
    assert hashlib.sha256((repository / 'retained').read_bytes()).hexdigest() == retained


def test_new_coverage_overhead_is_checked_before_payload(roots):
    repository, control, output = roots
    original = WriterCoverage.begin

    def growing_startup(coverage, *args, **kwargs):
        token = original(coverage, *args, **kwargs)
        # A sparse planted allocation makes the existing max(size, blocks)
        # policy exceed the cap without writing megabytes of fixture payload.
        with (coverage.home / 'planted-startup').open('xb') as stream:
            stream.truncate(8 * 1024 * 1024)
        return token

    effect = output / 'forbidden-payload'
    with operation(repository) as lease, patch.object(WriterCoverage, 'begin', growing_startup):
        with pytest.raises(SnapshotResourceRefusal, match='startup owned allocation growth budget'):
            with observed_operation(repository, control, lease, execution='overhead-refusal',
                    resources=JobResources(max_spool_bytes=16 * 1024 * 1024), outputs=(output,),
                    min_free_bytes=1, growth_bytes=4 * 1024 * 1024, writer_coverage=True):
                effect.write_bytes(b'must not run')
        assert not effect.exists()
        assert rows(control / 'allocation-overhead-refusal' / 'ledger.sqlite3',
                    "SELECT v FROM state WHERE k='writers_active'") == []
        assert rows(control / 'allocation-inventory' / 'ledger.sqlite3',
                    'SELECT state FROM wc_writers') == [('active',)]


def test_overlapping_owners_tokens_and_forged_partial_measurement(roots):
    repository, control, output = roots
    with operation(repository) as lease, closing(WriterCoverage(repository, control, lease)) as coverage:
        a = coverage.begin('owner-a', 'token-a', (control / 'tree',), route='fixture')
        assert coverage.begin('owner-a', 'token-a', (control / 'tree',), route='fixture') == a
        with pytest.raises(CoverageChanged, match='collision'):
            coverage.begin('owner-b', 'token-a', (control / 'tree',), route='fixture')
        b = coverage.begin('owner-b', 'token-b', (control / 'tree' / 'child',), route='fixture')
        a = coverage.closed(a, closure_ref='fixture:independently-closed-a')
        with pytest.raises(CoverageChanged, match='remains active'):
            coverage.capture((control / 'tree',))
        with pytest.raises(CoverageChanged, match='owner/token/revision'):
            coverage.closed(Registration('owner-a', b.token, b.revision), closure_ref='fixture:wrong-owner')
        b = coverage.closed(b, closure_ref='fixture:independently-closed-b')
        with pytest.raises(CoverageChanged, match='omits part'):
            coverage.capture((control / 'tree' / 'child',))
        captured = coverage.capture((control / 'tree',))
        assert set(captured.registrations) == {a, b}
        with pytest.raises(CoverageChanged, match='omits/changes'):
            coverage.settle(replace(captured, registrations=(a,)), measurement_ref='fixture:false-omission')
        assert [row[3] for row in state(coverage)] == ['closed', 'closed']
        accepted_revision = coverage.settle(captured, measurement_ref='fixture:complete-tree-measurement')
        assert [row[3] for row in state(coverage)] == ['settled', 'settled']
        assert rows(coverage.path, 'SELECT path,token FROM wc_scopes') == []
        assert coverage.pending()['dirty'] == 0
        # Settlement preserves token lineage; reopening needs its new revision.
        with pytest.raises(CoverageChanged):
            coverage.reopen(a)
        coverage.reopen(Registration(a.owner, a.token, accepted_revision))
        assert coverage.pending()['active'] == coverage.pending()['dirty'] == 1


def test_reopen_and_invalidation_races_cannot_clear_old_measurement(roots):
    repository, control, output = roots
    with operation(repository) as lease, closing(WriterCoverage(repository, control, lease)) as first:
        a = first.begin('a', 'a', (control / 'tree',), route='fixture')
        a = first.closed(a, closure_ref='fixture:closed-a')
        captured = first.capture((control / 'tree',))
        with closing(WriterCoverage(repository, control, lease)) as second:
            a = second.reopen(a)
            before = state(first)
            with pytest.raises(CoverageChanged, match='generation changed'):
                first.settle(captured, measurement_ref='fixture:stale-after-reopen')
            assert state(first) == before
            a = second.closed(a, closure_ref='fixture:closed-after-reopen')
            captured = first.capture((control / 'tree',))
            second.invalidate(control / 'tree', key='legacy-launch:one', reason='uncovered legacy launch')
            with pytest.raises(CoverageChanged, match='generation changed'):
                first.settle(captured, measurement_ref='fixture:stale-after-invalidation')
            assert state(first)[0][3] == 'closed'
            assert rows(first.path, 'SELECT reason FROM wc_barriers WHERE key=?',
                        ('legacy-launch:one',)) == [('uncovered legacy launch',)]
            with pytest.raises(CoverageChanged, match='different affected scope'):
                second.invalidate(control / 'other-tree', key='legacy-launch:one', reason='must not erase first scope')
            assert rows(first.path, 'SELECT scope FROM wc_barriers WHERE key=?',
                        ('legacy-launch:one',)) == [(str(control / 'tree'),)]
            refreshed = first.capture((control / 'tree',))
            first.settle(refreshed, measurement_ref='fixture:fresh-registration-measurement')
            assert first.pending()['reuse_enabled'] is False
            # Registration settlement has no authority over legacy barriers.
            assert rows(first.path, 'SELECT reason FROM wc_barriers WHERE key=?',
                        ('legacy-launch:one',)) == [('uncovered legacy launch',)]


def test_unmediated_legacy_effect_never_acquires_certified_coverage(roots):
    repository, control, output = roots
    member = control / 'legacy'
    member.write_bytes(b'old')
    with operation(repository) as lease, closing(WriterCoverage(repository, control, lease)) as coverage:
        parent_before = control.stat()
        # This route deliberately bypasses registration and preserves membership.
        # The test asserts uncertified state, never claims bypass detection.
        member.write_bytes(b'uncovered in-place allocation' * 4096)
        os.utime(control, ns=(parent_before.st_atime_ns, parent_before.st_mtime_ns))
        assert coverage.pending()['dirty'] == 0
        assert coverage.pending()['reuse_enabled'] is False
        barriers = rows(coverage.path, 'SELECT scope,reason FROM wc_barriers')
        assert any(scope == str(control) and 'not yet mediated' in reason for scope, reason in barriers)
        assert coverage.capture((control,)).registrations == ()
        with pytest.raises(CoverageChanged, match='omits/changes'):
            coverage.settle(coverage.capture((control,)), measurement_ref='fixture:false-clean-domain')


def test_process_loss_preserves_completed_intent_and_new_operator_can_continue(roots):
    repository, control, output = roots
    program = '''
import os, sys
from lattice.allocation_coverage import WriterCoverage
from lattice.repository_operation import OperationLease
repository,control,descriptor=sys.argv[1:]
lease=OperationLease.inherited(repository,int(descriptor))
coverage=WriterCoverage(repository,control,lease)
coverage.begin('lost-child','child-token',(control,),route='fixture-child')
os._exit(23)
'''
    with operation(repository) as lease, closing(WriterCoverage(repository, control, lease)) as parent:
        earlier = parent.begin('earlier', 'earlier-token', (control / 'earlier',), route='fixture')
        result = subprocess.run([sys.executable, '-B', '-c', program, str(repository), str(control), str(lease.fd)],
            pass_fds=(lease.fd,), capture_output=True, text=True, timeout=5)
        assert result.returncode == 23, result.stderr
        assert [(row[0], row[3]) for row in state(parent)] == [
            ('child-token', 'active'), ('earlier-token', 'active')]
        assert parent.pending(limit=1)['has_more'] is True
        cursor = parent.pending(limit=1)['next_cursor']
        assert parent.pending(after=cursor, limit=1)['has_more'] is False
    # Release and acquire a NEW repository description. No old process handle
    # or Python object is needed to inspect/resume completed intent.
    with operation(repository) as lease, closing(WriterCoverage(repository, control, lease)) as replacement:
        old = state(replacement)
        assert len(old) == replacement.pending()['dirty'] == 2
        for token, owner, revision, _ in old:
            replacement.closed(Registration(owner, token, revision), closure_ref='fixture:external-quiescence:' + token)
        captured = replacement.capture((control,))
        replacement.settle(captured, measurement_ref='fixture:independent-control-measurement')
        assert replacement.pending()['active'] == replacement.pending()['dirty'] == 0
        assert [row[3] for row in state(replacement)] == ['settled', 'settled']
        assert replacement.pending()['reuse_enabled'] is False


def test_settled_intent_cannot_prune_legacy_recurring_coverage_or_rebase_charges(roots):
    """The sealed production baseline failed later at recurring directories.

    Intent settlement alone must never bypass that check or reinterpret its
    charged ledger. A future qualified retirement implementation needs its own
    population-scaling oracle; this check protects the legacy fallback here.
    """
    repository, control, output = roots
    with operation(repository) as lease, closing(AllocationLedger(
            control / 'legacy-ledger', roots={repository: 'native-repository'},
            execution='legacy-lineage', lease=lease, repository=repository)) as ledger:
        while not ledger.inventory_step():
            pass
        original_baseline = ledger.baseline
        (repository / 'retained').write_bytes(b'planted growth' * 4096)
        ledger._record(repository / 'retained', 'native-repository')
        ledger.db.commit()
        before = rows(ledger.home / 'ledger.sqlite3', 'SELECT * FROM growth')
        membership = rows(ledger.home / 'ledger.sqlite3', 'SELECT path,recurring,scanned FROM dirs')
        assert before and membership and all(row[1] == 1 for row in membership)
        with closing(WriterCoverage(repository, control, lease)) as coverage:
            token = coverage.begin('fixture-closed', 'closed', (repository,), route='fixture')
            coverage.closed(token, closure_ref='fixture:independent-closure')
            captured = coverage.capture((repository,))
            coverage.settle(captured, measurement_ref='fixture:independent-measurement')
            result = coverage.pending()
            assert result['dirty'] == 0
            assert result['reuse_enabled'] is result['recurring_pruning_enabled'] is False
        assert ledger.get('baseline') == original_baseline
        assert rows(ledger.home / 'ledger.sqlite3', 'SELECT * FROM growth') == before
        assert rows(ledger.home / 'ledger.sqlite3', 'SELECT path,recurring,scanned FROM dirs') == membership
