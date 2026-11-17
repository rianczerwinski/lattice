"""Deterministic R16 controls through actual ready/reentry boundaries.

Only the clock and the completion resource signal are planted. SQLite commits,
member observation, publication and original ledger limits remain real.
"""
from unittest.mock import patch

import pytest

import lattice.allocation_members as implementation
from lattice.allocation_members import MemberAccounting
from lattice.snapshot_index import SnapshotResourceRefusal
from test_backup_capture_members import prepared, read


class Clock:
    def __init__(self):
        self.now = 100.0

    def monotonic(self):
        return self.now


class CompletionDelay:
    """Delay only a completion commit, after SQLite made its bytes durable."""
    def __init__(self, db, delay):
        self.db, self.delay, self.completing = db, delay, False
        self.calls = 0

    def __getattr__(self, name):
        return getattr(self.db, name)

    def execute(self, sql, args=()):
        result = self.db.execute(sql, args)
        if sql.startswith('UPDATE member_roots SET state=?,cursor=?'):
            self.completing = args[0] == 'closed'
        return result

    def commit(self):
        self.db.commit()
        if self.completing:
            self.completing = False
            self.calls += 1
            self.delay()


def retained(ledger):
    return {
        'baseline': ledger.baseline,
        'bases': read(ledger, 'SELECT domain,base FROM totals ORDER BY domain'),
        'file_bases': read(ledger, 'SELECT path,base FROM files ORDER BY path'),
        'growth': {tuple(row[:3]): row[3] for row in read(ledger, 'SELECT dev,ino,birth,amount FROM growth')},
        'totals': dict(read(ledger, 'SELECT domain,growth FROM totals')),
    }


def preserved(ledger, old):
    now = retained(ledger)
    assert now['baseline'] == old['baseline']
    assert now['bases'] == old['bases']
    assert now['file_bases'] == old['file_bases']
    assert all(now['growth'][key] >= amount for key, amount in old['growth'].items())
    assert all(now['totals'][key] >= amount for key, amount in old['totals'].items())
    return now


@pytest.mark.parametrize('point', ['observation', 'commit'])
@pytest.mark.parametrize('signal', ['freshness', 'resource'])
def test_delayed_final_acceptance_refuses_ready_and_reentry(prepared, point, signal):
    ledger, members, qualification, scratch, capture = prepared
    root = capture.staging
    temporary = capture.work / 'one'
    temporary.write_bytes(b'positive allocation stays charged')
    capture.publish_file(temporary, root / 'last', temporary.stat().st_size)
    assert ledger.freshness == 6
    assert ledger.max_sample_entries == 8192
    expected = retained(ledger)
    assert sum(expected['totals'].values()) > 0
    paths = [row[0] for row in read(ledger, 'SELECT path FROM member_paths WHERE scope=? ORDER BY path', (str(root),))]
    assert len(paths) == 2
    # A tighter preparatory page makes a real nonempty prior checkpoint with
    # two members. Restore PAGE=256 before every delayed final-page attempt.
    with patch.object(implementation, 'PAGE', 1):
        assert members.close_step(root) is False
    initial = read(ledger, 'SELECT token,revision,cursor FROM member_roots WHERE scope=?', (str(root),))[0]
    assert initial[2] == paths[0]
    assert implementation.PAGE == 256
    clock = Clock()
    exhausted = [False]
    visits = []
    injected = [0]
    original_check = ledger.check
    original_db = ledger.db
    original_observe = MemberAccounting._observe

    def delay():
        injected[0] += 1
        if signal == 'freshness':
            clock.now += 6  # Equality must refuse; no real six-second wait.
        else:
            exhausted[0] = True

    def check():
        original_check()
        if exhausted[0]:
            raise SnapshotResourceRefusal('capture closure resource planted')

    def observe(adapter, scope, path, *, verify=False):
        original_observe(adapter, scope, path, verify=verify)
        if verify:
            visits.append(str(path))
            if point == 'observation' and str(path) == paths[-1]:
                delay()

    proxy = CompletionDelay(original_db, delay if point == 'commit' else lambda: None)
    failure = 'capture closure page stale' if signal == 'freshness' else 'capture closure resource planted'
    try:
        ledger.db = proxy
        with patch.object(implementation, 'time', clock), patch.object(ledger, 'check', check), patch.object(MemberAccounting, '_observe', observe):
            # Recreate the adapter after each refusal: no in-memory acceptance
            # flag can hide a committed closed marker or replace the original base.
            for attempt in range(2):
                exhausted[0] = False
                observed_before = len(visits)
                injections_before = injected[0]
                members = MemberAccounting(ledger, qualification)
                state_before = read(ledger, 'SELECT state FROM member_roots WHERE scope=?', (str(root),))[0][0]
                with pytest.raises(SnapshotResourceRefusal, match=failure):
                    scratch.ready(root)
                assert visits[observed_before:] == (paths if state_before == 'closed' else paths[1:])
                assert injected[0] == injections_before + 1
                assert scratch.db.execute('SELECT ready FROM roots WHERE path=?', (scratch.relative(root),)).fetchone() == (0,)
                expected = preserved(ledger, expected)
                token, revision, state, cursor = read(ledger, 'SELECT token,revision,state,cursor FROM member_roots WHERE scope=?', (str(root),))[0]
                assert (token, revision) == initial[:2]
                assert cursor == (initial[2] if point == 'observation' else paths[-1])
                assert state == ('closing' if point == 'observation' else 'closed')
                # ready()'s refusal must also survive the actual reentry guard.
                exhausted[0] = False
                if point == 'observation':
                    with pytest.raises(OSError, match='finishing closure'):
                        members.reenter(root)
                else:
                    observed_before = len(visits)
                    with pytest.raises(SnapshotResourceRefusal, match=failure):
                        members.reenter(root)
                    assert visits[observed_before:] == paths
                assert read(ledger, 'SELECT revision FROM member_roots WHERE scope=?', (str(root),)) == [(initial[1],)]
                expected = preserved(ledger, expected)
    finally:
        ledger.db = original_db

    # With the planted delay removed, the same durable charges and cursor can
    # complete; repeated ready and qualified reopen remain usable.
    scratch.ready(root)
    assert read(ledger, 'SELECT state,cursor FROM member_roots WHERE scope=?', (str(root),)) == [('closed', paths[-1])]
    assert scratch.db.execute('SELECT ready FROM roots WHERE path=?', (scratch.relative(root),)).fetchone() == (1,)
    preserved(ledger, expected)
    scratch.ready(root)
    assert members.reenter(root) == initial[1] + 1
    preserved(ledger, expected)
