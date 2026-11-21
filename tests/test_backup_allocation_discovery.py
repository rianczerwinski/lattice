"""Portable discovery and original-clock regressions; no native dispatch.

Expected inode charges come from independent filesystem metadata. Synthetic
descriptor evidence exercises the ledger consumer, not the native observer.
"""
import json
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from lattice import backup_allocation as allocation, snapshot_index
from lattice import snapshot_repository as repository
from lattice.snapshot_index import JobResources, SnapshotResourceRefusal
from lattice.file_birth import lstat as allocation_lstat
from test_backup_allocation import ledger_factory, seal
from test_backup_allocation_contention import peer_lock, clock_during_wait


@pytest.fixture(autouse=True)
def forbid_native_dispatch(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail('discovery fixture attempted native dispatch')
    monkeypatch.setattr(allocation.subprocess, 'Popen', forbidden)
    monkeypatch.setattr(allocation.subprocess, 'run', forbidden)
    monkeypatch.setattr(allocation, 'native_unlinked', forbidden)


def amount(path):
    info = path.stat()
    return max(info.st_size, info.st_blocks * 512)


def charge(ledger, path):
    info = allocation_lstat(path)
    row = ledger.db.execute('SELECT amount FROM growth WHERE dev=? AND ino=? AND birth=?',
                            (info.st_dev, info.st_ino, allocation.birth(info))).fetchone()
    return None if row is None else row[0]


def evidence(pgid, started, finished=None):
    return {'state':'observed-open-unlinked', 'pgid':pgid, 'coverage':'complete',
            'reference_coverage':'lsof-unlinked-cross-check', 'processes':[], 'files':[],
            'started_monotonic':started, 'finished_monotonic':started if finished is None else finished}


def frozen_clock(monkeypatch, now):
    clock = SimpleNamespace(monotonic=lambda: now[0], sleep=lambda _: None)
    monkeypatch.setattr(allocation, 'time', clock)
    monkeypatch.setattr(snapshot_index, 'time', clock)


def test_repository_temp_growth_and_final_replacement(ledger_factory):
    f = ledger_factory
    ledger = f.open()
    seal(ledger)
    temporary = f.repository / 'pack-tmp-123'
    temporary.write_bytes(b't' * 8192)
    ledger.sample()
    before = amount(temporary)
    directory_signature = allocation.signature(f.repository.stat())
    temporary.write_bytes(b't' * 32768)
    assert allocation.signature(f.repository.stat()) == directory_signature
    ledger.sample()
    assert charge(ledger, temporary) == amount(temporary) > before
    final = f.repository / 'pack'
    temporary.rename(final)
    ledger.sample()
    old = final.stat().st_ino
    replacement = f.repository / 'replacement-tmp-456'
    replacement.write_bytes(b'n' * 65536)
    os.replace(replacement, final)
    assert final.stat().st_ino != old
    # This completed file exists at the next sample but was never a live watch.
    completed = f.repository / 'closed-before-sample'
    completed.write_bytes(b'c' * 16384)
    ledger.sample()
    assert charge(ledger, final) == amount(final)
    assert charge(ledger, completed) == amount(completed)
    assert ledger.db.execute('SELECT mutable FROM files WHERE path=?', (str(temporary),)).fetchone() == (0,)


def test_existing_baseline_temp_upgrade_preserves_credit(ledger_factory):
    f = ledger_factory
    temporary = f.repository / 'existing-tmp-123'
    temporary.write_bytes(b'b' * 8192)
    baseline_amount = amount(temporary)
    ledger = f.open()
    seal(ledger)
    baseline = ledger.baseline
    # Represent the predecessor's persisted schema and discovery state. No source
    # identity or admitted baseline is changed by this format-upgrade fixture.
    ledger.db.execute('UPDATE files SET mutable=0 WHERE path=?', (str(temporary),))
    ledger.db.execute("DELETE FROM state WHERE k='repository-temp-discovery'")
    ledger.db.execute('DROP INDEX recurring_directories')
    ledger.db.execute('DROP INDEX recurring_pages')
    ledger.db.execute('ALTER TABLE dirs DROP COLUMN recurring')
    f.close(ledger)
    temporary.write_bytes(b'b' * 49152)
    resumed = f.open()
    assert resumed.baseline == baseline
    assert resumed.db.execute('SELECT count(*) FROM dirs WHERE recurring!=1').fetchone() == (0,)
    resumed.sample()
    assert charge(resumed, temporary) == amount(temporary) - baseline_amount
    assert resumed.db.execute('SELECT base FROM files WHERE path=?', (str(temporary),)).fetchone() == (baseline_amount,)


def test_legacy_unresolved_home_survives_settle_and_reopen(ledger_factory):
    f = ledger_factory
    ledger = f.open()
    seal(ledger)
    home = f.control / 'native-legacy'
    home.mkdir()
    member = home / 'readback'
    member.write_bytes(b'r' * 8192)
    observer = lambda pgid, home: evidence(pgid, allocation.time.monotonic())
    ledger.native_observer = observer
    ledger.native_started(123, home, pgid=456)
    registration = ledger.get('native:123')
    ledger.settle(home)
    ledger.sample(native_observer=observer)
    assert ledger.get('watch:' + str(home)) is None
    f.close(ledger)
    member.write_bytes(b'r' * 49152)
    resumed = f.open()
    resumed.sample(native_observer=observer)
    assert charge(resumed, member) == amount(member)
    assert resumed.get('native:123') == registration
    # This unit must never retire registrations or synthesize command history.
    assert resumed.db.execute('SELECT count(*) FROM command_history').fetchone() == (0,)


def test_changed_directory_fence_restarts_before_complete(ledger_factory, monkeypatch):
    f = ledger_factory
    ledger = f.open()
    seal(ledger)
    first = f.repository / 'first'
    first.write_bytes(b'a' * 8192)
    row = ledger.db.execute('SELECT path,domain,dev,ino,mtime,ctime,offset,skipped FROM dirs WHERE path=?',
                            (str(f.repository),)).fetchone()
    planted = f.repository / 'during-page'
    original = os.scandir
    class Changing:
        def __init__(self, path):
            self.entries = original(path)
        def __enter__(self):
            def sequence():
                for child in self.entries:
                    yield child
                    planted.write_bytes(b'p' * 16384)
            return sequence()
        def __exit__(self, *args):
            self.entries.close()
    with monkeypatch.context() as scoped:
        scoped.setattr(os, 'scandir', Changing)
        assert not ledger._page(row, baseline=False, deadline=allocation.time.monotonic() + 1)
    assert ledger.db.execute('SELECT scanned,offset,skipped FROM dirs WHERE path=?', (str(f.repository),)).fetchone() == (0,0,0)
    ledger.sample()
    assert charge(ledger, planted) == amount(planted)


def test_changed_bucket_budget_refuses_and_resumes(ledger_factory):
    f = ledger_factory
    ledger = f.open()
    seal(ledger)
    files = [f.repository / ('new-' + str(i)) for i in range(48)]
    for path in files:
        path.write_bytes(b'x' * 8192)
    # Isolate aggregate member accounting from the independent inventory page
    # bound, so omitting member charges cannot pass by exhausting tiny pages.
    ledger.max_entries = 8192
    ledger.max_sample_entries = 24
    with pytest.raises(SnapshotResourceRefusal, match='work bound'):
        ledger.tick(force=True)
    assert ledger.last is None
    published = json.loads(ledger.observation_path.read_text())
    assert published['state'] == 'unavailable'
    assert not published['sampling_work']['complete']
    assert published['sampling_work']['refusals'] == 1
    assert published['sampling_work']['stage'] == 'membership-entries'
    assert published['sampling_work']['pending_directory'] is not None
    ledger.max_sample_entries = 8192
    ledger.tick(force=True)
    assert all(charge(ledger, path) == amount(path) for path in files)


def test_outer_wait_is_part_of_published_observation(ledger_factory, monkeypatch):
    ledger = ledger_factory.open()
    seal(ledger)
    with peer_lock(ledger) as peer, monkeypatch.context() as scoped:
        def release(count):
            if count == 3:
                import fcntl
                fcntl.flock(peer, fcntl.LOCK_UN)
        now, sleeps = clock_during_wait(scoped, release)
        began = now[0]
        ledger.tick(force=True)
        assert len(sleeps) == 3
        assert ledger.last['started_monotonic'] == began
        assert json.loads(ledger.observation_path.read_text())['started_monotonic'] == began


@pytest.mark.parametrize('delay', [1.5, 3.0])
def test_outer_resource_sample_keeps_original_clock(ledger_factory, monkeypatch, delay):
    f = ledger_factory
    ledger = f.open()
    seal(ledger)
    path = f.control / 'resource.sqlite3'
    path.write_bytes(b'r' * 8192)
    resources = JobResources(max_spool_bytes=2**20)
    resources.register(path, sqlite=True)
    ledger.resources = resources
    now = [100.0]
    original = Path.stat
    def delayed(target, *args, **kwargs):
        if target == path:
            now[0] += delay
        return original(target, *args, **kwargs)
    with monkeypatch.context() as scoped, ledger.activate():
        frozen_clock(scoped, now)
        scoped.setattr(Path, 'stat', delayed)
        if delay == 1.5:
            resources.sample()
            assert resources.observed_start == 100.0
            assert ledger.last['started_monotonic'] == 100.0
            assert ledger.last['finished_monotonic'] == 103.0
        else:
            with pytest.raises(SnapshotResourceRefusal, match='stale'):
                resources.sample()
            assert resources.observed_start is None
            assert ledger.last is None


@pytest.mark.parametrize('source', ['resource', 'peer', 'descriptor'])
def test_older_evidence_cannot_be_reaged(ledger_factory, monkeypatch, source):
    f = ledger_factory
    ledger = f.open()
    seal(ledger)
    observer = None
    if source == 'descriptor':
        ledger.native_observer = lambda pgid, home: evidence(pgid, allocation.time.monotonic())
        ledger.native_started(123, f.control, pgid=456)
        observer = lambda pgid, home: evidence(pgid, 94.0, 100.0)
    elif source == 'resource':
        resources = JobResources(max_spool_bytes=2**20)
        resources.observed_start, resources.last_sample = 94.0, 100.0
        monkeypatch.setattr(resources, 'sample', lambda: None)
        ledger.resources = resources
    else:
        ledger.required_peer = (987, 94.0)
        ledger.put('resources:987', json.dumps({'started_monotonic':94.0, 'sampled_monotonic':100.0}))
    with monkeypatch.context() as scoped:
        frozen_clock(scoped, [100.0])
        with pytest.raises((OSError, SnapshotResourceRefusal), match='stale|incomplete'):
            ledger.sample(native_observer=observer, resources=ledger.resources)
        assert ledger.last is None


def test_publication_delay_cannot_publish_fresh_success(ledger_factory, monkeypatch):
    ledger = ledger_factory.open()
    seal(ledger)
    now, delayed = [100.0], [False]
    original = os.fsync
    def slow(fd):
        original(fd)
        if not delayed[0]:
            now[0] += 6.0
            delayed[0] = True
    with monkeypatch.context() as scoped:
        frozen_clock(scoped, now)
        scoped.setattr(os, 'fsync', slow)
        with pytest.raises(SnapshotResourceRefusal, match='stale'):
            ledger.tick(force=True)
        assert ledger.last is None
        assert not ledger.publishing
        assert json.loads(ledger.observation_path.read_text())['state'] == 'unavailable'


def test_readback_staging_and_sidecars_remain_covered(ledger_factory):
    f = ledger_factory
    ledger = f.open()
    seal(ledger)
    readback = f.control / 'readback-fixture'
    stage = f.control / 'batch' / 'stage'
    stage.mkdir(parents=True)
    readback.mkdir()
    member = readback / 'member'
    with ledger.activate():
        ledger.watch(readback, tree=True)
        member.write_bytes(b'r' * 8192)
        resources = JobResources(max_spool_bytes=2**20)
        paths = resources.register(f.control / 'metadata.sqlite3', sqlite=True)
        for path in paths:
            path.write_bytes(b's' * 8192)
        ledger.resources = resources
        def broken(out):
            out.write(b'i' * 16384)
            raise RuntimeError('planted incomplete stage')
        with pytest.raises(RuntimeError, match='incomplete stage'):
            repository.stage_verified(stage / 'member', ('0' * 64, 16384), broken, check=lambda: None)
        ledger.sample(resources=resources)
        incomplete, = (stage / '.staging-candidates').iterdir()
        for path in [member, incomplete, *paths]:
            assert charge(ledger, path) == amount(path)
        # Registered trees remain mutable through in-place growth with no
        # directory signature change. A partial stage is never retired here.
        signature = allocation.signature(stage.stat())
        incomplete.write_bytes(b'i' * 49152)
        assert allocation.signature(stage.stat()) == signature
        ledger.sample(resources=resources)
        assert charge(ledger, incomplete) == amount(incomplete)


def test_resource_population_refuses_before_unbounded_sampler(ledger_factory, monkeypatch):
    f = ledger_factory
    ledger = f.open()
    seal(ledger)
    resources = JobResources(max_spool_bytes=2**20)
    for i in range(8):
        resources.register(f.control / ('db-' + str(i)), sqlite=True)
    ledger.max_sample_entries = 24
    with monkeypatch.context() as scoped:
        def forbidden():
            pytest.fail('over-bound resource population reached its sampler')
        scoped.setattr(resources, 'sample', forbidden)
        with pytest.raises(SnapshotResourceRefusal, match='resource-paths'):
            ledger.sample(resources=resources)
    assert not ledger.sampling_work['complete']
    ledger.max_sample_entries = 8192
    assert ledger.sample(resources=resources)['state'] == 'complete'


def test_settlement_bound_retains_watch_until_complete(ledger_factory):
    f = ledger_factory
    ledger = f.open()
    seal(ledger)
    root = f.control / 'settling'
    root.mkdir()
    members = [root / str(i) for i in range(10)]
    for member in members:
        member.write_bytes(b's' * 8192)
    ledger.watch(root, tree=True)
    ledger.sample()
    before = ledger.last['domains']['control']['positive_growth_bytes']
    ledger.max_sample_entries = 8
    with pytest.raises(SnapshotResourceRefusal, match='settlement work bound'):
        ledger.settle(root)
    ledger._flush()
    assert ledger.get('watch:' + str(root)) is not None
    ledger.max_sample_entries = 8192
    ledger.settle(root)
    ledger.sample()
    assert ledger.get('watch:' + str(root)) is None
    assert ledger.last['domains']['control']['positive_growth_bytes'] >= before
    assert all(charge(ledger, member) == amount(member) for member in members)


def test_native_diagnostics_written_after_discovery_are_charged(ledger_factory):
    f = ledger_factory
    ledger = f.open()
    seal(ledger)
    home = f.control / 'native-diagnostic'
    home.mkdir()
    ledger.native_observer = lambda pgid, home: evidence(pgid, allocation.time.monotonic())
    ledger.native_started(123, home, pgid=456)
    def observer(pgid, home):
        (home / 'allocation-lsof.out').write_bytes(b'd' * 32768)
        (home / 'allocation-lsof.err').write_bytes(b'e' * 8192)
        return evidence(pgid, allocation.time.monotonic())
    ledger.sample(native_observer=observer)
    for name in ('allocation-lsof.out', 'allocation-lsof.err'):
        path = home / name
        assert charge(ledger, path) == amount(path)


@pytest.mark.parametrize('absent', [False, True])
def test_legacy_owned_settlement_keeps_original_authority(ledger_factory, monkeypatch, absent):
    f = ledger_factory
    ledger = f.open()
    seal(ledger)
    home = f.control / 'native-owned'
    home.mkdir()
    member = home / 'member'
    member.write_bytes(b'w' * 8192)
    ledger.native_observer = lambda pgid, home: evidence(pgid, allocation.time.monotonic())
    ledger.native_started(123, home, pgid=456)
    queried = []
    def absence(pgid):
        queried.append(pgid)
        if not absent:
            raise OSError('planted retained descendant')
    monkeypatch.setattr(allocation, 'native_group_absent', absence)
    if absent:
        ledger.native_finished(123, home)
        assert queried == [456, 456]
        assert ledger.get('native:123') is None
    else:
        with pytest.raises(OSError, match='retained descendant'):
            ledger.native_finished(123, home)
        assert ledger.get('native:123') is not None
    assert charge(ledger, member) == amount(member)
