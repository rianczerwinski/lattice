"""Independent file/descriptor and interruption oracles for job resource wiring."""
import gzip
from functools import wraps
import subprocess
import sys
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import stat
import time
from datetime import datetime, timezone

import pytest

from lattice import snapshot, snapshot_capture as online, snapshot_reuse
from lattice.snapshot_index import JobResources, SnapshotCancelled, SnapshotIndex, SnapshotResourceRefusal


def source(tmp_path, count=3):
    root = tmp_path / 'source'
    root.mkdir()
    with sqlite3.connect(root / 'lattice.sqlite3') as db:
        db.execute('CREATE TABLE fixture(n INTEGER)')
        db.execute('INSERT INTO fixture VALUES(1)')
    (root / 'model-runs').mkdir()
    for n in range(count):
        (root / 'model-runs' / str(n)).write_bytes(bytes([n % 256]))
    return root


def job(tmp_path, **kwargs):
    home = tmp_path / 'spools'
    home.mkdir(exist_ok=True)
    return JobResources(directory=home, max_spool_bytes=kwargs.pop('max_spool_bytes', 64 * 1024 * 1024), **kwargs)


def clean_descriptor_process(check):
    """Keep pytest capture allocations out of tiny process-wide disk budgets."""
    @wraps(check)
    def isolated(tmp_path):
        bootstrap = (
            "import runpy,sys; from pathlib import Path; "
            "source=Path(sys.argv[1]); sys.path.insert(0,str(source.parents[1])); "
            "namespace=runpy.run_path(str(source)); "
            "namespace[sys.argv[2]].__wrapped__(Path(sys.argv[3]))"
        )
        result = subprocess.run(
            [sys.executable, "-I", "-B", "-c", bootstrap, __file__, check.__name__, str(tmp_path)],
            stdin=subprocess.DEVNULL, capture_output=True, close_fds=True, timeout=60,
        )
        (tmp_path / "resource-child.stdout").write_bytes(result.stdout)
        (tmp_path / "resource-child.stderr").write_bytes(result.stderr)
        assert result.returncode == 0, result.stderr.decode(errors="replace")
    return isolated


@pytest.mark.oracle
@clean_descriptor_process
def test_spool_refusal_retains_measurement_after_cleanup_and_later_sampling(tmp_path):
    import tempfile

    resources = job(tmp_path, max_spool_bytes=1)
    known = tmp_path / 'known'
    known.write_bytes(b'k' * 8192)
    resources.register(known)
    resources.retained_work_bytes = 41
    with tempfile.TemporaryFile() as anonymous:
        anonymous.write(b'a' * 32768)
        anonymous.flush()
        known_stat, anonymous_stat = known.stat(), os.fstat(anonymous.fileno())
        assert anonymous_stat.st_nlink == 0
        expected = (41 + max(known_stat.st_size, known_stat.st_blocks * 512)
                    + max(anonymous_stat.st_size, anonymous_stat.st_blocks * 512))
        with pytest.raises(SnapshotResourceRefusal) as refusal:
            resources.poll(force=True)
        original = refusal.value.resource_observation
        assert original['charged_bytes'] == expected
        assert original['max_spool_bytes'] == 1
        assert original['known_file_bytes'] == known_stat.st_size
        assert original['known_allocated_bytes'] == known_stat.st_blocks * 512
        assert original['anonymous_file_bytes'] == anonymous_stat.st_size
        assert original['anonymous_allocated_bytes'] == anonymous_stat.st_blocks * 512
        assert original['retained_work_file_bytes'] == 41
        assert original['refused'] == 1 and original['samples'] == 1
        assert original['anonymous_observation_error'] is None
        assert 'process-wide' in original['anonymous_basis']
        assert original['hard_total_job_cap'] is False
        encoded = str(refusal.value).split('; resource_observation=', 1)[1]
        assert json.loads(encoded) == original
    known.unlink()
    resources.unregister([known])
    resources.retained_work_bytes = 0
    resources.max_spool_bytes = 1024 * 1024
    resources.poll(force=True)
    assert resources.metrics()['charged_bytes'] == 0
    assert original['charged_bytes'] == expected
    assert json.loads(encoded) == original


@pytest.mark.contract
@clean_descriptor_process
def test_preparation_refusal_keeps_sample_in_wrapped_error(tmp_path):
    import tempfile
    from lattice.migration_permit import PreparationDeferred, PreparationLimits, preparation_scope

    with tempfile.TemporaryFile() as anonymous:
        anonymous.write(b'a' * 8192)
        anonymous.flush()
        actual = os.fstat(anonymous.fileno())
        expected = max(actual.st_size, actual.st_blocks * 512)
        with pytest.raises(PreparationDeferred) as refusal:
            with preparation_scope(PreparationLimits(spool_bytes=1)):
                pytest.fail('resource refusal must precede preparation work')
    original = refusal.value.__cause__
    assert isinstance(original, SnapshotResourceRefusal)
    assert original.resource_observation['charged_bytes'] == expected
    assert original.resource_observation['max_spool_bytes'] == 1
    assert str(refusal.value) == str(original)
    retained = json.loads(str(refusal.value).split('; resource_observation=', 1)[1])
    assert retained == original.resource_observation


@pytest.mark.oracle
@clean_descriptor_process
def test_nested_spools_share_budget_and_refuse_real_growth(tmp_path):
    resources = job(tmp_path, max_spool_bytes=220 * 1024)
    with resources.activate(), SnapshotIndex() as outer, SnapshotIndex() as inner:
        for index in (outer, inner):
            assert Path(index._temporary.name).is_relative_to(resources.directory)
            index.connection.execute('PRAGMA cache_size=1')
            index.connection.execute('CREATE TABLE growth(value BLOB)')
        initial = sum(p.stat().st_size for p in resources.paths if p.exists())
        assert initial > 0
        completed = 0
        with pytest.raises(SnapshotResourceRefusal, match='known/anonymous spool'):
            for n in range(40):
                (outer if n % 2 else inner).connection.execute('INSERT INTO growth VALUES(?)', (b'x' * 16384,))
                completed += 1
                resources.poll(force=True)
        # Independent file-stat sum: neither one database alone exceeds the
        # budget when the aggregate guard refuses the two nested allocations.
        sizes = [p.stat().st_size for p in resources.paths if p.exists()]
        assert sum(sizes) > initial and completed < 40
        assert max(sizes) < resources.max_spool_bytes
        assert resources.refused > 0
    assert resources.opened == resources.closed == 2 and not resources.paths


@pytest.mark.oracle
@clean_descriptor_process
def test_single_statement_page_guard_refuses_before_large_disk_growth(tmp_path):
    resources = job(tmp_path, max_spool_bytes=96 * 1024)
    with resources.activate(), SnapshotIndex() as index:
        index.connection.execute('CREATE TABLE growth(value BLOB)')
        with pytest.raises(SnapshotResourceRefusal, match='SQLite page/disk'):
            index.connection.execute('INSERT INTO growth VALUES(zeroblob(1048576))')
        # Independent stat, not the callback's estimate or producer flag.
        assert (Path(index._temporary.name) / 'work.sqlite3').stat().st_size <= 96 * 1024


@pytest.mark.oracle
@clean_descriptor_process
def test_sqlite_sort_spill_is_observed_outside_main_pages(tmp_path):
    resources = job(tmp_path)
    with resources.activate(), SnapshotIndex() as index:
        db = index.connection
        db.execute('PRAGMA cache_size=10')
        db.execute('PRAGMA temp.cache_size=10')
        db.execute('CREATE TABLE growth(value TEXT)')
        db.executemany('INSERT INTO growth VALUES(?)', ((str(n).zfill(8) + 'z' * 1000,) for n in range(6000)))
        db.commit()
        cursor = db.execute('SELECT value FROM growth ORDER BY substr(value,2) DESC')
        resources.poll(force=True)
        observed = []
        with os.scandir('/dev/fd') as entries:
            for entry in entries:
                try:
                    fd = int(entry.name)
                    info = os.fstat(fd)
                except (ValueError, OSError):
                    continue
                if fd >= 3 and stat.S_ISREG(info.st_mode) and info.st_nlink == 0:
                    observed.append(info)
        assert observed, 'installed SQLite must actually exercise disk spill'
        expected = sum(s.st_size for s in {(s.st_dev, s.st_ino): s for s in observed}.values())
        assert resources.anonymous_bytes == expected > 6 * 1024 * 1024
        main_pages = db.execute('PRAGMA page_count').fetchone()[0] * db.execute('PRAGMA page_size').fetchone()[0]
        assert main_pages < resources.known_bytes + resources.anonymous_bytes
        assert all(row[1] in {'main', 'temp'} for row in db.execute('PRAGMA database_list'))
        resources.max_spool_bytes = resources.known_bytes + 1024
        with pytest.raises(SnapshotResourceRefusal, match='anonymous spool'):
            resources.poll(force=True)
        cursor.close()
    metrics = resources.metrics()
    assert metrics['hard_total_job_cap'] is False
    assert metrics['copy_allocation']['incremental_physical_bytes'] is None


@pytest.mark.oracle
def test_sql_progress_cancellation_preserves_typed_reason(tmp_path):
    resources = job(tmp_path)
    with resources.activate(), SnapshotIndex() as index:
        calls = 0
        def cancelled():
            nonlocal calls
            calls += 1
            return calls > 20
        resources.cancel = cancelled
        with pytest.raises(SnapshotCancelled, match='completed units retained'):
            index.connection.execute('WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<1000000) SELECT sum(x) FROM n').fetchone()
        assert calls > 20 and resources.cancelled == 1
        # The progress callback's original exception, not bare SQLITE_INTERRUPT.
        assert resources.pending_error is None


@pytest.mark.oracle
def test_validation_cancellation_reaches_nested_inventory(tmp_path):
    root = source(tmp_path, count=40)
    final = online.create_online_snapshot(root, reason='resources')
    resources = job(tmp_path)
    polls = 0
    def cancelled():
        nonlocal polls
        if resources.opened >= 2:
            polls += 1
        return polls >= 30
    resources.cancel = cancelled
    with pytest.raises(SnapshotCancelled):
        online.verify_online_snapshot(final, resources=resources)
    assert resources.opened >= 2 and resources.opened == resources.closed
    assert (final / 'snapshot.json').is_file()


@pytest.mark.oracle
def test_reuse_cancellation_inside_decompression_is_not_skipped(tmp_path, monkeypatch):
    raw = b'finite database bytes' * 100000
    captured = tmp_path / 'sealed'
    captured.write_bytes(raw)
    previous = tmp_path / 'history' / 'one'
    previous.mkdir(parents=True)
    (previous / 'lattice.sqlite3.gz').write_bytes(gzip.compress(raw))
    descriptor = {'path': 'lattice.sqlite3.gz', 'encoding': 'gzip',
                  'sha256': hashlib.sha256(raw).hexdigest(), 'byte_count': len(raw)}
    (previous / 'snapshot.json').write_text(json.dumps({'database': descriptor}))
    resources = job(tmp_path)
    cancel = False
    read = gzip.GzipFile.read
    def interrupt_read(*args, **kwargs):
        nonlocal cancel
        block = read(*args, **kwargs)
        cancel = True
        return block
    monkeypatch.setattr(gzip.GzipFile, 'read', interrupt_read)
    resources.cancel = lambda: cancel
    copies = []
    with resources.activate(), pytest.raises(SnapshotCancelled):
        snapshot_reuse.reuse_database(captured, tmp_path / 'destination', previous.parent,
            source_identity=lambda p: (hashlib.sha256(p.read_bytes()).hexdigest(), p.stat().st_size),
            copy_file=lambda *args: copies.append(args))
    assert not copies and resources.cancelled > 0


@pytest.mark.oracle
@pytest.mark.parametrize('clones', [False, True])
def test_copy_allocation_distinguishes_fallback_and_clone(tmp_path, monkeypatch, clones):
    original = tmp_path / 'original'
    raw = b'independent finite extent' * 1000
    original.write_bytes(raw)
    target = tmp_path / 'target'
    if not clones:
        monkeypatch.setattr(online, '_try_clone_extent', lambda *args: False)
    resources = job(tmp_path)
    with resources.activate(), resources.file(target):
        digest, count = online.copy_extent(original, target, online._identity(original.stat()), resources.poll)
    assert (digest, count) == (hashlib.sha256(raw).hexdigest(), len(raw))
    assert target.read_bytes() == raw
    metrics = resources.metrics()['copy_allocation']
    assert metrics['clone_files'] + metrics['fallback_files'] == 1
    if not clones:
        assert metrics['fallback_files'] == 1
        assert metrics['fallback_logical_bytes'] == len(raw)
        assert metrics['fallback_reported_blocks_bytes'] == target.stat().st_blocks * 512
    assert metrics['incremental_physical_bytes'] is None


@pytest.mark.oracle
@pytest.mark.parametrize('cause', ['cancel', 'deadline'])
def test_cancel_after_durable_batch_retains_same_generation_and_last_good(tmp_path, monkeypatch, cause):
    root = source(tmp_path)
    limits = online.CaptureLimits(checkpoint_files=1)
    good = online.create_online_snapshot(root, reason='resources', limits=limits)
    good_manifest = (good / 'snapshot.json').read_bytes()
    stop = False
    resources = job(tmp_path, max_spool_bytes=limits.max_spool_bytes, cancel=lambda: stop)
    checkpoint = online.Capture.barrier
    def after_checkpoint(capture):
        nonlocal stop
        checkpoint(capture)
        if capture.get('checkpoint') is not None:
            if cause == 'cancel':
                stop = True
            else:
                resources.deadline = time.monotonic() - 1
    monkeypatch.setattr(online.Capture, 'barrier', after_checkpoint)
    expected_error = SnapshotCancelled if cause == 'cancel' else SnapshotResourceRefusal
    with pytest.raises(expected_error):
        online.create_online_snapshot(root, reason='resources', limits=limits, resources=resources)
    work = next(p for p in (root / 'backups').glob('*.work') if
                json.loads((p / 'status.json').read_bytes()).get('failed'))
    staging = work.with_name(work.name[:-5])
    with sqlite3.connect(work / 'state.sqlite3') as db:
        completed = db.execute('SELECT path,sha256,byte_count FROM files WHERE completed_at IS NOT NULL').fetchall()
        meta = dict(db.execute('SELECT key,value FROM meta'))
    assert completed
    identities = {path: (staging / path).stat().st_ino for path, _, _ in completed}
    sealed = (staging / 'lattice.sqlite3').read_bytes()
    status = json.loads((work / 'status.json').read_bytes())
    assert status['failed']['type'] == expected_error.__name__
    assert status['latest_durable_checkpoint'] is not None
    monkeypatch.setattr(online.Capture, 'barrier', checkpoint)
    final = online.create_online_snapshot(root, reason='resources', limits=limits, resume=staging)
    assert (final / 'lattice.sqlite3').read_bytes() == sealed
    assert json.loads((final / 'snapshot.json').read_bytes())['generated_object']['artifact_id'] == json.loads(meta['artifact_id'])
    for path, digest, size in completed:
        assert (final / path).stat().st_ino == identities[path]
        assert hashlib.sha256((final / path).read_bytes()).hexdigest() == digest
        assert (final / path).stat().st_size == size
    assert (good / 'snapshot.json').read_bytes() == good_manifest


@pytest.mark.oracle
def test_transient_status_skips_flush_but_transition_remains_durable(tmp_path, monkeypatch):
    root = source(tmp_path)
    final = online.create_online_snapshot(root, reason='resources')
    work = next((root / 'backups').glob('*.work'))
    capture = online.Capture(root, root / 'backups', work.with_name(work.name[:-5]),
        online.CaptureLimits(), online.DEFAULT_LIMITS, 'resources', None)
    calls = []
    monkeypatch.setattr(online, 'sync_file', lambda fd: calls.append(('file', fd)))
    monkeypatch.setattr(online, 'sync_directory', lambda path: calls.append(('directory', path)))
    try:
        capture.status()
        assert not calls
        capture.status(durable=True)
        assert [kind for kind, _ in calls] == ['file', 'directory']
        assert (final / 'snapshot.json').is_file()
    finally:
        capture.db.close()


@pytest.mark.oracle
def test_seal_epoch_uses_backup_completion_and_survives_timezone_change(tmp_path, monkeypatch):
    root = source(tmp_path)
    start = time.time()
    original_hash = online._hash
    moved_clock = False
    def after_backup(path, check=None):
        nonlocal moved_clock
        if path.name.startswith('database-'):
            moved_clock = True
            monkeypatch.setattr(online.time, 'time', lambda: start + 3600)
        return original_hash(path, check)
    monkeypatch.setattr(online, '_hash', after_backup)
    final = online.create_online_snapshot(root, reason='resources')
    boundary = json.loads((final / 'snapshot.json').read_bytes())['capture']
    assert moved_clock and start <= boundary['sealed_epoch'] < start + 100
    expected = datetime.fromtimestamp(boundary['sealed_epoch'], timezone.utc)
    assert boundary['sealed_at_utc'] == expected.strftime('%Y%m%dT%H%M%SZ+00')
    old_tz = os.environ.get('TZ')
    try:
        for zone in ('UTC', 'Pacific/Honolulu', 'Asia/Kolkata'):
            os.environ['TZ'] = zone
            time.tzset()
            verified = online.verify_online_snapshot(final)
            assert verified['capture']['sealed_epoch'] == boundary['sealed_epoch']
            assert verified['capture']['sealed_at_utc'] == boundary['sealed_at_utc']
    finally:
        if old_tz is None:
            os.environ.pop('TZ', None)
        else:
            os.environ['TZ'] = old_tz
        time.tzset()


@pytest.mark.oracle
def test_missing_anonymous_observation_is_explicitly_unknown(tmp_path, monkeypatch):
    resources = job(tmp_path)
    scan = os.scandir
    def denied(path):
        if str(path) == '/dev/fd':
            raise PermissionError('planted unavailable descriptor observation')
        return scan(path)
    monkeypatch.setattr(os, 'scandir', denied)
    resources.poll(force=True)
    metrics = resources.metrics()
    assert metrics['anonymous_file_bytes'] is None
    assert metrics['anonymous_allocated_bytes'] is None
    assert 'unavailable' in metrics['anonymous_observation_error']
    assert metrics['hard_total_job_cap'] is False


@pytest.mark.oracle
def test_materialized_legacy_image_is_in_job_domain_and_accounted(tmp_path):
    raw = b'legacy materialization oracle' * 20000
    previous = tmp_path / 'legacy'
    previous.mkdir()
    (previous / 'lattice.sqlite3.gz').write_bytes(gzip.compress(raw))
    manifest = {'contract_version': 'LatticeBackup/4.0', 'database': {
        'path': 'lattice.sqlite3.gz', 'encoding': 'gzip', 'sha256': hashlib.sha256(raw).hexdigest(), 'byte_count': len(raw)}}
    resources = job(tmp_path)
    with resources.activate(), snapshot.materialized_snapshot_database(previous, manifest) as database:
        assert database.is_relative_to(resources.directory)
        assert database.read_bytes() == raw
        resources.poll(force=True)
        assert resources.known_bytes == len(raw)
        assert resources.metrics()['hard_total_job_cap'] is False


@pytest.mark.oracle
def test_hash_cancellation_uses_job_without_optional_check(tmp_path):
    path = tmp_path / 'large'
    raw = b'finite hash oracle' * 200000
    path.write_bytes(raw)
    resources = job(tmp_path)
    calls = 0
    def cancelled():
        nonlocal calls
        calls += 1
        return calls >= 3
    resources.cancel = cancelled
    with resources.activate(), pytest.raises(SnapshotCancelled):
        online._hash(path)
    assert calls == 3 and path.read_bytes() == raw


@pytest.mark.oracle
def test_capture_context_cleans_tracking_and_counts_external_temporary(tmp_path):
    root = source(tmp_path)
    resources = job(tmp_path)
    config = online.CaptureLimits(max_spool_bytes=resources.max_spool_bytes)
    online.create_online_snapshot(root, reason='resources', resources=resources, limits=config)
    assert resources.deadline is not None
    assert not resources.paths and resources.opened == resources.closed
    work = next((root / 'backups').glob('*.work'))
    with resources.activate():
        capture = online.Capture(root, root / 'backups', work.with_name(work.name[:-5]),
                                 config, online.DEFAULT_LIMITS, 'resources', None)
        paths = capture._status_paths
        try:
            baseline = capture.resource_bytes()[1]
            outside = tmp_path / 'registered-outside-index-domain'
            with resources.file(outside):
                outside.write_bytes(b'x' * 65536)
                assert capture.resource_bytes()[1] == baseline + outside.stat().st_size
                capture.status()
            status = json.loads((work / 'status.json').read_bytes())
            assert status['spool_bytes_complete'] is False
            assert status['staging_bytes_complete'] is False
        finally:
            capture.db.close()
            resources.unregister(paths)
    assert not resources.paths and resources.opened == resources.closed


@pytest.mark.oracle
def test_epoch_substitution_refuses_and_legacy_local_time_stays_unknown(tmp_path):
    root = source(tmp_path)
    final = online.create_online_snapshot(root, reason='resources')
    path = final / 'snapshot.json'
    original = json.loads(path.read_bytes())
    manifest = json.loads(path.read_bytes())
    manifest['capture']['sealed_epoch'] += 3600
    path.write_bytes(online.canonical_bytes(manifest))
    with pytest.raises(OSError, match='epoch/UTC differs'):
        online.verify_online_snapshot(final)
    # The old contract has only a local timestamp. No timezone is invented.
    for field in ('sealed_epoch', 'sealed_at_utc', 'sealed_clock_basis'):
        del original['capture'][field]
    path.write_bytes(online.canonical_bytes(original))
    verified = online.verify_online_snapshot(final)
    assert 'sealed_epoch' not in verified['capture']
    assert verified['capture']['sealed_at'] == original['capture']['sealed_at']


@pytest.mark.oracle
def test_constant_payload_file_growth_does_not_grow_tracking_registry(tmp_path, monkeypatch):
    observations = []
    for count in (8, 64):
        home = tmp_path / str(count)
        home.mkdir()
        root = source(home, count=count)
        for n in range(count):
            (root / 'model-runs' / str(n)).write_bytes(bytes([n]) * (65536 // count))
        resources = job(home)
        peak_paths = 0
        register = resources.register
        def observe(*args, **kwargs):
            nonlocal peak_paths
            result = register(*args, **kwargs)
            peak_paths = max(peak_paths, len(resources.paths))
            return result
        monkeypatch.setattr(resources, 'register', observe)
        started = time.monotonic()
        final = online.create_online_snapshot(root, reason='resources', resources=resources,
            limits=online.CaptureLimits(max_spool_bytes=resources.max_spool_bytes))
        elapsed = time.monotonic() - started
        actual = sum(p.stat().st_size for p in (final / 'model-runs').iterdir())
        assert actual == 65536
        assert resources.opened == resources.closed and not resources.paths
        observations.append({'files': count, 'payload_bytes': actual, 'peak_registered_paths': peak_paths,
                             'elapsed_seconds': elapsed, 'metrics': resources.metrics()})
    (tmp_path / 'growth.json').write_text(json.dumps(observations, indent=2) + '\n')
    assert observations[0]['peak_registered_paths'] == observations[1]['peak_registered_paths']
    assert observations[1]['peak_registered_paths'] <= 32


@pytest.mark.oracle
def test_writer_scopes_own_registration_and_transfer_published_and_failed_bytes(tmp_path):
    resources = job(tmp_path)
    capture = object.__new__(online.Capture)
    capture.resources = resources
    capture.temporary = None
    capture.work_extra_bytes = capture.payload_bytes = 0
    outer, inner, target = (tmp_path/name for name in ('outer', 'inner', 'published'))
    with resources.activate(), capture.working_file(outer):
        outer.write_bytes(b'outer' * 4096)
        with capture.working_file(inner):
            inner.write_bytes(b'inner' * 4096)
            assert {outer, inner} <= resources.paths.keys()
            # Diagnostic changes have no authority over either registration.
            capture.temporary = tmp_path/'diagnostic-only'
            resources.poll(force=True)
            assert resources.known_bytes == outer.stat().st_size + inner.stat().st_size
            capture.publish_file(inner, target, inner.stat().st_size)
            assert capture.payload_bytes == target.stat().st_size
            resources.poll(force=True)
            assert resources.known_bytes == outer.stat().st_size
        assert outer in resources.paths and inner not in resources.paths
        assert capture.temporary == outer
    assert not resources.paths and resources.opened == resources.closed == 2
    assert resources.retained_work_bytes == outer.stat().st_size
    assert capture.work_extra_bytes == outer.stat().st_size
    resources.poll(force=True)
    assert resources.known_bytes == 0
    assert target.read_bytes() == b'inner' * 4096


@pytest.mark.oracle
@pytest.mark.parametrize('boundary', ['open', 'append', 'publish'])
def test_projection_failure_closes_registration_and_retains_partial_bytes(tmp_path, monkeypatch, boundary):
    resources = job(tmp_path)
    capture = object.__new__(online.Capture)
    capture.resources, capture.temporary = resources, None
    capture.work_extra_bytes = capture.payload_bytes = 0
    capture.work, capture.staging = tmp_path/'work', tmp_path/'payload'
    capture.work.mkdir()
    capture.staging.mkdir()
    if boundary == 'open':
        original = Path.open
        def fail(path, *args, **kwargs):
            if path.name.startswith('projection-'):
                raise OSError('planted writer open refusal')
            return original(path, *args, **kwargs)
        monkeypatch.setattr(Path, 'open', fail)
    elif boundary == 'publish':
        def fail(*args):
            raise OSError('planted writer publication refusal')
        monkeypatch.setattr(capture, 'publish_file', fail)
    with resources.activate(), pytest.raises(OSError, match='planted writer'):
        projection = None
        try:
            projection = online._Projection('prefix/channel', capture)
            projection.append(b'independent accepted bytes')
            if boundary == 'append':
                raise OSError('planted writer append refusal')
            projection.finish()
        finally:
            if projection is not None:
                projection.close()
    assert not resources.paths and resources.opened == resources.closed == 1
    actual = sum(path.stat().st_size for path in capture.work.iterdir())
    assert capture.work_extra_bytes == resources.retained_work_bytes == actual
    assert actual == (0 if boundary == 'open' else len(b'independent accepted bytes'))
    assert capture.payload_bytes == 0 and capture.temporary is None
