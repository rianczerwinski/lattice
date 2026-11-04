"""Opened diagnostic versions must not substitute for sealed admission evidence."""
import hashlib
import json
import os
import threading

import pytest

from lattice import snapshot
from lattice import snapshot_capture as online
from lattice.execution.checkpoint import _atomic_json
from test_snapshot_active import provider
from test_snapshot_online import source, state, rewrite_stream, interrupted, UNIT_LIMITS


@pytest.mark.oracle
@pytest.mark.concurrency
@pytest.mark.parametrize('cloned', [True, False])
def test_checkpoint_replacements_preserve_opened_bytes_and_sealed_admissions(lattice_env, monkeypatch, cloned):
    env = lattice_env
    root = env['config'].data_root
    attempt, journal, expected, controls = provider(env)
    continuation = journal / 'continuation.json'
    _atomic_json(continuation, {'version': 'census'})
    initial = {name: online._identity((journal / name).stat()) for name in ('checkpoint.json', 'continuation.json')}
    request, finished = threading.Event(), threading.Event()
    writer_errors = []
    copied, opened = {}, {}
    def writer():
        try:
            assert request.wait(10)
            for name in initial:
                _atomic_json(journal / name, {'version': 'after-census', 'name': name})
                copied[name] = (journal / name).read_bytes()
                opened[name] = online._identity((journal / name).stat())
        except BaseException as error:
            writer_errors.append(error)
        finally:
            finished.set()
    thread = threading.Thread(target=writer)
    thread.start()
    real_census = online.Capture.census
    def census(capture):
        real_census(capture)
        request.set()
        assert finished.wait(10)
        assert not writer_errors
    monkeypatch.setattr(online.Capture, 'census', census)
    real_copy = online.copy_extent
    def copy(path, target, expected_identity, check, **kwargs):
        replaced = False
        def advance_after_open():
            nonlocal replaced
            if path.parent == journal and path.name in initial and not replaced:
                replaced = True
                _atomic_json(path, {'version': 'after-open'})
            check()
        return real_copy(path, target, expected_identity, advance_after_open, **kwargs)
    monkeypatch.setattr(online, 'copy_extent', copy)
    def clone(descriptor, target):
        if not cloned:
            return False
        with target.open('xb') as output:
            offset = 0
            while block := os.pread(descriptor, 65536, offset):
                output.write(block)
                offset += len(block)
        return True
    monkeypatch.setattr(online, '_try_clone_extent', clone)
    try:
        final = snapshot.create_online_snapshot(root, reason='replacement-concurrency')
    finally:
        request.set()
        thread.join(10)
    assert not thread.is_alive() and not writer_errors
    retained = {r['path']: r for r in map(json.loads, (final / online.RETAINED).read_text().splitlines())}
    for name in initial:
        relative = (journal / name).relative_to(root)
        assert (final / relative).read_bytes() == copied[name]
        assert (journal / name).read_bytes() != copied[name]
        row = retained[str(relative)]
        assert row['source_identity'] == initial[name]
        assert row['copy_observation']['source_identity'] == opened[name]
        assert row['copy_observation']['source_identity'][:2] != initial[name][:2]
        assert row['copy_observation']['census_version_claimed'] is False
        assert row['copy_observation']['semantics'] == 'opened-replaceable-projection'
    admitted = [json.loads(line) for line in (final / online.ADMISSIONS).read_text().splitlines()]
    control = next(r for r in admitted if r.get('id') == attempt['attempt_id'] and r.get('name') == 'checkpoint.json')
    assert (final / control['projection']['path']).read_bytes() == controls['checkpoint.json']
    channel = next(r for r in admitted if r.get('id') == attempt['attempt_id'] and r.get('kind') == 'channel' and r['channel'] == 'stdout')
    assert (final / channel['projection']['path']).read_bytes() == expected['stdout']
    assert admitted[0]['native_continuation_qualified'] is False
    manifest = snapshot.verify_snapshot(final, materialize_inventory=False)
    assert manifest['capture']['raw_history_accepted'] is False
    # The independent validator uses sealed events/CAS, not the capture writer.
    from lattice.snapshot_verification import verify_snapshot_v5
    spool = root.parent / 'independent-check'
    spool.mkdir()
    verify_snapshot_v5(final, spool_directory=spool)


@pytest.mark.oracle
@pytest.mark.parametrize('fault', ['missing', 'corrupt'])
def test_required_initial_checkpoint_cas_cannot_be_replaced_by_raw_projection(lattice_env, monkeypatch, fault):
    env = lattice_env
    root = env['config'].data_root
    _, journal, _, controls = provider(env)
    digest = hashlib.sha256(controls['checkpoint.json']).hexdigest()
    path = env['store'].blobs.path_for(digest)
    real = online.Capture.references
    def lose_required(capture):
        real(capture)
        _atomic_json(journal / 'checkpoint.json', {'version': 'new-diagnostic'})
        if fault == 'missing':
            path.rename(root.parent / 'held-required-checkpoint')
        else:
            path.write_bytes(b'X' * len(controls['checkpoint.json']))
    monkeypatch.setattr(online.Capture, 'references', lose_required)
    with pytest.raises(OSError):
        snapshot.create_online_snapshot(root, reason='required-loss')
    assert not any(p.name[0].isdigit() for p in (root / 'backups').iterdir())


@pytest.mark.oracle
@pytest.mark.parametrize('relative', ['model-runs/a', 'model-runs/run/stdout.log', 'acceptance/checkpoint.json', 'model-runs/run/nested/checkpoint.json'])
def test_other_historical_extents_keep_strict_census_identity(tmp_path, monkeypatch, relative):
    root = source(tmp_path)
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b'original extent')
    real = online.Capture.census
    def replace_after_census(capture):
        real(capture)
        path.rename(tmp_path / 'held-original')
        path.write_bytes(b'replaced')
    monkeypatch.setattr(online.Capture, 'census', replace_after_census)
    with pytest.raises(OSError):
        snapshot.create_online_snapshot(root, reason='strict-other-extents')


@pytest.mark.oracle
def test_completed_projection_and_seal_survive_interruption_without_recopy(tmp_path, monkeypatch):
    root = source(tmp_path)
    journal = root / 'model-runs' / 'z-run'
    journal.mkdir()
    _atomic_json(journal / 'checkpoint.json', {'version': 'first'})
    _atomic_json(journal / 'continuation.json', {'version': 'first'})
    limits = online.CaptureLimits(checkpoint_files=1)
    real_copy = online.copy_extent
    def stop(path, *args, **kwargs):
        if path.name == 'continuation.json':
            raise InterruptedError('planted durable-unit boundary')
        return real_copy(path, *args, **kwargs)
    monkeypatch.setattr(online, 'copy_extent', stop)
    with pytest.raises(InterruptedError):
        snapshot.create_online_snapshot(root, reason='resume-projection', limits=limits)
    work = next((root / 'backups').glob('*.work'))
    staging = work.with_name(work.name[:-5])
    seal = (staging / 'lattice.sqlite3').read_bytes()
    with state(staging) as db:
        complete = db.execute('SELECT path,sha256,byte_count,completed_at,copy_observation FROM files WHERE completed_at IS NOT NULL ORDER BY path').fetchall()
        sealed_epoch = json.loads(db.execute("SELECT value FROM meta WHERE key='sealed_epoch'").fetchone()[0])
    checkpoint = journal / 'checkpoint.json'
    checkpoint.rename(tmp_path / 'completed-original')
    _atomic_json(checkpoint, {'version': 'later'})
    _atomic_json(journal / 'continuation.json', {'version': 'later'})
    def remaining_only(path, *args, **kwargs):
        assert path.name == 'continuation.json' or path.name == 'operator-token', 'completed source must not be recopied'
        return real_copy(path, *args, **kwargs)
    monkeypatch.setattr(online, 'copy_extent', remaining_only)
    final = snapshot.create_online_snapshot(root, reason='resume-projection', limits=limits, resume=staging)
    assert (final / 'lattice.sqlite3').read_bytes() == seal
    assert (final / checkpoint.relative_to(root)).read_bytes() == (tmp_path / 'completed-original').read_bytes()
    assert (final / (journal / 'continuation.json').relative_to(root)).read_bytes() == (journal / 'continuation.json').read_bytes()
    with state(staging) as db:
        for row in complete:
            assert db.execute('SELECT path,sha256,byte_count,completed_at,copy_observation FROM files WHERE path=?', (row[0],)).fetchone() == row
    assert json.loads((final / 'snapshot.json').read_bytes())['capture']['sealed_epoch'] == sealed_epoch


@pytest.mark.oracle
@pytest.mark.parametrize('fault', ['length', 'claim', 'type', 'unallowed_path'])
def test_rebound_projection_observation_forgery_is_rejected(tmp_path, fault):
    root = source(tmp_path)
    path = root / 'model-runs' / 'z-run' / 'checkpoint.json'
    path.parent.mkdir()
    _atomic_json(path, {'version': 'first'})
    final = snapshot.create_online_snapshot(root, reason='observation-mutation')
    rows = list(map(json.loads, (final / online.RETAINED).read_text().splitlines()))
    row = next(r for r in rows if r['path'] == str(path.relative_to(root)))
    if fault == 'length':
        row['copy_observation']['source_identity'][2] = '999'
    elif fault == 'claim':
        row['copy_observation']['census_version_claimed'] = True
    elif fault == 'type':
        row['copy_observation'] = 'forged'
    else:
        next(r for r in rows if r['path'] == 'model-runs/a')['copy_observation'] = row['copy_observation']
    rewrite_stream(final, online.RETAINED, rows)
    with pytest.raises(OSError, match='invalid replaceable projection observation'):
        snapshot.verify_snapshot(final, materialize_inventory=False)


@pytest.mark.oracle
def test_observer_cannot_relax_content_address_identity(tmp_path):
    path = tmp_path / 'blob'
    path.write_bytes(b'CAS')
    with pytest.raises(ValueError, match='cannot be reobserved'):
        online.copy_extent(path, tmp_path / 'copy', online._identity(path.stat()), lambda: None,
                           expected_sha=hashlib.sha256(b'CAS').hexdigest(), observe=lambda identity: None)


@pytest.mark.oracle
@pytest.mark.parametrize('fault', ['missing', 'symlink'])
def test_replaceable_projection_loss_or_redirection_still_refuses(tmp_path, monkeypatch, fault):
    root = source(tmp_path)
    path = root / 'model-runs' / 'z-run' / 'checkpoint.json'
    path.parent.mkdir()
    _atomic_json(path, {'version': 'census'})
    real = online.Capture.census
    def redirect(capture):
        real(capture)
        held = tmp_path / 'held-checkpoint'
        path.rename(held)
        if fault == 'symlink':
            path.symlink_to(held)
    monkeypatch.setattr(online.Capture, 'census', redirect)
    with pytest.raises(OSError):
        snapshot.create_online_snapshot(root, reason='projection-loss')


@pytest.mark.oracle
def test_cross_producer_resume_requires_explicit_handover(tmp_path, monkeypatch):
    root = source(tmp_path)
    staging = interrupted(root, monkeypatch)
    seal = (staging / 'lattice.sqlite3').read_bytes()
    with state(staging) as db:
        binding = db.execute("SELECT value FROM meta WHERE key='binding'").fetchone()[0]
        completed = db.execute('SELECT path,sha256,byte_count,completed_at FROM files WHERE completed_at IS NOT NULL ORDER BY path').fetchall()
    monkeypatch.setattr(online, '_producer', lambda: '0' * 64)
    with pytest.raises(OSError, match='code/config/source generation binding differs'):
        snapshot.create_online_snapshot(root, reason='synthetic', resume=staging, limits=UNIT_LIMITS)
    assert (staging / 'lattice.sqlite3').read_bytes() == seal
    with state(staging) as db:
        assert db.execute("SELECT value FROM meta WHERE key='binding'").fetchone()[0] == binding
        assert db.execute('SELECT path,sha256,byte_count,completed_at FROM files WHERE completed_at IS NOT NULL ORDER BY path').fetchall() == completed
