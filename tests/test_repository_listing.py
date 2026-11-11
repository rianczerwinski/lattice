"""Native format boundaries, independent membership and interrupted publication."""
from pathlib import Path
from types import SimpleNamespace
import hashlib
import json
import sqlite3
import signal
import sys
import tracemalloc

import pytest

from lattice.canonical import canonical_bytes, strict_json_loads
from lattice.repository_listing import snapshot_rows
from lattice.repository_verification import verify_namespace, Scrubber
from lattice.snapshot_repository import Repository, RepositoryLimits, sha
from lattice.snapshot_index import JobResources, SnapshotResourceRefusal, SnapshotCancelled
from lattice.repository_checkpoint import Checkpoints

@pytest.fixture
def native_deadline():
    def expired(signum, frame):
        raise TimeoutError('focused native unit exceeded 240 seconds')
    previous = signal.signal(signal.SIGALRM, expired)
    signal.alarm(240)
    try:
        yield
    finally:
        signal.alarm(0)
        signal.signal(signal.SIGALRM, previous)


TAG = 'lattice-purpose:data'
NATIVE = 'a' * 64
OTHER = 'b' * 64


class OutputRepository:
    """Substitute native process only; preserve its actual byte limit semantics."""
    operation = Repository.operation

    def __init__(self, home, path, *, record_bytes=8*1024*1024):
        self.control = home
        self.path = home / 'repository'
        self.path.mkdir(exist_ok=True)
        self.output_path = path
        self.binary = Path(sys.executable).resolve()
        self._operation = self._lock = None
        self.repository_id = 'c' * 64
        self.limits = RepositoryLimits(command_output_bytes=record_bytes, min_free_bytes=1)
        self.calls = []
        self.checks = 0
        self.interrupt_at = None

    def check(self):
        self.checks += 1
        if self.checks == self.interrupt_at:
            raise SnapshotCancelled('planted listing interruption')

    def run(self, arguments, *, output_limit=None):
        assert arguments == ['snapshots', '--json', '--tag', TAG]
        limit = output_limit or self.limits.command_output_bytes
        self.calls.append(limit)
        if self.output_path.stat().st_size > limit:
            raise SnapshotResourceRefusal('native command output budget')
        return self.output_path

    def dump(self, *args, **kwargs):
        pytest.fail('listing-only fixture cannot perform native dumps')

    def snapshots(self, tag):
        if tag != TAG:
            return []
        return Repository.snapshots(self, tag)


def output(tmp_path, raw, **kwargs):
    path = tmp_path / 'listing.json'
    path.write_bytes(raw)
    return OutputRepository(tmp_path, path, **kwargs)


def row(native=NATIVE, **kwargs):
    return {'id': native, 'tags': [TAG], **kwargs}


def planted_store(repo, *, catalog_bytes=32*1024*1024):
    db = sqlite3.connect(repo.control / 'planted.sqlite3')
    db.executescript('CREATE TABLE nodes(digest TEXT PRIMARY KEY, raw BLOB); CREATE TABLE locations(digest TEXT,snapshot TEXT,member TEXT,size INTEGER,verified REAL);')
    expected = {'keep': (sha(b'old'), 3), 'new': (sha(b'new'), 3)}
    children = {}
    for name, (digest, size) in expected.items():
        entry = {'path': name, 'sha256': digest, 'byte_count': size, 'snapshot': NATIVE,
                 'member': 'o_'+digest, 'verified_epoch': 100.0}
        raw = canonical_bytes({'leaf': entry})
        node = sha(raw)
        children[sha(name.encode())[0]] = node
        db.execute('INSERT INTO nodes VALUES(?,?)', (node, raw))
        db.execute('INSERT INTO locations VALUES(?,?,?,?,?)', (node, NATIVE, 'n_'+node, len(raw), 100.0))
        db.execute('INSERT INTO locations VALUES(?,?,?,?,?)', (digest, NATIVE, 'o_'+digest, size, 100.0))
    assert len(children) == 2
    raw = canonical_bytes({'children': children})
    node = sha(raw)
    db.execute('INSERT INTO nodes VALUES(?,?)', (node, raw))
    db.execute('INSERT INTO locations VALUES(?,?,?,?,?)', (node, NATIVE, 'n_'+node, len(raw), 100.0))
    db.commit()
    store = SimpleNamespace(repo=repo, db=db, catalog_bytes=catalog_bytes, scrub_metadata_records=4096)
    body = {'repository_id': repo.repository_id, 'batches': [{'snapshot': NATIVE}],
            'parent': None, 'parent_sha256': None, 'namespace': node}
    return store, body, expected


def test_large_listing_crosses_old_byte_and_node_limits_with_bounded_memory(tmp_path):
    path = tmp_path / 'large.json'
    # 131,328 paths cross both original failure thresholds without native uploads.
    with path.open('w') as stream:
        stream.write('[')
        for i in range(513):
            if i: stream.write(',')
            json.dump(row(NATIVE if i == 512 else f'{i:064x}', paths=['/synthetic/staging/'+'o_'+f'{n:064x}' for n in range(256)]), stream)
        stream.write(']')
    assert path.stat().st_size > 8*1024*1024
    with pytest.raises(ValueError, match='structural nodes'):
        strict_json_loads(path.read_bytes())
    repo = OutputRepository(tmp_path, path)
    store, body, expected = planted_store(repo)
    tracemalloc.start()
    try:
        result = verify_namespace(store, body, expected=expected)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert result['file_count'] == 2 and result['external_membership_compared']
    assert result['oldest_admission_verified_epoch'] == 100.0
    assert peak < 4*1024*1024, peak
    assert repo.calls == [store.catalog_bytes]
    assert repo.limits.command_output_bytes == 8*1024*1024
    # The last native record is required: prefix-only verification cannot pass.
    missing = dict(body, batches=[{'snapshot': OTHER}])
    with pytest.raises(OSError, match='batch dependency missing'):
        verify_namespace(store, missing, expected=expected)
    with pytest.raises(OSError, match='independent expected membership'):
        verify_namespace(store, body, expected={'keep': expected['keep']})
    with pytest.raises(OSError, match='independent expected membership'):
        verify_namespace(store, body, expected={**expected, 'extra': (sha(b'x'), 1)})
    (tmp_path / 'measurement.json').write_text(json.dumps({'listing_bytes': path.stat().st_size, 'records': 513, 'paths': 131328, 'python_peak_traced_bytes': peak}))
    store.db.close()


@pytest.mark.parametrize('raw', [b'', b'[', b'{}', b'[null]', b'[{}]', b'[{},]', b'null false',
    b'[{"id":"'+NATIVE.encode()+b'","tags":["'+TAG.encode()+b'"]}',
    json.dumps([row()]).encode()+b' false', json.dumps([row(tags=['wrong'])]).encode(),
    b'[{"id":"'+NATIVE.encode()+b'","id":"'+OTHER.encode()+b'","tags":["'+TAG.encode()+b'"]}]',
    json.dumps([row(paths=['bad'])]).encode()[:-2]+b'\xff}]'])
def test_malformed_or_partial_native_output_refuses(tmp_path, raw):
    repo = output(tmp_path, raw)
    with pytest.raises((OSError, ValueError, UnicodeError)):
        list(snapshot_rows(repo, TAG, max_bytes=100000))


@pytest.mark.parametrize('raw', [b'[]', b' null \n', b' [ ] \t'])
def test_empty_native_success(tmp_path, raw):
    assert list(snapshot_rows(output(tmp_path, raw), TAG, max_bytes=100000)) == []


def test_escaped_utf8_and_chunk_boundary_are_parsed_by_standard_json(tmp_path):
    value = row(paths=['x'*65500+'\\"😀\n,]}', 'é'*40000])
    repo = output(tmp_path, json.dumps([value, row(OTHER)], ensure_ascii=False).encode())
    assert list(snapshot_rows(repo, TAG, max_bytes=1024*1024)) == [value, row(OTHER)]


def test_per_record_total_and_sqlite_bounds_refuse(tmp_path):
    repo = output(tmp_path, json.dumps([row(paths=['x'*500])]).encode(), record_bytes=256)
    with pytest.raises(SnapshotResourceRefusal, match='snapshot byte budget'):
        list(snapshot_rows(repo, TAG, max_bytes=2000))
    with pytest.raises(SnapshotResourceRefusal, match='output budget'):
        list(snapshot_rows(repo, TAG, max_bytes=128))
    repo = output(tmp_path, json.dumps([row()]).encode())
    store, body, expected = planted_store(repo, catalog_bytes=4096)
    # Leave room for lifecycle metadata, while the verifier's own page budget
    # still refuses the one-page membership database.
    with JobResources(max_spool_bytes=1024*1024).activate():
        with pytest.raises(SnapshotResourceRefusal, match='SQLite page/disk budget') as refusal:
            verify_namespace(store, body, expected=expected)
    assert refusal.value.__cause__.sqlite_errorcode == sqlite3.SQLITE_FULL
    assert list(tmp_path.glob('readback-*/seen.sqlite3'))
    store.db.close()


def test_duplicate_missing_native_and_ancestor_refuse(tmp_path):
    repo = output(tmp_path, json.dumps([row(), row()]).encode())
    store, body, expected = planted_store(repo)
    with pytest.raises(OSError, match='duplicate native'):
        verify_namespace(store, body, expected=expected)
    repo.output_path.write_text(json.dumps([row(OTHER)]))
    with pytest.raises(OSError, match='batch dependency missing'):
        verify_namespace(store, body, expected=expected)
    repo.output_path.write_text(json.dumps([row()]))
    with pytest.raises(OSError, match='ancestor missing'):
        verify_namespace(store, dict(body, parent=OTHER), expected=expected)
    repo.output_path.write_text(json.dumps([row(), row(OTHER)]))
    store.load = lambda native: dict(body, namespace=None)
    with pytest.raises(OSError, match='parent binding differs'):
        verify_namespace(store, dict(body, parent=OTHER, parent_sha256='0'*64), expected=expected)
    store.db.close()


def test_interrupted_census_requires_fresh_output(tmp_path):
    repo = output(tmp_path, json.dumps([row()]).encode())
    store, body, expected = planted_store(repo)
    repo.interrupt_at = 2
    with pytest.raises(SnapshotCancelled, match='planted listing'):
        verify_namespace(store, body, expected=expected)
    repo.interrupt_at = None
    repo.output_path.write_text('[]')
    with pytest.raises(OSError, match='batch dependency missing'):
        verify_namespace(store, body, expected=expected)
    repo.output_path.write_text(json.dumps([row()]))
    assert verify_namespace(store, body, expected=expected)['file_count'] == 2
    assert len(repo.calls) == 3
    store.db.close()


def test_late_truncation_cannot_certify_complete_membership(tmp_path):
    repo = output(tmp_path, json.dumps([row()]).encode()[:-1])
    store, body, expected = planted_store(repo)
    with pytest.raises(OSError, match='separator/closure'):
        verify_namespace(store, body, expected=expected)
    store.db.close()


def test_native_publication_interruption_resume_and_source_free_readback(tmp_path, monkeypatch, native_deadline):
    import lattice.repository_verification as verification
    binary = Path('/opt/homebrew/bin/restic')
    assert hashlib.sha256(binary.read_bytes()).hexdigest() == '8317d5f53869f1b98fe72cc4928ac436551ad19c2ffd9920c26e34fa50ea6a3a'
    limits = RepositoryLimits(command_seconds=30, min_free_bytes=1024)
    repo = Repository.initialize(tmp_path/'repository', tmp_path/'kit', tmp_path/'control', binary=binary, limits=limits)
    store = Checkpoints(repo)
    source = tmp_path/'source-old'
    source.write_bytes(b'old completed round')
    first_input = [('history/old', source, sha(source.read_bytes()), source.stat().st_size)]
    first_expected = {name:(digest,size) for name,_,digest,size in first_input}
    first = store.publish('first', first_input, expected=first_expected)
    selected = (repo.control/'selected.json').read_bytes()
    changed = tmp_path/'source-new'
    changed.write_bytes(b'new completed round')
    update = [('history/new', changed, sha(changed.read_bytes()), changed.stat().st_size)]
    expected = {**first_expected, **{name:(digest,size) for name,_,digest,size in update}}
    real_rows = verification.snapshot_rows
    reached = []
    def interrupt(*args, **kwargs):
        for item in real_rows(*args, **kwargs):
            reached.append(item['id'])
            yield item
            raise SnapshotCancelled('planted native census interruption')
    with monkeypatch.context() as patch:
        patch.setattr(verification, 'snapshot_rows', interrupt)
        with pytest.raises(SnapshotCancelled, match='planted native census'):
            store.publish('next', update, baseline=first['snapshot'], expected=expected)
    assert reached and (repo.control/'selected.json').read_bytes() == selected
    receipts = {str(p.relative_to(repo.control)): p.read_bytes() for p in repo.control.glob('batch-next-*/receipt.json')}
    assert len(receipts) == 2
    native_before = {item['id'] for item in snapshot_rows(repo, TAG, max_bytes=store.catalog_bytes)}
    source.rename(tmp_path/'source-old-unavailable')
    changed.rename(tmp_path/'source-new-unavailable')
    store.close()
    resumed_repo = Repository(repo.path, repo.kit, repo.control, limits=limits)
    resumed = Checkpoints(resumed_repo)
    second = resumed.publish('next', update, baseline=first['snapshot'], expected=expected)
    native_after = {item['id'] for item in snapshot_rows(resumed_repo, TAG, max_bytes=resumed.catalog_bytes)}
    assert native_after - native_before == {second['snapshot']}
    assert {name:(repo.control/name).read_bytes() for name in receipts} == receipts
    old_body = resumed.load(first['snapshot'])
    new_body = resumed.load(second['snapshot'])
    old_epoch = resumed.lookup(old_body['namespace'], 'history/old')['verified_epoch']
    assert resumed.lookup(new_body['namespace'], 'history/old')['verified_epoch'] == old_epoch
    resumed.close()
    # New operator/catalog, retained repository + kit, both sources unavailable.
    recovery_repo = Repository(repo.path, repo.kit, tmp_path/'fresh-control', limits=limits)
    recovery = Checkpoints(recovery_repo)
    for root, oracle in ((first, first_expected), (second, expected)):
        body = recovery.load(root['snapshot'])
        assert verify_namespace(recovery, body, expected=oracle)['external_membership_compared']
        for name, (digest, size) in oracle.items():
            entry = recovery.lookup(body['namespace'], name)
            raw = recovery_repo.dump(entry['snapshot'], entry['member']).read_bytes()
            assert (sha(raw), len(raw)) == (digest, size)
    with pytest.raises(OSError, match='independent expected membership'):
        verify_namespace(recovery, new_body, expected=first_expected)
    # Scrub reader reaches the same native population through the bounded path.
    scrub = Scrubber(recovery)
    scrub.enroll(max_batches=64)
    assert scrub.status()['enrollment_complete']
    assert recovery.db.execute('SELECT count(*) FROM coverage').fetchone()[0] == len(native_after)
    (tmp_path/'native-result.json').write_text(json.dumps({'first':first['snapshot'], 'second':second['snapshot'], 'completed_receipts_reused':len(receipts), 'native_snapshots':len(native_after), 'original_epoch':old_epoch, 'both_roots_native_readback':True}))
    recovery.close()


def test_single_record_retains_structural_node_limit(tmp_path):
    repo = output(tmp_path, json.dumps([row(paths=['x']*100001)]).encode())
    with pytest.raises(ValueError, match='structural nodes'):
        list(snapshot_rows(repo, TAG, max_bytes=1024*1024))


def test_failed_native_command_cannot_be_empty_success(tmp_path):
    repo = output(tmp_path, b'[]')
    def failed(*args, **kwargs):
        raise OSError('planted native process failure')
    repo.run = failed
    store, body, expected = planted_store(repo)
    with pytest.raises(OSError, match='planted native process failure'):
        verify_namespace(store, body, expected=expected)
    store.db.close()


def test_existing_ancestor_fixture_reaches_streaming_reader(tmp_path):
    import ast
    source = Path(__file__).with_name('test_repository_online.py').read_text()
    tree = ast.parse(source)
    fixture = next(node for node in ast.walk(tree) if isinstance(node, ast.FunctionDef) and node.name == 'missing_ancestor')
    repo = output(tmp_path, json.dumps([row(), row(OTHER)]).encode())
    context = {'real_run': repo.run, 'tmp_path': tmp_path, 'json': json, 'first': {'snapshot': OTHER}}
    exec(compile(ast.Module(body=[fixture], type_ignores=[]), 'retained-ancestor-fixture', 'exec'), context)
    repo.run = context['missing_ancestor']
    store, body, expected = planted_store(repo)
    with pytest.raises(OSError, match='ancestor missing'):
        verify_namespace(store, dict(body, parent=OTHER), expected=expected)
    store.db.close()
