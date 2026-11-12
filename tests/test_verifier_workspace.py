"""Small real SQL/filesystem fixtures; native process and unlink are prohibited."""
from contextlib import closing
import gzip
import json
import os
from pathlib import Path
import sqlite3
import sys
from types import SimpleNamespace
import uuid

import pytest

from lattice.canonical import canonical_bytes, strict_json_loads
from lattice.payload_scratch import PayloadScratch
from lattice.repository_verification import verify_namespace
from lattice.repository_operation import operation
from lattice.snapshot_index import JobResources, SnapshotCancelled, SnapshotResourceRefusal, job_connect
from lattice.snapshot_repository import Repository, RepositoryLimits, atomic, sha
from lattice.snapshot_verification import verified_repository_baseline
from lattice.verifier_workspace import VerifierWorkspace, observed_catalog, retire_verifier_workspace
from test_repository_listing import planted_store, NATIVE


class MetadataRepository:
    operation = Repository.operation
    check = Repository.check

    def __init__(self, home):
        self.control = home / 'control'
        self.path = home / 'repository'
        self.path.mkdir()
        self.control.mkdir()
        self._operation = self._lock = None
        self.cancel = None
        self.repository_id = 'c' * 64
        self.binary = Path(sys.executable).resolve()
        self.limits = RepositoryLimits(min_free_bytes=1)
        self.documents = {}
        self.reads = []

    def snapshots(self, tag):
        assert tag != 'lattice-purpose:data', 'data must use complete streaming census'
        return []

    def run(self, arguments, **kwargs):
        assert arguments == ['snapshots', '--json', '--tag', 'lattice-purpose:data']
        path = self.control / ('listing-' + uuid.uuid4().hex + '.json')
        path.write_bytes(canonical_bytes([{'id': n, 'tags': ['lattice-purpose:data']} for n in (NATIVE, 'b'*64)]))
        return path

    def dump(self, native, member, **kwargs):
        self.reads.append((native, member))
        raw = self.documents[native, member]
        home = self.control / ('native-' + uuid.uuid4().hex)
        home.mkdir()
        path = home / 'stdout'
        scratch = getattr(self, 'payload_scratch', None)
        if scratch is not None:
            assert scratch.claim(path, 'dump')
        path.write_bytes(raw)
        if scratch is not None:
            scratch.created(path)
            scratch.ready(path)
        return path


@pytest.fixture
def planted(tmp_path, monkeypatch):
    # Observe eligibility only; do not delete even synthetic payloads. Native
    # process I/O is substituted above, not any independent verifier assertion.
    retired = []
    def retire(scratch, **kwargs):
        row = scratch.db.execute('SELECT authority FROM scopes WHERE id=?', (scratch.scope,)).fetchone()
        assert row[0] is not None
        record = strict_json_loads(row[0])
        home = scratch.control / ('verification-' + scratch.scope.removeprefix('backup-'))
        conclusion = strict_json_loads((home/'conclusion.json').read_bytes())
        assert record['snapshot'] == conclusion['native_anchor']
        assert record['receipt_sha256'] == sha((home/'conclusion.json').read_bytes())
        assert (home/'membership.jsonl.gz').is_file()
        retired.append(scratch.scope)
        return {'state': 'observed-no-disposal'}
    monkeypatch.setattr(PayloadScratch, 'retire', retire)
    repo = MetadataRepository(tmp_path)
    store, body, expected = planted_store(repo)
    intent = {'contract_version': 'LatticeRepositoryBatch/1.0', 'purpose': 'data',
              'repository_id': repo.repository_id,
              'files': {member: {'sha256': h, 'byte_count': size}
                        for h, member, size in store.db.execute('SELECT digest,member,size FROM locations WHERE snapshot=?', (NATIVE,))}}
    raw = canonical_bytes(intent)
    repo.documents[NATIVE, 'batch.json'] = raw
    body['batches'] = [{'snapshot': NATIVE, 'repository_id': repo.repository_id,
                        'intent_sha256': sha(raw), 'verified_epoch': 100.0}]
    unsigned = {**body, 'semantic_qualification': None}
    body['semantic_qualification'] = {'contract_version': 'LatticeRepositorySemantics/1.0',
        'validation_binding': {'checkpoint_sha256': sha(canonical_bytes(unsigned))}}
    root = 'b' * 64
    raw = canonical_bytes(body)
    repo.documents[root, 'checkpoint.json'] = raw
    repo.documents[root, 'batch.json'] = canonical_bytes({'contract_version': 'LatticeRepositoryBatch/1.0',
        'repository_id': repo.repository_id, 'purpose': 'data',
        'files': {'checkpoint.json': {'sha256': sha(raw), 'byte_count': len(raw)}}})
    store.load = lambda native: body if native == root else pytest.fail('unexpected ancestor')
    yield SimpleNamespace(store=store, body=body, expected=expected, root=root, retired=retired)
    store.db.close()


def evidence(home):
    rows = []
    with gzip.open(home/'membership.jsonl.gz', 'rb') as source:
        for line in source:
            rows.append(strict_json_loads(line))
    return rows


def test_success_retains_complete_independent_membership_and_legacy(planted):
    p = planted
    legacy = p.store.repo.control/'verification-preexisting.sqlite3'
    legacy.write_bytes(b'unclassified: preserve')
    result = verify_namespace(p.store, p.body, expected=p.expected)
    assert result['external_membership_compared'] and result['file_count'] == 2
    assert len(p.retired) == 1
    home = next(p.store.repo.control.glob('verification-*/conclusion.json')).parent
    conclusion = strict_json_loads((home/'conclusion.json').read_bytes())
    rows = evidence(home)
    expected = {r['row'][0]: tuple(r['row'][1:]) for r in rows if r.get('table') == 'expected' and 'row' in r}
    actual = {r['row'][0]: tuple(r['row'][1:]) for r in rows if r.get('table') == 'paths' and 'row' in r}
    assert actual == expected == p.expected
    assert {r['row'][0] for r in rows if r.get('table') == 'native' and 'row' in r} == {NATIVE, p.root}
    assert conclusion['binding']['inputs']['checkpoint_sha256'] == sha(canonical_bytes(p.body))
    assert conclusion['membership']['sha256'] == sha((home/'membership.jsonl.gz').read_bytes())
    assert conclusion['native_anchor'] == NATIVE
    assert legacy.read_bytes() == b'unclassified: preserve'


@pytest.mark.parametrize('wrong', ['missing', 'extra', 'native'])
@pytest.mark.parametrize('recovery', [False, True])
def test_failure_never_authorizes_and_preserves_workspace(planted, wrong, recovery):
    p = planted
    expected = dict(p.expected)
    if wrong == 'missing':
        expected.pop('keep')
    elif wrong == 'extra':
        expected['undeclared'] = (sha(b'bad'), 3)
    else:
        p.body['batches'][0]['snapshot'] = 'd' * 64
    with pytest.raises(OSError, match='independent expected membership|batch dependency missing'):
        verify_namespace(p.store, p.body, expected=expected, recovery=recovery)
    assert not p.retired
    homes = list(p.store.repo.control.glob('verification-*/failure.json'))
    assert len(homes) == 1
    assert list(p.store.repo.control.glob('readback-*/seen.sqlite3'))
    if recovery:
        assert not (p.store.repo.control/'payload-scratch.sqlite3').exists()
    else:
        with closing(sqlite3.connect(p.store.repo.control/'payload-scratch.sqlite3')) as db:
            assert db.execute('SELECT count(*) FROM scopes WHERE authority IS NOT NULL').fetchone()[0] == 0


def test_baseline_keeps_both_checks_exact_inputs_and_dumps(planted):
    p = planted
    assert verified_repository_baseline(p.store, p.root) == p.body
    conclusions = [strict_json_loads(path.read_bytes()) for path in p.store.repo.control.glob('verification-*/conclusion.json')]
    assert len(conclusions) == len(p.retired) == 2
    assert {x['binding']['verifier']['path'] for x in conclusions} == {'repository_verification.py', 'snapshot_verification.py'}
    baseline = next(x for x in conclusions if x['binding']['verifier']['path'] == 'snapshot_verification.py')
    assert baseline['native_inputs']['records'] == 3
    assert set(p.store.repo.reads) == {(p.root, 'checkpoint.json'), (p.root, 'batch.json'), (NATIVE, 'batch.json')}
    home = next(path.parent for path in p.store.repo.control.glob('verification-*/conclusion.json')
                if strict_json_loads(path.read_bytes()) == baseline)
    rows = evidence(home)
    assert any(r.get('row') == [p.root] and r['table'] == 'roots' for r in rows)
    assert any(r.get('row') == [NATIVE, p.body['batches'][0]['intent_sha256'], 100.0] for r in rows)


@pytest.mark.parametrize('recovery', [False, True])
def test_forged_native_bytes_still_refuse(planted, recovery):
    p = planted
    p.store.repo.documents[p.root, 'checkpoint.json'] = canonical_bytes({**p.body, 'namespace': None})
    with pytest.raises(OSError, match='cached root differs from exact native'):
        verified_repository_baseline(p.store, p.root, recovery=recovery)
    assert not p.retired
    assert list(p.store.repo.control.glob('native-*/stdout'))


def test_evidence_sync_failure_does_not_grant_authority(planted, monkeypatch):
    import lattice.verifier_workspace as module
    def fail(path):
        raise OSError('planted conclusion synchronization failure')
    monkeypatch.setattr(module, 'sync_directory', fail)
    with pytest.raises(OSError, match='conclusion synchronization failure'):
        verify_namespace(planted.store, planted.body, expected=planted.expected)
    assert not planted.retired
    assert list(planted.store.repo.control.glob('verification-*/failure.json'))


def test_sql_vm_cancellation_preserves_cause_and_sidecar_registration(planted):
    p = planted
    state = {'poll': 0}
    job = JobResources(max_spool_bytes=4*1024*1024, cancel=lambda: state['poll'] > 12)
    original = job.poll
    def poll(**kwargs):
        state['poll'] += 1
        return original(**kwargs)
    job.poll = poll
    with job.activate():
        with closing(job_connect(p.store.repo.control/'active.sqlite3', spool=True)) as db:
            path = p.store.repo.control/'active.sqlite3'
            assert all(Path(str(path)+suffix) in job.paths for suffix in ('','-journal','-wal','-shm'))
            with pytest.raises(SnapshotCancelled):
                db.execute('WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<1000000) SELECT sum(i) FROM n').fetchone()
    assert state['poll'] > 12 and not job.paths


def test_aggregate_ceiling_rejects_two_individually_valid_databases(planted):
    job = JobResources(max_spool_bytes=100*1024)
    with job.activate():
        with closing(job_connect(planted.store.repo.control/'first.sqlite3', spool=True)) as first, closing(job_connect(planted.store.repo.control/'second.sqlite3', spool=True)) as second:
            for db in (first, second):
                db.execute('CREATE TABLE payload(raw BLOB)')
            first.execute('INSERT INTO payload VALUES(?)', (b'a'*60000,))
            first.commit()
            with pytest.raises(SnapshotResourceRefusal, match='known/anonymous spool'):
                second.execute('INSERT INTO payload VALUES(?)', (b'b'*60000,))
                second.commit()
                job.poll(force=True)


def test_catalog_vm_uses_aggregate_resource_progress(planted):
    count = {'poll': 0}
    job = JobResources(max_spool_bytes=4*1024*1024, cancel=lambda: count['poll'] >= 4)
    original = job.progress
    def progress():
        count['poll'] += 1
        return original()
    job.progress = progress
    with job.activate(), pytest.raises(SnapshotCancelled), observed_catalog(planted.store.db):
        assert any(str(p).endswith('planted.sqlite3-journal') for p in job.paths)
        planted.store.db.execute('WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<1000000) SELECT sum(i) FROM n').fetchone()
    assert count['poll'] >= 4


def test_anonymous_observation_unavailable_surfaces_in_conclusion(planted, monkeypatch):
    import lattice.snapshot_index as module
    original = module.os.scandir
    def scandir(path):
        if str(path) == '/dev/fd':
            raise OSError('planted descriptor observation unavailable')
        return original(path)
    monkeypatch.setattr(module.os, 'scandir', scandir)
    verify_namespace(planted.store, planted.body, expected=planted.expected)
    path = next(planted.store.repo.control.glob('verification-*/conclusion.json'))
    record = strict_json_loads(path.read_bytes())
    assert record['observation'] == 'unavailable'
    assert record['resources']['anonymous_file_bytes'] is None
    assert 'descriptor observation unavailable' in record['resources']['anonymous_observation_error']
    assert record['hard_total_job_cap'] is False


def test_actual_open_unlinked_spill_is_charged_without_deleting(planted):
    # CPython TemporaryFile unlinks internally; explicit deletion is not used.
    # Instead, use the existing open-unlinked stdio-independent descriptor
    # fixture supplied by the harness only if one is already present.
    candidates = []
    for name in os.listdir('/dev/fd'):
        try:
            info = os.fstat(int(name))
        except OSError:
            continue
        if info.st_nlink == 0 and info.st_size > 0:
            candidates.append(info)
    if not candidates:
        pytest.skip('no pre-existing nonempty open-unlinked regular fixture; no unlink authorized')
    job = JobResources(max_spool_bytes=8*1024*1024)
    job.stdio_identities.clear()
    job.sample()
    assert job.anonymous_bytes > 0


def test_complete_conclusion_resumes_authority_ack_loss(planted, monkeypatch):
    original = PayloadScratch.authorize
    def lost(scratch, record):
        raise InterruptedError('planted loss before authority synchronization')
    monkeypatch.setattr(PayloadScratch, 'authorize', lost)
    with pytest.raises(InterruptedError, match='loss before authority'):
        verify_namespace(planted.store, planted.body, expected=planted.expected)
    assert not planted.retired
    path = next(planted.store.repo.control.glob('verification-*/conclusion.json'))
    assert (path.parent/'lifecycle-failure.json').is_file()
    monkeypatch.setattr(PayloadScratch, 'authorize', original)
    # No verification/native repeat is permitted during settlement.
    planted.store.repo.run = lambda *a, **k: pytest.fail('completed verifier census repeated')
    assert retire_verifier_workspace(planted.store.repo, path.parent)['state'] == 'observed-no-disposal'
    assert len(planted.retired) == 1


@pytest.mark.parametrize('member', ['membership.jsonl.gz', 'native-inputs.jsonl', 'conclusion.json'])
def test_settlement_rejects_corrupted_evidence(planted, member):
    verify_namespace(planted.store, planted.body, expected=planted.expected)
    path = next(planted.store.repo.control.glob('verification-*/conclusion.json'))
    if member == 'conclusion.json':
        record = strict_json_loads(path.read_bytes())
        record['binding']['inputs']['checkpoint_sha256'] = '0' * 64
        atomic(path, record)
    else:
        with (path.parent/member).open('ab') as stream:
            stream.write(b'corruption')
    count = len(planted.retired)
    with pytest.raises(OSError, match='evidence differs|binding differs'):
        retire_verifier_workspace(planted.store.repo, path.parent)
    assert len(planted.retired) == count


def test_preclassification_precedes_workspace_allocation(planted, monkeypatch):
    original = PayloadScratch.created
    observed = []
    def created(scratch, path):
        if path.name.startswith('readback-'):
            row = scratch.db.execute('SELECT kind FROM roots WHERE scope=? AND path=?',
                                     (scratch.scope, scratch.relative(path))).fetchone()
            assert row == ('readback',)
            assert not any(path.iterdir())
            assert scratch.db.execute('SELECT authority FROM scopes WHERE id=?', (scratch.scope,)).fetchone() == (None,)
            observed.append(path)
        return original(scratch, path)
    monkeypatch.setattr(PayloadScratch, 'created', created)
    verify_namespace(planted.store, planted.body, expected=planted.expected)
    assert len(observed) == 1


@pytest.mark.parametrize('recovery', [False, True])
def test_workspace_database_is_registered_and_polled_during_sql(planted, recovery):
    state = {'progress': 0}
    job = JobResources(max_spool_bytes=8*1024*1024, cancel=lambda: state['progress'] >= 4)
    original = job.progress
    def progress():
        state['progress'] += 1
        return original()
    job.progress = progress
    inputs = {'checkpoint': planted.body, 'checkpoint_sha256': sha(canonical_bytes(planted.body))}
    import lattice.repository_verification as module
    with job.activate(), pytest.raises(SnapshotCancelled):
        with VerifierWorkspace(planted.store.repo, module.__file__, inputs, job.max_spool_bytes, recovery=recovery) as work, closing(work.database()) as db:
            assert all(Path(str(work.path/'seen.sqlite3')+suffix) in job.paths for suffix in ('','-journal','-wal','-shm'))
            db.execute('WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<1000000) SELECT sum(i) FROM n').fetchone()
    assert state['progress'] >= 4 and not planted.retired


@pytest.mark.parametrize('baseline', [False, True])
def test_recovery_beside_mutation_owner_retains_evidence(planted, monkeypatch, baseline):
    p, repo = planted, planted.store.repo
    # A separate open description owns the actual repository inode. The reader
    # holds its real control catalog lock, as restore does, without that lease.
    owner = SimpleNamespace(path=repo.path, _operation=None, _lock=None)
    ambient = object()
    repo.payload_scratch = ambient
    original_dump = repo.dump
    allocations = []
    original_mkdir = Path.mkdir
    def mkdir(path, *args, **kwargs):
        if path.parent == repo.control and path.name.startswith('readback-'):
            token = path.name.removeprefix('readback-')
            home = repo.control/('verification-'+token)
            request = strict_json_loads((home/'request.json').read_bytes())
            classification = strict_json_loads((home/'classification.json').read_bytes())
            assert request['workspace_mode'] == classification['class'] == 'retained-recovery'
            assert request['inputs']['recovery'] is True
            assert request['lifecycle'] == 'retained recovery evidence; no retirement authority'
            allocations.append(path)
        return original_mkdir(path, *args, **kwargs)
    monkeypatch.setattr(Path, 'mkdir', mkdir)
    def forbidden_scratch(*args, **kwargs):
        pytest.fail('recovery constructed disposal scope')
    import lattice.verifier_workspace as workspace
    monkeypatch.setattr(workspace, 'PayloadScratch', forbidden_scratch)
    with Repository.operation(owner) as lease:
        descriptor = os.fstat(lease.fd)
        with Repository.locked(repo):
            catalog_fd = repo._lock
            assert repo._operation is None
            if baseline:
                assert verified_repository_baseline(p.store, p.root, recovery=True) == p.body
            else:
                result = verify_namespace(p.store, p.body, expected=p.expected, recovery=True)
                assert result['external_membership_compared'] and result['file_count'] == 2
            assert repo._lock == catalog_fd and repo._operation is None
            assert repo.payload_scratch is ambient and repo.dump == original_dump
            # Exact retained operations cannot enter ordinary disposal, even
            # while the mutation lease is unavailable and catalog is locked.
            for path in allocations:
                home = repo.control/('verification-'+path.name.removeprefix('readback-'))
                with pytest.raises(OSError, match='retained recovery.*cannot be retired'):
                    retire_verifier_workspace(repo, home)
        with pytest.raises(BlockingIOError), operation(repo.path):
            pytest.fail('ordinary contender acquired the capture inode')
        with pytest.raises(BlockingIOError):
            verify_namespace(p.store, p.body, expected=p.expected)
        assert lease.validate(repo.path) == lease.fd
        assert (os.fstat(lease.fd).st_dev, os.fstat(lease.fd).st_ino) == (descriptor.st_dev, descriptor.st_ino)
    assert len(allocations) == (2 if baseline else 1)
    assert not p.retired and not (repo.control/'payload-scratch.sqlite3').exists()
    assert repo.payload_scratch is ambient and repo.dump == original_dump
    for path in allocations:
        home = repo.control/('verification-'+path.name.removeprefix('readback-'))
        record = strict_json_loads((home/'conclusion.json').read_bytes())
        assert record['outcome'] == 'success' and record['native_anchor'] is not None
        assert record['membership']['sha256'] == sha((home/'membership.jsonl.gz').read_bytes())
        assert record['native_inputs']['sha256'] == sha((home/'native-inputs.jsonl').read_bytes())
        assert record['resources']['peak_charged_bytes'] > 0
        assert record['hard_total_job_cap'] is False
        assert strict_json_loads((home/'retirement.json').read_bytes())['state'] == 'retained'
        assert (path/'seen.sqlite3').is_file() and evidence(home)
    if baseline:
        native_outputs = list(repo.control.glob('native-*/stdout'))
        assert len(native_outputs) == 3
        assert {strict_json_loads((repo.control/('verification-'+path.name.removeprefix('readback-'))/'conclusion.json').read_bytes())['binding']['verifier']['path'] for path in allocations} == {'repository_verification.py', 'snapshot_verification.py'}


@pytest.mark.parametrize('wrong', ['namespace', 'native', 'cancel'])
def test_recovery_failure_under_real_locks_restores_ambient(planted, wrong):
    p, repo = planted, planted.store.repo
    owner = SimpleNamespace(path=repo.path, _operation=None, _lock=None)
    ambient = object()
    repo.payload_scratch = ambient
    original_dump = repo.dump
    expected = dict(p.expected)
    if wrong == 'namespace':
        expected.pop('keep')
    elif wrong == 'native':
        repo.documents[p.root, 'checkpoint.json'] = canonical_bytes({**p.body, 'namespace': None})
    else:
        repo.cancel = lambda: True
    with Repository.operation(owner) as lease, Repository.locked(repo):
        error = SnapshotCancelled if wrong == 'cancel' else OSError
        message = {'namespace': 'independent expected membership', 'native': 'cached root differs from exact native', 'cancel': 'streaming cancelled'}[wrong]
        with pytest.raises(error, match=message):
            if wrong == 'native':
                verified_repository_baseline(p.store, p.root, recovery=True)
            else:
                verify_namespace(p.store, p.body, expected=expected, recovery=True)
        assert repo._operation is None and lease.validate(repo.path) == lease.fd
        assert repo.payload_scratch is ambient and repo.dump == original_dump
    assert not p.retired and not (repo.control/'payload-scratch.sqlite3').exists()
    failures = list(repo.control.glob('verification-*/failure.json'))
    assert len(failures) == 1
    with pytest.raises(OSError, match='retained recovery.*cannot be retired'):
        retire_verifier_workspace(repo, failures[0].parent)
    assert list(repo.control.glob('readback-*/seen.sqlite3'))
    assert not list(repo.control.glob('verification-*/conclusion.json'))
    if wrong == 'native':
        assert list(repo.control.glob('native-*/stdout'))
