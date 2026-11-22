"""Real gzip streams and late process refusal; no production archive access."""
from contextlib import closing, contextmanager
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import sqlite3
from types import SimpleNamespace

import pytest

from lattice import backup4_stream, diagnostics
from lattice.backup4_catalogue import build_catalogue, open_catalogue, seal_catalogue
from lattice.backup4_stream import (
    archive_cas_scope, archive_journal_census, assess_archive_application, assess_journal,
    assess_required_blobs,
    decode_catalogued_database, decode_database, iter_archive_journals,
    materialize_archive_catalogue, verified_database, verify_archive_journal_namespace,
)
from lattice.canonical import canonical_bytes
from lattice.execution import checkpoint
from lattice.execution.journal import finish_run_journal
from lattice.snapshot_index import SnapshotResourceRefusal
from test_snapshot_independent import restore_chain, restored_seed
from test_unadmitted_journal_preservation import fail_before_checkpoint, initialize


@contextmanager
def admitted(*_):
    yield


def archive(tmp_path, *, decoded=b'bounded recovered SQL image' * 100, raw=None, logical=None, members=None, state_digest=None):
    if raw is None:
        raw = gzip.compress(decoded, mtime=0)
    source = tmp_path / 'backups' / '20261028T031224-abcd'
    source.mkdir(parents=True)
    item = {'path': 'lattice.sqlite3.gz', 'mode': 0o600, 'byte_count': len(raw), 'sha256': hashlib.sha256(raw).hexdigest()}
    items = [item] + [{'path': name, 'mode': 0o600, 'byte_count': len(value),
                       'sha256': hashlib.sha256(value).hexdigest()} for name, value in (members or {}).items()]
    inventory = b''.join(canonical_bytes(row) + b'\n' for row in items)
    (source / 'inventory.jsonl').write_bytes(inventory)
    manifest = {'contract_version': 'LatticeBackup/4.0',
                'inventory': {'path': 'inventory.jsonl', 'encoding': 'canonical-jsonl-v1', 'sha256': hashlib.sha256(inventory).hexdigest(), 'byte_count': len(inventory), 'item_count': len(items)},
                'database': {'path': 'lattice.sqlite3.gz', 'encoding': 'gzip', 'sha256': hashlib.sha256(decoded).hexdigest(), 'byte_count': len(decoded), **(logical or {})},
                'state_digest': state_digest}
    header = canonical_bytes(manifest)
    (source / 'snapshot.json').write_bytes(header)
    catalogue = tmp_path / 'catalogue.sqlite'
    build_catalogue(source, catalogue, admission=admitted, expected_snapshot_sha256=hashlib.sha256(header).hexdigest(), max_database_bytes=1024**2)
    return seal_catalogue(catalogue), raw, decoded


def opener(raw, *, late_error=False):
    @contextmanager
    def open_member(name):
        assert name == 'lattice.sqlite3.gz'
        yield io.BytesIO(raw)
        if late_error:
            raise OSError('native dump final status failed')
    return open_member


def test_archive_catalogue_materialization_feeds_one_verified_decoder_scope(tmp_path, monkeypatch):
    descriptor, raw, expected = archive(tmp_path)
    source = Path(descriptor['catalogue']['path'])
    member = source.read_bytes()
    source.rename(tmp_path / 'held-original-catalogue')
    (tmp_path / 'backups').rename(tmp_path / 'held-original-snapshot')
    target = tmp_path / 'archive-catalogue.sqlite'
    decoded = tmp_path / 'archive-image.sqlite'

    class Archive:
        @contextmanager
        def open_catalogue_bytes(self):
            yield io.BytesIO(member)

    session = Archive()
    session.descriptor = descriptor
    admitted_sizes = []

    @contextmanager
    def admit(path, size):
        assert path == tmp_path
        admitted_sizes.append(size)
        yield

    proof = materialize_archive_catalogue(session, target, admission=admit)
    assert proof['proof_scope'] == 'catalogue-image-only'
    assert proof['sha256'] == hashlib.sha256(member).hexdigest()
    assert target.read_bytes() == member and target.stat().st_mode & 0o777 == 0o600
    assert not target.with_name(target.name + '.partial').exists()
    with open_catalogue(descriptor, catalogue_path=target) as catalogue:
        def reject_duplicate(*args, **kwargs):
            pytest.fail('an already verified custody catalogue was reopened during decoding')
        monkeypatch.setattr(backup4_stream, 'open_catalogue', reject_duplicate)
        result = decode_catalogued_database(catalogue, opener(raw), decoded, admission=admit)
    assert result['proof_scope'] == 'database-image-only'
    assert decoded.read_bytes() == expected
    assert admitted_sizes == [len(member) + (1024**2), len(expected) + (1024**2)]


@pytest.mark.parametrize('fault', ['capacity', 'late-exit', 'changed-bytes', 'occupied'])
def test_catalogue_never_publishes_rejected_input(tmp_path, fault):
    descriptor, _, _ = archive(tmp_path)
    member = Path(descriptor['catalogue']['path']).read_bytes()
    destination = tmp_path / 'archive-catalogue.sqlite'
    opened = []
    if fault == 'occupied':
        destination.write_bytes(b'previous result')

    class Archive:
        @contextmanager
        def open_catalogue_bytes(self):
            opened.append(True)
            delivered = bytes([member[0] ^ 1]) + member[1:] if fault == 'changed-bytes' else member
            yield io.BytesIO(delivered)
            if fault == 'late-exit':
                raise OSError('archive catalogue native close refused')

    @contextmanager
    def admit(*args):
        if fault == 'capacity':
            raise OSError('archive catalogue space unavailable')
        yield

    session = Archive()
    session.descriptor = descriptor
    with pytest.raises(OSError):
        materialize_archive_catalogue(session, destination, admission=admit)
    if fault == 'occupied':
        assert destination.read_bytes() == b'previous result'
    else:
        assert not destination.exists()
    assert bool(opened) == (fault in {'late-exit', 'changed-bytes'})
    partial = destination.with_name(destination.name + '.partial')
    assert partial.exists() == bool(opened)
    if partial.exists():
        assert partial.stat().st_size <= len(member)


def test_stream_decode_needs_no_original_or_compressed_local_copy(tmp_path):
    descriptor, raw, expected = archive(tmp_path)
    source = tmp_path / 'backups'
    source.rename(tmp_path / 'preserved-original')
    destination = tmp_path / 'decoded.sqlite'
    previous = os.umask(0)
    try:
        result = decode_database(descriptor, opener(raw), destination, admission=admitted)
    finally:
        os.umask(previous)
    assert destination.read_bytes() == expected
    assert destination.stat().st_mode & 0o777 == 0o600
    assert not destination.with_name(destination.name + '.partial').exists()
    assert result['proof_scope'] == 'database-image-only'
    assert result['sha256'] == hashlib.sha256(expected).hexdigest()
    assert result['planned_peak_bytes'] == len(expected) + 1024**2


@pytest.mark.parametrize('fault', ['compressed-hash', 'truncated', 'gzip-crc', 'logical-hash', 'logical-overflow', 'late-native-exit'])
def test_neither_bad_bytes_nor_late_native_failure_publish_an_image(tmp_path, fault):
    decoded = b'recovered image' * 200
    raw = gzip.compress(decoded, mtime=0)
    logical = None
    if fault == 'gzip-crc':
        raw = raw[:-8] + bytes([raw[-8] ^ 1]) + raw[-7:]
    if fault == 'logical-hash':
        logical = {'sha256': '0' * 64}
    if fault == 'logical-overflow':
        logical = {'byte_count': 512}
    descriptor, original, _ = archive(tmp_path, decoded=decoded, raw=raw, logical=logical)
    delivered = original
    if fault == 'compressed-hash':
        # Different valid gzip representation, same decoded bytes and length.
        delivered = original[:4] + (1).to_bytes(4, 'little') + original[8:]
    if fault == 'truncated':
        delivered = original[:-1]
    destination = tmp_path / 'decoded.sqlite'
    with pytest.raises((OSError, EOFError)):
        decode_database(descriptor, opener(delivered, late_error=fault == 'late-native-exit'), destination, admission=admitted)
    assert not destination.exists()
    partial = destination.with_name(destination.name + '.partial')
    assert partial.exists() and partial.stat().st_size <= (logical or {}).get('byte_count', len(decoded))


def test_native_capacity_refusal_precedes_member_open_and_partial_creation(tmp_path):
    descriptor, raw, _ = archive(tmp_path)
    @contextmanager
    def refusal(*_):
        raise RuntimeError('native capacity unavailable')
        yield
    @contextmanager
    def forbidden(_):
        pytest.fail('archive read before capacity admission')
        yield
    destination = tmp_path / 'decoded.sqlite'
    with pytest.raises(RuntimeError, match='capacity unavailable'):
        decode_database(descriptor, forbidden, destination, admission=refusal)
    assert not destination.exists() and not destination.with_name(destination.name + '.partial').exists()


def test_existing_output_is_not_overwritten_or_reclassified(tmp_path):
    descriptor, raw, _ = archive(tmp_path)
    destination = tmp_path / 'decoded.sqlite'
    destination.write_bytes(b'owned earlier result')
    with pytest.raises(FileExistsError):
        decode_database(descriptor, opener(raw), destination, admission=admitted)
    assert destination.read_bytes() == b'owned earlier result'


@pytest.mark.parametrize('fault', [None, 'admitted', 'outside-reference', 'late-exit', 'cap'])
def test_source_free_journal_preserves_native_admission_and_reader_closure(lattice_env, tmp_path, monkeypatch, fault):
    env = lattice_env
    attempt, run = fail_before_checkpoint(env, monkeypatch)
    if fault == 'admitted':
        env['store'].record_event(project_id=env['project']['project_id'], event_type='attempt.journal',
                                  subject_type='attempt', subject_id=attempt['attempt_id'],
                                  payload={'path': str(run.root), 'journal_id': run.root.name})
    prefix = f'model-runs/{run.root.name}/'
    members = {prefix + p.name: p.read_bytes() for p in run.root.iterdir()}
    if fault == 'outside-reference':
        name = prefix + 'start.json'
        value = json.loads(members[name])
        value['stdout'] = '../outside.log'
        members[name] = canonical_bytes(value)
    descriptor, _, _ = archive(tmp_path, members=members)
    workspace = tmp_path / 'work'
    workspace.mkdir()
    read = []

    @contextmanager
    def member(name):
        read.append(name)
        yield io.BytesIO(members[name])
        if fault == 'late-exit':
            raise OSError('native journal member failed at exit')

    from lattice.snapshot_verification import ObservedRecoveryCAS

    cas = ObservedRecoveryCAS(lambda _: None, lambda _: pytest.fail('unexpected CAS loan'))
    with env['store']._connect() as db:
        db.execute('BEGIN')
        run.root.rename(tmp_path / 'original-hidden')
        with open_catalogue(descriptor) as catalogue, archive_journal_census(
            db, catalogue, member, cas, workspace,
        ) as (census, historical):
            assert not historical
            kwargs = dict(admission=admitted, journal_census=census, max_files=32,
                          max_bytes=0 if fault == 'cap' else 1024**2)
            if fault is None:
                result = assess_journal(catalogue, run.root.name, member, workspace, **kwargs)
                assert result == {'proof_scope': 'journal-only', 'journal': run.root.name,
                                  'file_count': len(members), 'byte_count': sum(map(len, members.values())),
                                  'journal_state': 'initializer'}
                assert sorted(read) == sorted(members)
            else:
                reason = {'admitted': 'checkpoint pair is incomplete', 'outside-reference': 'inventory path is invalid',
                          'late-exit': 'failed at exit', 'cap': 'byte cap'}[fault]
                with pytest.raises(OSError, match=reason):
                    assess_journal(catalogue, run.root.name, member, workspace, **kwargs)
                if fault == 'cap':
                    assert read == []
    assert list(workspace.iterdir()) == []


@pytest.mark.parametrize('fault', [None, 'admitted', 'different-size', 'symlink', 'hard-link', 'late-drift', 'cap'])
def test_staged_journal_uses_native_semantics_in_place(lattice_env, tmp_path, monkeypatch, fault):
    from lattice.snapshot_verification import ObservedRecoveryCAS

    env = lattice_env
    attempt, run = fail_before_checkpoint(env, monkeypatch)
    if fault == 'admitted':
        env['store'].record_event(project_id=env['project']['project_id'], event_type='attempt.journal',
                                  subject_type='attempt', subject_id=attempt['attempt_id'],
                                  payload={'path': str(run.root), 'journal_id': run.root.name})
    prefix = f'model-runs/{run.root.name}/'
    members = {prefix + path.name: path.read_bytes() for path in run.root.iterdir()}
    descriptor, _, _ = archive(tmp_path, members=members)
    run.root.rename(tmp_path / 'hidden-original-journal')
    stage = tmp_path / 'private-native-batch'
    journal = stage / prefix
    journal.mkdir(parents=True)
    for name, data in members.items():
        (stage / name).write_bytes(data)
    working = tmp_path / 'native-work'
    working.mkdir()
    target = journal / 'progress.jsonl'

    if fault == 'different-size':
        target.write_bytes(b'changed byte count')
    elif fault == 'symlink':
        outside = tmp_path / 'outside-stage'
        target.rename(outside)
        target.symlink_to(outside)
    elif fault == 'hard-link':
        os.link(target, tmp_path / 'outside-stage')
    elif fault == 'late-drift':
        native_check = diagnostics._assess_one_model_run

        def swap_bytes_after_the_semantics(*args, **kwargs):
            state = native_check(*args, **kwargs)
            replacement = stage / 'replacement'
            replacement.write_bytes(target.read_bytes())
            replacement.replace(target)
            return state

        monkeypatch.setattr(diagnostics, '_assess_one_model_run', swap_bytes_after_the_semantics)

    @contextmanager
    def no_remote_member(_name):
        pytest.fail('staged journal attempted a fresh archive read')
        yield

    cas = ObservedRecoveryCAS(lambda _: None, lambda _: pytest.fail('fixture has no ancestral CAS'))
    with env['store']._connect() as db, open_catalogue(descriptor) as catalogue:
        db.execute('BEGIN')
        with archive_journal_census(db, catalogue, no_remote_member, cas, working) as (census, historical):
            kwargs = dict(journal_census=census, ancestry_checked=historical,
                          max_bytes=0 if fault == 'cap' else 1024**2, max_files=32)
            if fault is None:
                result = backup4_stream.assess_staged_journal(catalogue, run.root.name, stage, **kwargs)
                assert result == {'proof_scope': 'journal-only', 'journal': run.root.name,
                                  'file_count': len(members), 'byte_count': sum(map(len, members.values())),
                                  'journal_state': 'initializer'}
                assert {name: (stage / name).read_bytes() for name in members} == members
            else:
                expected = {'admitted': 'checkpoint pair is incomplete',
                            'different-size': 'differs from its verified declaration',
                            'symlink': 'redirected catalogue/source path',
                            'hard-link': 'differs from its verified declaration',
                            'late-drift': 'changed during native assessment',
                            'cap': 'byte cap'}[fault]
                with pytest.raises((OSError, ValueError), match=expected):
                    backup4_stream.assess_staged_journal(catalogue, run.root.name, stage, **kwargs)
    assert not list(working.iterdir())


@pytest.mark.parametrize('fault', [None, 'receipt', 'plans', 'late-close'])
def test_archive_journal_batch_preserves_exact_ordinal_and_waits_for_closure(tmp_path, fault):
    stage = tmp_path / 'private-batch'
    members = {}
    for journal in ('alpha', 'alpha-extra'):
        prefix = f'model-runs/{journal}/'
        for name in ('start.json', 'stdout.log', 'stderr.log', 'progress.jsonl'):
            path = stage / prefix / name
            path.parent.mkdir(parents=True, exist_ok=True)
            data = canonical_bytes({'event': 'start', 'invocation_id': journal}) if name == 'start.json' else b''
            path.write_bytes(data)
            members[prefix + name] = data
    descriptor, _, _ = archive(tmp_path, members=members)
    calls = []
    with open_catalogue(descriptor) as catalogue:
        plans = list(backup4_stream.archive_journal_plans(catalogue, max_bytes=1024**2, max_files=32))
        assert [(plan['ordinal'], plan['journal']) for plan in plans] == [(0, 'alpha-extra'), (1, 'alpha')]
        session = SimpleNamespace(active=True, members=catalogue, snapshot='1' * 64,
                                  scope=SimpleNamespace(repository_id='2' * 64),
                                  receipt_digest='3' * 64, manifest_digest='4' * 64)
        proof = {'contract': 'CustodyBackup4JournalBatch/1', 'snapshot': session.snapshot,
                 'repositoryId': session.scope.repository_id, 'receiptSha256': session.receipt_digest,
                 'manifestSha256': session.manifest_digest, 'plans': plans,
                 'fileCount': len(members), 'logicalBytes': sum(map(len, members.values())),
                 'selectorSha256': '5' * 64, 'nativeOutputSha256': '6' * 64}
        if fault == 'receipt':
            proof['receiptSha256'] = '0' * 64
        elif fault == 'plans':
            proof['plans'] = list(reversed(plans))

        @contextmanager
        def reader(opened, requested, *, byte_limit):
            assert opened is session and requested == plans and byte_limit == 1024**2
            calls.append('staged')
            try:
                yield SimpleNamespace(root=stage, proof=proof)
            finally:
                calls.append('closed')
            if fault == 'late-close':
                raise OSError('native custody scope refused late settlement')

        def run():
            return backup4_stream.assess_archive_journal_batch(
                session, iter(plans), read_journal_batch=reader, journal_census=None, byte_limit=1024**2,
                max_bytes=1024**2, max_files=32,
            )

        if fault is None:
            result = run()
            assert result['custody'] == proof
            assert [(r['ordinal'], r['journal'], r['journal_state']) for r in result['journals']] == [
                (0, 'alpha-extra', 'ordinary'), (1, 'alpha', 'ordinary')]
        else:
            with pytest.raises(OSError, match='late settlement' if fault == 'late-close' else 'differs from the requested'):
                run()
        assert calls == ['staged', 'closed']


@pytest.mark.parametrize('changed', [False, True])
def test_source_free_terminal_journal_checks_the_native_continuation_binding(lattice_env, tmp_path, changed):
    env = lattice_env
    _, run = initialize(env)
    checkpoint.bind_request(run, prompt='Retained input.', response_format='json-schema', resume_strategy='codex')
    finish_run_journal(run, 'interrupted')
    prefix = f'model-runs/{run.root.name}/'
    members = {prefix + path.name: path.read_bytes() for path in run.root.iterdir()}
    if changed:
        name = prefix + 'continuation.json'
        value = json.loads(members[name])
        value['generated_object']['binding']['sha256'] = '0' * 64
        members[name] = canonical_bytes(value)
    descriptor, _, _ = archive(tmp_path, members=members)
    workspace = tmp_path / 'work'
    workspace.mkdir()
    run.root.rename(tmp_path / 'original-hidden')

    @contextmanager
    def member(name):
        yield io.BytesIO(members[name])

    with closing(sqlite3.connect(':memory:')) as census, env['store']._connect() as db, open_catalogue(descriptor) as catalogue:
        db.execute('BEGIN')
        diagnostics._admitted_journals(db, census)
        kwargs = dict(admission=admitted, journal_census=census, max_bytes=1024**2, max_files=32)
        if changed:
            with pytest.raises(OSError, match='continuation is not bound'):
                assess_journal(catalogue, run.root.name, member, workspace, **kwargs)
        else:
            assert assess_journal(catalogue, run.root.name, member, workspace, **kwargs)['journal_state'] == 'terminal'
    assert list(workspace.iterdir()) == []


@pytest.mark.parametrize('fault', [None, 'wrong-state', 'changed-image', 'unexpected-sidecar', 'replaced-at-open'])
def test_decoded_sqlite_keeps_native_state_and_a_pinned_read(lattice_env, tmp_path, monkeypatch, fault):
    store = lattice_env['store']
    frozen = tmp_path / 'fixture.sqlite'
    with store._connect() as source:
        source.execute('BEGIN')
        expected = diagnostics.assess_database(source)['state_digest']
        with closing(sqlite3.connect(frozen)) as target:
            source.backup(target)
    original = frozen.read_bytes()
    descriptor, raw, _ = archive(tmp_path, decoded=original,
                                 state_digest='0' * 64 if fault == 'wrong-state' else expected)
    image = tmp_path / 'decoded.sqlite'
    decode_database(descriptor, opener(raw), image, admission=admitted)
    lattice_env['config'].data_root.rename(tmp_path / 'source-unavailable')
    if fault == 'changed-image':
        image.write_bytes(original[:-1] + bytes([original[-1] ^ 1]))
    elif fault == 'unexpected-sidecar':
        image.with_name(image.name + '-wal').write_bytes(b'foreign file')
    elif fault == 'replaced-at-open':
        connect = backup4_stream.job_connect

        def open_replacement(database, **kwargs):
            assert database.split('?')[0] == image.as_uri()
            image.rename(tmp_path / 'held-decoded.sqlite')
            image.write_bytes(original)
            return connect(database, **kwargs)

        monkeypatch.setattr(backup4_stream, 'job_connect', open_replacement)
    with open_catalogue(descriptor) as catalogue:
        if fault is None:
            with verified_database(catalogue, image) as (db, report):
                assert db.in_transaction
                assert report['state_digest'] == expected
                assert db.execute('SELECT project_id FROM projects').fetchone()[0] == lattice_env['project']['project_id']
            with pytest.raises(sqlite3.ProgrammingError, match='closed'):
                db.execute('SELECT 1')
        else:
            message = {'wrong-state': 'state differs', 'changed-image': 'member differs',
                       'unexpected-sidecar': 'not a standalone image',
                       'replaced-at-open': 'recovered database file identity changed'}[fault]
            with pytest.raises(OSError, match=message):
                with verified_database(catalogue, image):
                    pytest.fail('invalid recovered image was exposed')


@pytest.mark.parametrize('fault', [None, 'unobserved', 'unlisted', 'unsupported-history-pointer'])
def test_native_required_blobs_are_compared_to_both_inventory_and_readback(lattice_env, tmp_path, fault):
    from conftest import completed_invocation
    from lattice.snapshot_verification import ObservedRecoveryCAS

    completed_invocation(lattice_env, 'Fixture request.', 'Independently planted output.')
    root = lattice_env['config'].data_root
    baseline = diagnostics.assess_data_root(root)
    assert baseline['referenced_blob_count'] > 0
    selected = hashlib.sha256(b'Independently planted output.').hexdigest()
    members = {path.relative_to(root).as_posix(): path.read_bytes()
               for path in (root/'blobs').glob('*/*') if path.is_file()}
    observed = {name.rsplit('/', 1)[1]: (hashlib.sha256(raw).hexdigest(), len(raw)) for name, raw in members.items()}
    assert selected in observed
    if fault == 'unobserved':
        observed.pop(selected)
    elif fault == 'unlisted':
        members.pop(f'blobs/{selected[:2]}/{selected}')
    elif fault == 'unsupported-history-pointer':
        members['acceptance/historical-restore.json'] = b'{}'

    @contextmanager
    def borrow(_digest):
        pytest.fail('opaque objects must be verified by the completed batch, not individually staged')
        yield

    frozen = tmp_path/'fixture.sqlite'
    with lattice_env['store']._connect() as db, closing(sqlite3.connect(frozen)) as output:
        db.backup(output)
    descriptor, compressed, _ = archive(tmp_path, decoded=frozen.read_bytes(), members=members,
                                       state_digest=baseline['state_digest'])
    recovered = tmp_path/'decoded.sqlite'
    decode_database(descriptor, opener(compressed), recovered, admission=admitted)
    root.rename(tmp_path/'source-unavailable')
    cas = ObservedRecoveryCAS(observed.get, borrow)
    with open_catalogue(descriptor) as catalogue, verified_database(catalogue, recovered) as (db, _):
        if fault is None:
            result = assess_required_blobs(db, catalogue, cas, tmp_path)
            assert result['proof_scope'] == 'required-blobs-only'
            assert result['referenced_blob_count'] == baseline['referenced_blob_count']
            assert result['referenced_blob_bytes'] == baseline['referenced_blob_bytes']
            assert len(result['required_blobs_sha256']) == 64
        elif fault == 'unsupported-history-pointer':
            @contextmanager
            def member(path):
                yield io.BytesIO(members[path])

            with pytest.raises(OSError, match='pointer has no ledger authority'):
                with archive_journal_census(db, catalogue, member, cas, tmp_path):
                    pytest.fail('unadmitted historical pointer reached journal verification')
        else:
            message = 'completed archive byte evidence' if fault == 'unobserved' else 'absent from the original inventory'
            with pytest.raises(OSError, match=message):
                assess_required_blobs(db, catalogue, cas, tmp_path)


def test_archive_journal_interruption_resumes_an_exact_admitted_prefix(lattice_env, tmp_path, monkeypatch):
    from lattice.snapshot_verification import ObservedRecoveryCAS

    root = lattice_env['config'].data_root
    journals = [fail_before_checkpoint(lattice_env, monkeypatch)[1] for _ in range(2)]
    members = {path.relative_to(root).as_posix(): path.read_bytes()
               for journal in journals for path in journal.root.iterdir()}
    frozen = tmp_path / 'frozen.sqlite'
    with lattice_env['store']._connect() as source, closing(sqlite3.connect(frozen)) as target:
        source.backup(target)
    descriptor, compressed, _ = archive(tmp_path, decoded=frozen.read_bytes(), members=members)
    recovered = tmp_path / 'recovered.sqlite'
    decode_database(descriptor, opener(compressed), recovered, admission=admitted)
    root.rename(tmp_path / 'source-unavailable')
    requested = []

    @contextmanager
    def member(name):
        requested.append(name)
        yield io.BytesIO(members[name])

    cas = ObservedRecoveryCAS(lambda _: None, lambda _: pytest.fail('fixture has no ancestral CAS'))

    @contextmanager
    def run(**changes):
        options = dict(admission=admitted, archive_input_sha256='1' * 64, verifier_sha256='2' * 64,
                       max_bytes=1024**2, max_files=32)
        options.update(changes)
        with open_catalogue(descriptor) as catalogue, verified_database(catalogue, recovered) as (db, _):
            with closing(iter_archive_journals(db, catalogue, member, cas, tmp_path, **options)) as outcomes:
                yield outcomes

    with run() as interrupted:
        first = next(interrupted)
    assert first['journal_state'] == 'initializer'
    assert first['ordinal'] == 0
    assert len(requested) == first['file_count']
    assert all(name.startswith('model-runs/' + first['journal'] + '/') for name in requested)

    requested.clear()
    with run(admitted_prefix=[first]) as resumed:
        outcomes = list(resumed)
    assert outcomes[0] == first
    assert [outcome['ordinal'] for outcome in outcomes] == [0, 1]
    assert {outcome['journal'] for outcome in outcomes} == {journal.root.name for journal in journals}
    assert all(name.startswith('model-runs/' + outcomes[1]['journal'] + '/') for name in requested)
    assert len(requested) == outcomes[1]['file_count']

    requested.clear()
    for changes in (dict(archive_input_sha256='f' * 64, admitted_prefix=[first]),
                    dict(admitted_prefix=[outcomes[1]]),
                    dict(admitted_prefix=[{**first, 'ordinal': False}])):
        with pytest.raises(OSError, match='prefix differs'):
            with run(**changes) as results:
                next(results)
        assert not requested
    with pytest.raises(OSError, match='prefix exceeds'):
        with run(admitted_prefix=[*outcomes, first]) as results:
            list(results)
    assert not requested


@pytest.mark.parametrize('name', ['model-runs', 'model-runs/one'])
def test_journal_plan_refuses_a_namespace_file_in_place_of_a_directory(tmp_path, name):
    from lattice.backup4_stream import _archive_journal_plans
    from lattice.snapshot_index import DEFAULT_LIMITS

    descriptor, _, _ = archive(tmp_path, members={name: b'not a journal directory'})
    with open_catalogue(descriptor) as catalogue, pytest.raises(OSError, match='directory|inside a journal'):
        list(_archive_journal_plans(catalogue, DEFAULT_LIMITS, max_bytes=1024**2, max_files=10))


def test_archive_application_assessment_matches_native_snapshot_without_its_source(lattice_env, tmp_path, monkeypatch):
    from conftest import completed_invocation
    from lattice import snapshot
    from lattice.snapshot_verification import ObservedRecoveryCAS

    cfg = lattice_env['config']
    completed_invocation(lattice_env, 'Native application fixture.', 'Observed immutable answer.')
    _, run = fail_before_checkpoint(lattice_env, monkeypatch)
    expected_state = diagnostics.assess_data_root(cfg.data_root)['state_digest']
    saved = snapshot.create_snapshot(cfg.data_root, reason='archive application fixture',
                                     source_revision='synthetic', schema_version=None,
                                     state_digest=expected_state)
    native = diagnostics.assess_backup(saved)
    header_sha = hashlib.sha256((saved/'snapshot.json').read_bytes()).hexdigest()
    index = tmp_path/'native-catalogue.sqlite'
    build_catalogue(saved, index, admission=admitted, expected_snapshot_sha256=header_sha, max_database_bytes=1024**2)
    descriptor = seal_catalogue(index)
    members = {path.relative_to(saved).as_posix(): path.read_bytes()
               for path in saved.rglob('*') if path.is_file()}
    observed = {name.rsplit('/', 1)[1]: (hashlib.sha256(data).hexdigest(), len(data))
                for name, data in members.items() if name.startswith('blobs/')}
    cfg.data_root.rename(tmp_path/'hidden-original')
    assert not saved.exists()

    requested = []
    receipts = []
    unexpected_sidecar = None

    @contextmanager
    def member(name):
        requested.append(name)
        yield io.BytesIO(members[name])
        if unexpected_sidecar is not None and name.endswith('/progress.jsonl'):
            unexpected_sidecar.write_bytes(b'changed after database assessment')

    borrowed = ObservedRecoveryCAS(observed.get, lambda _: pytest.fail('opaque fixture must not borrow CAS files'))
    decoded = tmp_path/'restored.sqlite'
    decode_database(descriptor, member, decoded, admission=admitted)
    assert requested.pop() == 'lattice.sqlite3.gz'

    def verify(**overrides):
        parameters = dict(
            admission=admitted, snapshot_sha256=header_sha, archive_input_sha256='a' * 64,
            verifier_sha256='b' * 64, journal_namespace=[run.root.name], max_bytes=1024**2,
            max_files=32, admit_journal=receipts.append,
        )
        parameters.update(overrides)
        with open_catalogue(descriptor) as catalogue:
            return assess_archive_application(catalogue, decoded, member, borrowed, tmp_path, **parameters)

    with pytest.raises(OSError, match='catalogue'):
        verify(snapshot_sha256='0' * 64)
    with pytest.raises(OSError, match='directory membership'):
        verify(journal_namespace=[])
    with pytest.raises(OSError, match='directory membership'):
        verify(journal_namespace=['empty-journal', run.root.name])
    assert not requested and not receipts

    result = verify()
    assert result['proof_scope'] == 'application-semantics-only'
    assert result['database']['state_digest'] == native['state_digest']
    assert result['model_runs'] == native['model_runs']
    for field in ('referenced_blob_count', 'referenced_blob_bytes'):
        assert result['required_blobs'][field] == native[field]
    assert len(receipts) == 1
    assert len(requested) == receipts[0]['file_count']

    requested.clear()
    assert verify(admitted_prefix=tuple(receipts)) == result
    assert not requested and len(receipts) == 1

    receipts.clear()
    unexpected_sidecar = decoded.with_name(decoded.name + '-wal')
    with pytest.raises(OSError, match='not a standalone image'):
        verify()
    assert unexpected_sidecar.is_file()
    assert receipts == [], 'database drift must refuse before accepting a resume checkpoint'


@pytest.mark.parametrize('fault', [None, 'late-exit', 'different-receipt', 'duplicate', 'omission', 'capacity'])
def test_archive_journal_namespace_reuses_the_exact_closed_custody_listing(tmp_path, fault):
    paths = ['', 'blobs', 'model-runs', 'model-runs/journal', 'model-runs/journal/deep',
             'model-runs/empty']
    session = SimpleNamespace(
        original_root=tmp_path / 'hidden-source', snapshot='1' * 64,
        scope=SimpleNamespace(repository_id='2' * 64), receipt_digest='3' * 64,
        manifest_digest='4' * 64, namespace={'sha256': '5' * 64},
        seal={'original': {'directoryCount': len(paths)}},
    )
    expected = {
        'contract': 'CustodyBackup4ArchiveNamespace/1', 'scope': 'namespace-and-file-metadata-only',
        'snapshot': session.snapshot, 'repositoryId': session.scope.repository_id,
        'receiptSha256': session.receipt_digest, 'manifestSha256': session.manifest_digest,
        'directoryNamespaceSha256': session.namespace['sha256'], 'listingSha256': '6' * 64,
        'directoryCount': len(paths),
    }
    calls = []

    def compare(archive, workspace, *, maximum_listing_bytes, scratch_database_bytes, on_progress, on_verified_directory):
        assert archive is session and workspace == tmp_path
        assert maximum_listing_bytes == scratch_database_bytes == 1024**2 and on_progress is None
        calls.append('one exact listing')
        actual = paths[:-1] if fault == 'omission' else paths
        if fault == 'duplicate':
            actual = [*paths[:-1], 'model-runs/journal']
        for path in actual:
            on_verified_directory(path, 0o700)
        if fault == 'late-exit':
            raise OSError('native compare did not settle')
        return {**expected, 'receiptSha256': '0' * 64} if fault == 'different-receipt' else expected

    options = {'assess_namespace': compare, 'maximum_listing_bytes': 1024**2,
               'scratch_database_bytes': 1024**2, 'roster_database_bytes': 1 if fault == 'capacity' else 1024**2}
    if fault is None:
        with verify_archive_journal_namespace(session, tmp_path, **options) as (proof, names):
            assert proof == expected
            assert list(names) == ['empty', 'journal']
    else:
        reason = {'late-exit': 'did not settle', 'different-receipt': 'another archive session',
                  'duplicate': 'repeats a journal', 'omission': 'differs from its seal',
                  'capacity': 'workspace allowance'}[fault]
        with pytest.raises(OSError, match=reason):
            with verify_archive_journal_namespace(session, tmp_path, **options):
                pytest.fail('unsettled, different or invalid directory proof was exposed')
    assert calls == ([] if fault == 'capacity' else ['one exact listing'])
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize('fault', [None, 'different-original', 'different-receipt',
                                   'different-catalogue', 'partial', 'count', 'unsettled', 'listing'])
def test_native_archive_input_binds_complete_matching_custody_proofs(tmp_path, fault):
    from lattice.backup4_stream import native_archive_application_input

    session = SimpleNamespace(
        active=True, members=object(), original_root=tmp_path/'offline-original',
        snapshot='1' * 64, scope=SimpleNamespace(repository_id='2' * 64),
        receipt_digest='3' * 64, manifest_digest='4' * 64,
        namespace={'sha256': '5' * 64}, descriptor={'catalogue': {'sha256': '6' * 64}},
        seal={'original': {'fileCount': 7, 'logicalBytes': 100, 'directoryCount': 2}},
    )
    binding = {'snapshot': session.snapshot, 'repositoryId': session.scope.repository_id,
               'receiptSha256': session.receipt_digest, 'manifestSha256': session.manifest_digest}
    namespace = {'contract': 'CustodyBackup4ArchiveNamespace/1',
                 'scope': 'namespace-and-file-metadata-only', **binding,
                 'directoryNamespaceSha256': session.namespace['sha256'], 'listingSha256': '7' * 64,
                 'fileCount': 7, 'logicalBytes': 100, 'directoryCount': 2}
    coverage = {'contract': 'CustodyBackup4PayloadCoverage/1', 'scope': 'all-original-file-bytes',
                'archive': {**binding, 'archiveRoot': str(session.original_root), 'catalogueSha256': '6' * 64},
                'planSha256': '8' * 64, 'acceptedUnitSha256': ['9' * 64],
                'fileCount': 7, 'logicalBytes': 100}
    if fault == 'different-original':
        coverage['archive']['archiveRoot'] = str(tmp_path/'another-original')
    elif fault == 'different-receipt':
        coverage['archive']['receiptSha256'] = '0' * 64
    elif fault == 'different-catalogue':
        coverage['archive']['catalogueSha256'] = '0' * 64
    elif fault == 'partial':
        coverage['scope'] = 'one-cut'
    elif fault == 'count':
        coverage['fileCount'] = 6
    elif fault == 'unsettled':
        coverage['acceptedUnitSha256'] = []
    elif fault == 'listing':
        namespace['listingSha256'] = ''
    if fault is not None:
        with pytest.raises(OSError, match='archive|coverage'):
            native_archive_application_input(session, namespace, coverage)
        return

    expected = hashlib.sha256(canonical_bytes({'namespace': namespace, 'payload': coverage})).hexdigest()
    assert native_archive_application_input(session, namespace, coverage) == expected
    assert native_archive_application_input(session, namespace, {**coverage, 'acceptedUnitSha256': ['a' * 64]}) != expected
    session.members = None
    with pytest.raises(OSError, match='active archive and catalogue'):
        native_archive_application_input(session, namespace, coverage)


def test_archive_application_accepts_custody_directory_order_without_changing_resume_order(lattice_env, tmp_path):
    from lattice import snapshot
    from lattice.snapshot_verification import ObservedRecoveryCAS

    config = lattice_env['config']
    for name in ('journal', 'journal-extra'):
        journal = config.runs / name
        journal.mkdir(parents=True)
        (journal / 'start.json').write_bytes(canonical_bytes({'event': 'start', 'invocation_id': name}))
        for stream in ('stdout.log', 'stderr.log', 'progress.jsonl'):
            (journal / stream).touch()
    native = diagnostics.assess_data_root(config.data_root)
    saved = snapshot.create_snapshot(config.data_root, reason='custody directory order fixture',
                                     source_revision='synthetic', schema_version=None,
                                     state_digest=native['state_digest'])
    header_sha = hashlib.sha256((saved / 'snapshot.json').read_bytes()).hexdigest()
    index = tmp_path / 'custody-order.sqlite'
    build_catalogue(saved, index, admission=admitted, expected_snapshot_sha256=header_sha,
                    max_database_bytes=1024**2)
    descriptor = seal_catalogue(index)
    members = {path.relative_to(saved).as_posix(): path.read_bytes()
               for path in saved.rglob('*') if path.is_file()}
    original_directories = []
    for address, directories, _, _ in os.fwalk(saved, follow_symlinks=False):
        directories.sort()  # Custody records native directories in this order.
        path = Path(address)
        if path.parent == saved / 'model-runs':
            original_directories.append(path.name)
    assert original_directories == ['journal', 'journal-extra']
    config.data_root.rename(tmp_path / 'held-custody-original')
    requested = []
    receipts = []

    @contextmanager
    def member(name):
        requested.append(name)
        yield io.BytesIO(members[name])

    image = tmp_path / 'custody-decoded.sqlite'
    decode_database(descriptor, member, image, admission=admitted)
    requested.clear()
    observed = {name.rsplit('/', 1)[1]: (hashlib.sha256(raw).hexdigest(), len(raw))
                for name, raw in members.items() if name.startswith('blobs/')}
    cas = ObservedRecoveryCAS(observed.get, lambda _: pytest.fail('fixture has no structured CAS'))

    def assess(names, prefix=()):
        with open_catalogue(descriptor) as catalogue:
            return assess_archive_application(
                catalogue, image, member, cas, tmp_path, admission=admitted,
                snapshot_sha256=header_sha, archive_input_sha256='a' * 64, verifier_sha256='b' * 64,
                journal_namespace=iter(names), max_bytes=1024**2, max_files=32,
                admitted_prefix=prefix, admit_journal=receipts.append,
            )

    with pytest.raises(OSError, match='directory membership'):
        assess(['journal', 'journal', 'journal-extra'])
    assert not requested and not receipts
    result = assess(original_directories)
    assert result['model_runs'] == native['model_runs']
    assert [row['journal'] for row in receipts] == ['journal-extra', 'journal']
    requested.clear()
    assert assess(reversed(original_directories), prefix=tuple(receipts)) == result
    assert not requested and len(receipts) == 2


def test_archive_cas_counts_live_borrows_and_requires_active_admission(tmp_path):
    contents = [b'first content', b'second content']
    digests = [hashlib.sha256(raw).hexdigest() for raw in contents]
    members = {f'blobs/{sha[:2]}/{sha}': raw for sha, raw in zip(digests, contents)}
    observed = {sha: (sha, len(raw)) for sha, raw in zip(digests, contents)}
    descriptor, _, _ = archive(tmp_path, members=members)
    budget = 3 * os.statvfs(tmp_path).f_frsize
    admissions = []
    opened = []

    @contextmanager
    def admit(path, planned):
        admissions.append((path, planned))
        yield
        admissions.append('released')

    @contextmanager
    def member(name):
        opened.append(name)
        yield io.BytesIO(members[name])

    with open_catalogue(descriptor) as catalogue:
        with archive_cas_scope(catalogue, member, observed.get, tmp_path, admission=admit,
                               max_workspace_bytes=budget) as cas:
            with cas.borrow(digests[0]) as first:
                assert first.read_bytes() == contents[0]
                assert first.stat().st_mode & 0o777 == 0o600
                with pytest.raises(SnapshotResourceRefusal, match='aggregate workspace'):
                    with cas.borrow(digests[1]):
                        pytest.fail('second active borrow exceeded the admitted aggregate cap')
                assert len(opened) == 1
            assert not first.exists()
            with cas.borrow(digests[1]) as second:
                assert second.read_bytes() == contents[1]
            assert not second.exists()
        with pytest.raises(OSError, match='admission is closed'):
            with cas.borrow(digests[0]):
                pytest.fail('closed workspace admission exposed a member')
    assert admissions == [(tmp_path, budget), 'released']
    assert opened == list(members)
    assert not list(tmp_path.glob('archive-cas-*'))


@pytest.mark.parametrize('fault', ['no-observation', 'same-size-replacement', 'late-exit'])
def test_archive_cas_never_yields_unverified_bytes(tmp_path, fault):
    data = b'exact structured member'
    digest = hashlib.sha256(data).hexdigest()
    name = f'blobs/{digest[:2]}/{digest}'
    descriptor, _, _ = archive(tmp_path, members={name: data})
    calls = []
    observed = {} if fault == 'no-observation' else {digest: (digest, len(data))}

    @contextmanager
    def member(requested):
        calls.append(requested)
        yield io.BytesIO(data.upper() if fault == 'same-size-replacement' else data)
        if fault == 'late-exit':
            raise OSError('native CAS stream failed at exit')

    expected = {'no-observation': 'completed archive byte evidence',
                'same-size-replacement': 'differs from original catalogue',
                'late-exit': 'failed at exit'}[fault]
    with open_catalogue(descriptor) as catalogue:
        with archive_cas_scope(catalogue, member, observed.get, tmp_path, admission=admitted,
                               max_workspace_bytes=1024**2) as cas:
            with pytest.raises(OSError, match=expected):
                with cas.borrow(digest):
                    pytest.fail('bad or rejected archive member reached structured interpretation')
    assert calls == ([] if fault == 'no-observation' else [name])
    assert not list(tmp_path.glob('archive-cas-*'))


def test_native_two_receipt_ancestry_through_archive_cas(restore_chain, tmp_path, monkeypatch):
    from lattice import snapshot_verification as native
    from test_snapshot_independent import check_restored

    root = restore_chain['two']
    expected = check_restored(root)
    pointer_name = 'acceptance/historical-restore.json'
    pointer = (root / pointer_name).read_bytes()
    members = {path.relative_to(root).as_posix(): path.read_bytes()
               for path in (root / 'blobs').glob('*/*') if path.is_file()}
    observed = {name.rsplit('/', 1)[1]: (hashlib.sha256(raw).hexdigest(), len(raw))
                for name, raw in members.items()}
    members[pointer_name] = pointer
    descriptor, compressed, _ = archive(tmp_path, decoded=(root / 'lattice.sqlite3').read_bytes(), members=members)
    decoded = tmp_path / 'archive-image.sqlite'
    decode_database(descriptor, opener(compressed), decoded, admission=admitted)
    root.rename(tmp_path / 'hidden-original')
    assert not root.exists()
    requests = set()

    @contextmanager
    def member(name):
        requests.add(name)
        yield io.BytesIO(members[name])

    workspace = tmp_path / 'admitted-workspace'
    workspace.mkdir()
    history_spools = []
    real_spool = native.validation_spool

    def spool(path, limits):
        if path.name == 'history.sqlite3':
            assert path.parent.parent == workspace
            history_spools.append(path)
        return real_spool(path, limits)

    monkeypatch.setattr(native, 'validation_spool', spool)
    with open_catalogue(descriptor) as catalogue:
        with archive_cas_scope(catalogue, member, observed.get, workspace, admission=admitted,
                               max_workspace_bytes=16 * 1024**2) as cas:
            with verified_database(catalogue, decoded) as (connection, _):
                with archive_journal_census(connection, catalogue, member, cas, workspace):
                    assert pointer_name in requests
                found = native.verify_historical_restore(connection, root / 'blobs', pointer=pointer,
                                                         cas=cas, spool_directory=workspace)
    assert found == expected and found['receipt_count'] == 2
    assert len(history_spools) == 1 and not history_spools[0].exists()
    assert any(name.startswith('blobs/') for name in requests) and members.keys() - requests
    assert not list(workspace.iterdir())
