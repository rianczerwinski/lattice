"""Exact declarations and recovery boundaries, never payload recoverability."""
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys

import pytest

from lattice import backup4_catalogue as subject
from lattice.canonical import canonical_bytes


@contextmanager
def admitted(path, planned):
    assert planned >= 2 * 65536
    yield


def original(tmp_path, *, count=257, mutate_rows=None):
    source = tmp_path / 'backups' / '20261028T031224-1c462914-220'
    source.mkdir(parents=True)
    rows = [{'path': 'lattice.sqlite3.gz', 'sha256': 'a' * 64, 'mode': 0o600, 'byte_count': 123}]
    rows += [{'path': f'blobs/{i:08d}', 'sha256': 'b' * 64, 'mode': 0o644, 'byte_count': i} for i in range(count - 2)]
    rows += [{'path': 'operator-token', 'sha256': 'c' * 64, 'mode': 0o600, 'byte_count': 65}]
    if mutate_rows:
        rows = mutate_rows(rows)
    raw = b''.join(canonical_bytes(row) + b'\n' for row in rows)
    (source / 'inventory.jsonl').write_bytes(raw)
    header = {'contract_version': 'LatticeBackup/4.0', 'inventory': {'path': 'inventory.jsonl', 'encoding': 'canonical-jsonl-v1',
              'byte_count': len(raw), 'item_count': len(rows), 'sha256': hashlib.sha256(raw).hexdigest()},
              'database': {'path': 'lattice.sqlite3.gz', 'encoding': 'gzip', 'byte_count': 4096, 'sha256': 'd' * 64}}
    (source / 'snapshot.json').write_bytes(canonical_bytes(header))
    # No payload file exists, including operator-token. Metadata indexing must
    # neither demand payload staging nor open credentials.
    return source, rows


def build(source, path, **kwargs):
    return subject.build_catalogue(source, path, admission=admitted, expected_snapshot_sha256=hashlib.sha256((source / 'snapshot.json').read_bytes()).hexdigest(), max_database_bytes=1024**2, **kwargs)


def test_resume_committed_cursor_and_exact_independent_membership(tmp_path):
    source, expected = original(tmp_path)
    path = tmp_path / 'catalogue.sqlite'
    first = build(source, path, max_batches=1)
    assert first['committed_rows'] == 128 and first['state'] == 'active'
    with sqlite3.connect(path) as db:
        assert db.execute('SELECT COUNT(*) FROM entry').fetchone() == (128,)
    done = build(source, path)
    assert done['state'] == 'complete' and done['committed_rows'] == len(expected)
    descriptor = subject.seal_catalogue(path)
    assert descriptor['proof_scope'] == 'original-declarations-only'
    with subject.open_catalogue(descriptor) as db:
        actual = list(subject.iter_entries(db))
        assert [{k: v for k, v in row.items() if k != 'ordinal'} for row in actual] == expected
        assert list(subject.iter_entries(db, after_ordinal=127, limit=2)) == actual[128:130]
    # A resumed completed build leaves the sealed byte identity intact.
    assert build(source, path) == done
    assert subject.seal_catalogue(path) == descriptor


def test_process_death_preserves_previous_committed_batch(tmp_path):
    source, _ = original(tmp_path)
    path = tmp_path / 'catalogue.sqlite'
    code = '''from contextlib import nullcontext
from lattice.backup4_catalogue import build_catalogue
import os,sys,hashlib
from pathlib import Path
build_catalogue(sys.argv[1],sys.argv[2],expected_snapshot_sha256=hashlib.sha256((Path(sys.argv[1])/'snapshot.json').read_bytes()).hexdigest(),admission=lambda *_:nullcontext(),max_database_bytes=1048576,on_checkpoint=lambda _:os._exit(77))
'''
    result = subprocess.run([sys.executable, '-c', code, str(source), str(path)], cwd=Path(subject.__file__).parents[1], capture_output=True)
    assert result.returncode == 77, result.stderr
    with sqlite3.connect(path) as db:
        assert db.execute('SELECT COUNT(*) FROM entry').fetchone() == (128,)
    assert build(source, path)['committed_rows'] == 257


def test_capacity_refusal_precedes_any_source_or_database_read(tmp_path):
    @contextmanager
    def refused(*_):
        raise RuntimeError('native lease unavailable')
        yield
    with pytest.raises(RuntimeError, match='lease unavailable'):
        subject.build_catalogue(tmp_path / 'absent', tmp_path / 'absent.sqlite', admission=refused, expected_snapshot_sha256='a' * 64)
    assert not (tmp_path / 'absent.sqlite').exists()


def test_changed_source_and_changed_configuration_cannot_resume(tmp_path):
    source, _ = original(tmp_path)
    path = tmp_path / 'catalogue.sqlite'
    build(source, path, max_batches=1)
    with pytest.raises(ValueError, match='binding differs'):
        subject.build_catalogue(source, path, admission=admitted, expected_snapshot_sha256=hashlib.sha256((source / 'snapshot.json').read_bytes()).hexdigest(), max_database_bytes=2 * 1024**2)
    inventory = source / 'inventory.jsonl'
    raw = inventory.read_bytes()
    inventory.write_bytes(raw)
    with pytest.raises(ValueError, match='binding differs'):
        build(source, path)


@pytest.mark.parametrize('fault', ['duplicate', 'prefix', 'unknown', 'reserved'])
def test_invalid_original_declarations_refused(tmp_path, fault):
    def mutate(rows):
        if fault == 'duplicate':
            rows[-1] = rows[1]
        elif fault == 'prefix':
            rows[-3]['path'], rows[-2]['path'], rows[-1]['path'] = 'a', 'a-b', 'a/c'
        elif fault == 'unknown':
            rows[-1]['surprise'] = True
        else:
            rows[-1]['path'] = 'snapshot.json'
        return rows
    source, _ = original(tmp_path, mutate_rows=mutate)
    with pytest.raises((ValueError, OSError)):
        build(source, tmp_path / 'catalogue.sqlite')


def test_sqlite_page_cap_does_not_advance_rolled_back_batch(tmp_path):
    source, _ = original(tmp_path, count=600)
    path = tmp_path / 'small.sqlite'
    with pytest.raises(sqlite3.OperationalError, match='full'):
        subject.build_catalogue(source, path, admission=admitted, expected_snapshot_sha256=hashlib.sha256((source / 'snapshot.json').read_bytes()).hexdigest(), max_database_bytes=65536)
    with sqlite3.connect(path) as db:
        progress = json.loads(db.execute("SELECT value FROM meta WHERE key='progress'").fetchone()[0])
        assert db.execute('SELECT COUNT(*) FROM entry').fetchone()[0] == progress['committed_rows']
        assert progress['state'] == 'active'
    assert path.stat().st_size <= 65536


def test_independent_validator_rejects_false_producer_even_when_db_digest_rebound(tmp_path):
    source, _ = original(tmp_path)
    path = tmp_path / 'catalogue.sqlite'
    build(source, path)
    descriptor = subject.seal_catalogue(path)
    with sqlite3.connect(path) as db:
        db.execute("UPDATE entry SET mode=420 WHERE path='operator-token'")
    # The producer's new DB digest cannot manufacture original membership.
    descriptor['catalogue']['sha256'] = hashlib.sha256(path.read_bytes()).hexdigest()
    descriptor['generated_object']['sources'][2]['sha256'] = descriptor['catalogue']['sha256']
    with pytest.raises(ValueError, match='membership differs'):
        with subject.open_catalogue(descriptor):
            pass


def test_source_free_validation_and_source_tokens_survive_relocation(tmp_path):
    source, _ = original(tmp_path)
    path = tmp_path / 'catalogue.sqlite'
    build(source, path)
    descriptor = subject.seal_catalogue(path)
    source.rename(source.with_name('preserved-source'))
    with subject.open_catalogue(descriptor) as db:
        assert len(list(subject.iter_entries(db, limit=3))) == 3
    assert descriptor['intent']['binding']['controls']['snapshot.json']['token']
    assert descriptor['intent']['binding']['database']['sha256'] == 'd' * 64


def test_pinned_request_rejects_a_different_original_before_creating_catalogue(tmp_path):
    source, _ = original(tmp_path)
    path = tmp_path / 'catalogue.sqlite'
    with pytest.raises(ValueError, match='pinned request'):
        subject.build_catalogue(source, path, admission=admitted, expected_snapshot_sha256='0' * 64)
    assert not path.exists()


def test_native_counter_encoding_preserves_nanoseconds_exactly(tmp_path):
    source, _ = original(tmp_path)
    before = (source / 'snapshot.json').stat()
    token = subject._token(before)
    assert int(token[3]) == before.st_mtime_ns
    assert int(token[4]) == before.st_ctime_ns
    assert json.loads(canonical_bytes(token)) == token


def test_restored_catalogue_location_does_not_rewrite_original_descriptor(tmp_path):
    source, _ = original(tmp_path)
    path = tmp_path / 'catalogue.sqlite'
    build(source, path)
    descriptor = subject.seal_catalogue(path)
    before = canonical_bytes(descriptor)
    restored = tmp_path / 'downloaded.sqlite'
    path.rename(restored)
    with subject.open_catalogue(descriptor, catalogue_path=restored) as db:
        assert len(list(subject.iter_entries(db, limit=2))) == 2
    assert canonical_bytes(descriptor) == before


def test_forged_inventory_descriptor_cannot_escape_retained_original_header(tmp_path):
    source, _ = original(tmp_path)
    path = tmp_path / 'catalogue.sqlite'
    build(source, path)
    with sqlite3.connect(path) as db:
        intent = json.loads(db.execute("SELECT value FROM meta WHERE key='intent'").fetchone()[0])
        intent['binding']['inventory']['sha256'] = '0' * 64
        db.execute("UPDATE meta SET value=? WHERE key='intent'", (json.dumps(intent),))
    with pytest.raises(ValueError, match='original header binding differs'):
        subject.seal_catalogue(path)


def test_native_entry_reports_capacity_deferral_without_reading_source(tmp_path, capsys):
    gate = tmp_path / 'capacity.py'
    gate.write_text("from contextlib import contextmanager\nclass InsufficientSpace(RuntimeError): pass\n@contextmanager\ndef reservation(*args, **kwargs):\n    raise InsufficientSpace('owner lease holds headroom')\n    yield\n")
    destination = tmp_path / 'never.sqlite'
    assert subject.main(['--source', str(tmp_path / 'absent'), '--catalogue', str(destination),
                         '--capacity-tool', str(gate), '--expected-snapshot-sha256', 'a' * 64]) == 0
    observation = json.loads(capsys.readouterr().out)
    assert observation['state'] == 'deferred' and 'owner lease' in observation['reason']
    assert not destination.exists()
