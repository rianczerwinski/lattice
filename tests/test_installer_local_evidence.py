"""Independent planted bytes judge diagnostic encoding and retirement."""
from contextlib import contextmanager
import hashlib
import io
import json
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from ops import installer_local_evidence as candidate


@pytest.fixture
def evidence(tmp_path):
    home = tmp_path/'backups/local-upgrades'/('a'*32)
    source = home/'capture-candidates'/('b'*32)/'lattice.sqlite3'
    source.parent.mkdir(parents=True)
    body = b'planted independent diagnostic bytes\n'*1000 + os.urandom(1381)
    source.write_bytes(body)
    source.chmod(0o600)
    (home/'status.json').write_text(json.dumps({'phase':'failed','error':'interrupted copy'}))
    @contextmanager
    def lock():
        yield
    def write(path, raw, *, mode):
        path.write_bytes(raw)
        path.chmod(mode)
    owner = SimpleNamespace(DEFAULT_DATA_ROOT=tmp_path, maintenance_lock=lock,
        read_maintenance_record=lambda:None, write_atomic=write, sync_directory=lambda path:None)
    return owner, home, source, body


def test_exact_bytes_survive_raw_retirement(evidence):
    owner, home, source, body = evidence
    result = candidate.compact(owner, home, source, maximum_encoded_bytes=1024**2, unit_bytes=8192)
    assert not source.exists() and result['phase'] == 'raw-retired'
    assert result['source_sha256'] == hashlib.sha256(body).hexdigest()
    output = io.BytesIO()
    candidate.decode(home/'retained-evidence'/source.parent.name, result, output)
    assert output.getvalue() == body
    restored = home/'independent-restored-diagnostic'
    restored.write_bytes(output.getvalue())
    candidate.restore_metadata(restored, result)
    assert candidate.attributes(restored) == result['source_attributes']
    assert restored.stat().st_mtime_ns == result['source_identity'][3]


def test_interrupted_encoding_reuses_completed_unit(evidence, monkeypatch):
    owner, home, source, body = evidence
    save = candidate.save
    def interrupt(i, path, value):
        save(i, path, value)
        if len(value.get('units', [])) == 1:
            raise InterruptedError('planted loss after first durable unit')
    monkeypatch.setattr(candidate, 'save', interrupt)
    with pytest.raises(InterruptedError):
        candidate.compact(owner, home, source, maximum_encoded_bytes=1024**2, unit_bytes=8192)
    assert source.read_bytes() == body
    first = home/'retained-evidence'/source.parent.name/'000000.gz'
    token = (first.stat().st_ino, first.stat().st_mtime_ns, first.read_bytes())
    monkeypatch.setattr(candidate, 'save', save)
    candidate.compact(owner, home, source, maximum_encoded_bytes=1024**2, unit_bytes=8192)
    assert (first.stat().st_ino, first.stat().st_mtime_ns, first.read_bytes()) == token


def test_corrupt_encoded_unit_prevents_raw_retirement(evidence, monkeypatch):
    owner, home, source, body = evidence
    save = candidate.save
    def corrupt(i, path, value):
        save(i, path, value)
        if value.get('phase') == 'verifying':
            encoded = path.parent/value['units'][0]['path']
            raw = encoded.read_bytes()
            encoded.write_bytes(raw[:-1]+bytes([raw[-1]^1]))
    monkeypatch.setattr(candidate, 'save', corrupt)
    with pytest.raises(ValueError, match='encoded diagnostic evidence differs'):
        candidate.compact(owner, home, source, maximum_encoded_bytes=1024**2, unit_bytes=8192)
    assert source.read_bytes() == body


@pytest.mark.parametrize('protected', ['snapshot.json', 'capture-ready.json', 'restore-ready.json', 'second-link'])
def test_protected_recovery_evidence_refuses(evidence, protected):
    owner, home, source, body = evidence
    if protected == 'second-link':
        os.link(source, home/'published-live-alias')
    else:
        (home/protected).write_text('{}')
    with pytest.raises(ValueError):
        candidate.compact(owner, home, source, maximum_encoded_bytes=1024**2)
    assert source.read_bytes() == body and not (home/'retained-evidence').exists()


def test_same_size_source_change_prevents_raw_retirement(evidence, monkeypatch):
    owner, home, source, body = evidence
    save = candidate.save
    def mutate(i, path, value):
        save(i, path, value)
        if value.get('phase') == 'verifying':
            before = source.stat()
            source.write_bytes(b'X'+body[1:])
            os.utime(source, ns=(before.st_atime_ns, before.st_mtime_ns))
    monkeypatch.setattr(candidate, 'save', mutate)
    with pytest.raises(ValueError, match='source changed before retirement'):
        candidate.compact(owner, home, source, maximum_encoded_bytes=1024**2, unit_bytes=8192)
    assert source.exists()


def test_allowance_exhaustion_preserves_original(evidence):
    owner, home, source, body = evidence
    with pytest.raises(ValueError, match='allowance exhausted'):
        candidate.compact(owner, home, source, maximum_encoded_bytes=1024, unit_bytes=8192)
    assert source.read_bytes() == body
