"""Real gzip streams and late process refusal; no production archive access."""
from contextlib import contextmanager
import gzip
import hashlib
import io
import os

import pytest

from lattice.backup4_catalogue import build_catalogue, seal_catalogue
from lattice.backup4_stream import decode_database
from lattice.canonical import canonical_bytes


@contextmanager
def admitted(*_):
    yield


def archive(tmp_path, *, decoded=b'bounded recovered SQL image' * 100, raw=None, logical=None):
    if raw is None:
        raw = gzip.compress(decoded, mtime=0)
    source = tmp_path / 'backups' / '20261028T031224-abcd'
    source.mkdir(parents=True)
    item = {'path': 'lattice.sqlite3.gz', 'mode': 0o600, 'byte_count': len(raw), 'sha256': hashlib.sha256(raw).hexdigest()}
    inventory = canonical_bytes(item) + b'\n'
    (source / 'inventory.jsonl').write_bytes(inventory)
    manifest = {'contract_version': 'LatticeBackup/4.0',
                'inventory': {'path': 'inventory.jsonl', 'encoding': 'canonical-jsonl-v1', 'sha256': hashlib.sha256(inventory).hexdigest(), 'byte_count': len(inventory), 'item_count': 1},
                'database': {'path': 'lattice.sqlite3.gz', 'encoding': 'gzip', 'sha256': hashlib.sha256(decoded).hexdigest(), 'byte_count': len(decoded), **(logical or {})}}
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
