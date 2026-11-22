"""Exact original-address selection before a custody archive session is used."""

from contextlib import contextmanager
import hashlib
import io
from pathlib import Path

import pytest

from lattice.canonical import canonical_bytes, generated_object
from lattice.historical_custody import (
    CUSTODY_ADDRESS_V2, CUSTODY_ALIAS_SCHEMA, alias_path, archive_address_scope, read_archive_address,
)


@pytest.fixture
def retained(tmp_path):
    backup_root = tmp_path / 'backups'
    backup_root.mkdir()
    address = backup_root / '20261028T031224-abcd'
    receipt = tmp_path / ('a' * 64 + '.json')
    raw = canonical_bytes({'contract_version': 'LatticeBackup/4.0', 'inventory': {'sha256': 'd' * 64}})
    snapshot_sha = hashlib.sha256(raw).hexdigest()
    value = {'contract_version': CUSTODY_ADDRESS_V2, 'original_address': str(address),
             'receipt_ref': str(receipt), 'receipt_sha256': 'b' * 64,
             'reader_sha256': 'c' * 64, 'snapshot_sha256': snapshot_sha}
    value['generated_object'] = generated_object(
        kind=CUSTODY_ALIAS_SCHEMA, schema_name=CUSTODY_ALIAS_SCHEMA, schema_version=2, subject=str(address),
        sources=[
            {'ref': 'custody:receipt/' + receipt.stem, 'revision': None, 'sha256': 'b' * 64},
            {'ref': 'custody:archive-reader', 'revision': None, 'sha256': 'c' * 64},
            {'ref': 'lattice:original-snapshot/' + address.name, 'revision': None, 'sha256': snapshot_sha},
        ],
    )
    alias = alias_path(backup_root, address)
    alias.parent.mkdir(parents=True)
    alias.write_bytes(canonical_bytes(value))
    return backup_root, address, raw, value


def reader(raw, calls, *, late_failure=False):
    class Archive:
        @contextmanager
        def open_member(self, name):
            calls.append(name)
            yield io.BytesIO(raw)
            if late_failure:
                raise OSError('native header member failed at exit')

    @contextmanager
    def open_archive(ref, sha, *, authorized_scope, lease_fds):
        calls.append((ref, sha, authorized_scope, lease_fds))
        try:
            yield Archive()
        finally:
            calls.append('closed')

    return open_archive


def test_explicit_original_address_binds_decoded_receipt_identity_and_preserves_authority(retained):
    backups, address, raw, value = retained
    selected = read_archive_address(backups, address)
    assert selected.original_address == address
    # Stable .json addressing must work after custody compacts the receipt.
    assert not selected.receipt_ref.exists()
    calls = []
    authority = object()
    with archive_address_scope(backups, address, open_archive=reader(raw, calls),
                               reader_sha256=value['reader_sha256'], authorized_scope=authority,
                               lease_fds=(9, 10)) as (archive, header):
        assert callable(archive.open_member)
        assert header['inventory']['sha256'] == 'd' * 64
        assert calls == [(Path(value['receipt_ref']), value['receipt_sha256'], authority, (9, 10)),
                         'snapshot.json']
    assert calls[-1] == 'closed'


@pytest.mark.parametrize('fault', ['wrong-address', 'redirected-receipt', 'rebound-receipt',
                                   'reader-drift', 'local-original', 'wrong-header', 'late-failure'])
def test_refusals_leave_the_semantic_consumer_unreached(retained, fault):
    backups, address, raw, value = retained
    selected_reader = value['reader_sha256']
    if fault == 'wrong-address':
        value['original_address'] = str(backups / 'different')
    elif fault == 'redirected-receipt':
        ref = Path(value['receipt_ref'])
        ref.symlink_to(ref.with_suffix('.different'))
    elif fault == 'rebound-receipt':
        value['receipt_sha256'] = 'f' * 64
    elif fault == 'reader-drift':
        selected_reader = 'f' * 64
    elif fault == 'local-original':
        address.mkdir()
    elif fault == 'wrong-header':
        raw += b'\n'
    alias_path(backups, address).write_bytes(canonical_bytes(value))
    calls = []
    after_open = fault in ('wrong-header', 'late-failure')
    with pytest.raises(OSError):
        with archive_address_scope(backups, address, open_archive=reader(raw, calls, late_failure=fault == 'late-failure'),
                                   reader_sha256=selected_reader, authorized_scope=object()):
            pytest.fail('invalid address reached the semantic consumer')
    if after_open:
        assert calls[-2:] == ['snapshot.json', 'closed']
    else:
        assert calls == []


def test_frozen_address_is_never_reinterpreted_as_typed_custody(retained):
    backups, address, _, _ = retained
    path = alias_path(backups, address)
    original = b'{"contract_version":"LatticeHistoricalAddress/1.0"}'
    path.write_bytes(original)
    assert read_archive_address(backups, address) is None
    assert path.read_bytes() == original
