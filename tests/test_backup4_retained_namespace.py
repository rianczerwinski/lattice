"""Only settled directory evidence can be replayed from a retained archive."""
from contextlib import closing
import hashlib
import sqlite3
from types import SimpleNamespace

import pytest

from lattice.backup4_retained_namespace import retained_archive_journal_namespace
from lattice.canonical import canonical_bytes


@pytest.mark.parametrize('fault', [None, 'result', 'receipt', 'catalogue', 'changed-roster', 'unsettled'])
def test_retained_namespace_binds_distinct_roster_bytes_without_native_reads(tmp_path, fault):
    home = tmp_path / 'exact-readback'
    home.mkdir()
    work = tmp_path / 'native-work'
    work.mkdir()
    slate = [
        {'path': '', 'mode': 0o700}, {'path': 'model-runs', 'mode': 0o700},
        {'path': 'model-runs/alpha-extra', 'mode': 0o700}, {'path': 'model-runs/alpha', 'mode': 0o700},
        {'path': 'model-runs/alpha/subdir', 'mode': 0o700},
    ]
    original = b''.join(canonical_bytes(item) + b'\n' for item in slate)
    roster = b''.join(canonical_bytes(item) + b'\n' for item in sorted(slate, key=lambda row: row['path']))
    original_sha256 = hashlib.sha256(original).hexdigest()
    roster_sha256 = hashlib.sha256(roster).hexdigest()
    assert len(original) == len(roster) and original_sha256 != roster_sha256
    (home / 'directories.jsonl').write_bytes(roster.replace(b'subdir', b'badsub') if fault == 'changed-roster' else roster)

    catalogue = home / 'catalogue.sqlite'
    db_path = tmp_path / 'different.sqlite' if fault == 'catalogue' else catalogue
    with closing(sqlite3.connect(db_path)) as db:
        session = SimpleNamespace(
            active=True, members=db, snapshot='1' * 64, scope=SimpleNamespace(repository_id='2' * 64),
            receipt_digest='3' * 64, manifest_digest='4' * 64, original_root=tmp_path / 'hidden-original',
            namespace={'byteCount': len(original), 'sha256': original_sha256},
            descriptor={'catalogue': {'byte_count': 4096, 'sha256': '5' * 64}},
            seal={'original': {'directoryCount': len(slate)}},
        )
        namespace = {
            'contract': 'CustodyBackup4ArchiveNamespace/1', 'scope': 'namespace-and-file-metadata-only',
            'snapshot': session.snapshot, 'receiptSha256': session.receipt_digest,
            'repositoryId': session.scope.repository_id, 'manifestSha256': session.manifest_digest,
            'listingSha256': '6' * 64, 'listingBytes': 512, 'directoryNamespaceSha256': original_sha256,
            'directoryCount': len(slate),
        }
        if fault == 'receipt':
            namespace['receiptSha256'] = '0' * 64
        body = canonical_bytes({
            'state': 'pending' if fault == 'unsettled' else 'independent-drive-namespace-verified',
            'requestSha256': '7' * 64, 'namespace': namespace,
            'catalogue': {'path': str(catalogue), 'sha256': '5' * 64, 'byteCount': 4096,
                          'snapshot': session.snapshot, 'receiptSha256': session.receipt_digest},
            'directories': {'path': str(home / 'directories.jsonl'), 'byteCount': len(roster), 'sha256': roster_sha256},
        })
        result = home / 'result.json'
        result.write_bytes(body)
        result_sha256 = '0' * 64 if fault == 'result' else hashlib.sha256(body).hexdigest()

        def read_result():
            return retained_archive_journal_namespace(
                session, result, work, result_sha256=result_sha256, roster_database_bytes=1024**2,
            )

        if fault is None:
            with read_result() as (proof, names):
                assert list(names) == ['alpha', 'alpha-extra']
                assert proof['directoryNamespaceSha256'] == original_sha256 and proof['listingSha256'] == '6' * 64
                assert proof['retainedReadback'] == {'resultSha256': result_sha256, 'directoryRosterSha256': roster_sha256}
        else:
            reason = {'result': 'result digest differs', 'receipt': 'another archive session',
                      'catalogue': 'differs from the active archive catalogue', 'changed-roster': 'roster bytes differ',
                      'unsettled': 'operation did not settle'}[fault]
            with pytest.raises(OSError, match=reason):
                with read_result():
                    pytest.fail('invalid namespace escaped into the application')
    assert not list(work.iterdir())
