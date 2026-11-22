"""Reuse a settled custody directory roster with its exact archive session."""
from contextlib import contextmanager
import hashlib
from pathlib import Path

from .backup4_catalogue import _digest, _exact, _regular
from .backup4_stream import verify_archive_journal_namespace
from .canonical import strict_json_loads
from .snapshot_index import DEFAULT_LIMITS, SnapshotResourceRefusal, check_resources, checked_path


@contextmanager
def retained_archive_journal_namespace(
    session, result_path, workspace, *, result_sha256, roster_database_bytes, limits=DEFAULT_LIMITS,
):
    """Yield bounded journal names and both original and recovered roster identities.

    The owning request pins the already settled result bytes. The caller has
    opened its independently verified catalogue in the exact same archive.
    This reads only retained local metadata; it never reopens a native listing.
    """
    if not session.active or session.members is None or not _digest(result_sha256):
        raise ValueError('an active archive catalogue and exact retained result are required')
    result_path = _exact(result_path)
    with _regular(result_path) as raw:
        body = raw.read(limits.document_bytes + 1)
    if len(body) > limits.document_bytes:
        raise SnapshotResourceRefusal('retained custody namespace result exceeds document limit')
    if hashlib.sha256(body).hexdigest() != result_sha256:
        raise OSError('retained custody namespace result digest differs')
    result = strict_json_loads(body)
    if (not isinstance(result, dict) or result.get('state') != 'independent-drive-namespace-verified'
            or not _digest(result.get('requestSha256'))):
        raise OSError('retained custody namespace operation did not settle')

    catalogue = result_path.parent / 'catalogue.sqlite'
    declaration = session.descriptor['catalogue']
    expected_catalogue = {
        'path': str(catalogue), 'sha256': declaration['sha256'], 'byteCount': declaration['byte_count'],
        'receiptSha256': session.receipt_digest, 'snapshot': session.snapshot,
    }
    db = session.members.execute('PRAGMA database_list').fetchone()
    if result.get('catalogue') != expected_catalogue or db is None or db[2] != str(catalogue):
        raise OSError('retained custody catalogue differs from the active archive catalogue')

    roster = result_path.parent / 'directories.jsonl'
    directory = result.get('directories')
    if (not isinstance(directory, dict) or directory.get('path') != str(roster)
            or not _digest(directory.get('sha256')) or type(directory.get('byteCount')) is not int
            or directory['byteCount'] <= 0 or directory['byteCount'] != session.namespace['byteCount']):
        raise OSError('retained directory roster declaration differs')
    namespace = result.get('namespace')
    if not isinstance(namespace, dict) or type(namespace.get('listingBytes')) is not int or namespace['listingBytes'] <= 0:
        raise OSError('retained native listing evidence is missing')

    def replay_roster(_session, _work, *, on_verified_directory, **_):
        count = 0
        checksum = hashlib.sha256()
        with _regular(roster) as raw:
            while row := raw.readline(limits.row_bytes + 1):
                check_resources()
                count += len(row)
                if count > directory['byteCount'] or len(row) > limits.row_bytes or not row.endswith(b'\n'):
                    raise OSError('retained directory roster exceeds its exact line or byte allowance')
                checksum.update(row)
                member = strict_json_loads(row)
                if (not isinstance(member, dict) or set(member) != {'path', 'mode'}
                        or type(member['path']) is not str or type(member['mode']) is not int
                        or not 0 <= member['mode'] <= 0o7777):
                    raise OSError('retained directory roster has an invalid row')
                path = member['path']
                if path:
                    checked_path(path, limits)
                on_verified_directory(path, member['mode'])
        if count != directory['byteCount'] or checksum.hexdigest() != directory['sha256']:
            raise OSError('retained directory roster bytes differ')
        return namespace

    with verify_archive_journal_namespace(
        session, workspace, assess_namespace=replay_roster, maximum_listing_bytes=namespace['listingBytes'],
        scratch_database_bytes=roster_database_bytes, roster_database_bytes=roster_database_bytes, limits=limits,
    ) as (proof, names):
        # Retain the original sealed census and actual listing checksums and
        # additionally bind the distinct replay order into application input.
        yield {**proof, 'retainedReadback': {'resultSha256': result_sha256,
                                           'directoryRosterSha256': directory['sha256']}}, names
