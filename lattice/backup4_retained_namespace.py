"""Reuse a settled custody directory roster with its exact archive session."""
from contextlib import closing, contextmanager
import hashlib
import sqlite3
from pathlib import Path

from .backup4_catalogue import _digest, _exact, _regular
from .backup4_stream import _check_archive_namespace_proof, verify_archive_journal_namespace
from .canonical import strict_json_loads
from .snapshot_index import (
    DEFAULT_LIMITS, SnapshotResourceRefusal, check_resources, checked_path, job_connect, recovery_temporary_directory,
)


def _retained_directory_input(session, result_path, result_sha256, limits):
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

    return roster, directory, namespace


def _read_directory_rows(roster, declared, limits, record_directory):
    count = 0
    checksum = hashlib.sha256()
    with _regular(roster) as raw:
        while row := raw.readline(limits.row_bytes + 1):
            check_resources()
            count += len(row)
            if count > declared['byteCount'] or len(row) > limits.row_bytes or not row.endswith(b'\n'):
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
            record_directory(path, member['mode'])
    if count != declared['byteCount'] or checksum.hexdigest() != declared['sha256']:
        raise OSError('retained directory roster bytes differ')


def _retained_proof(namespace, result_sha256, roster_sha256):
    # Preserve the original census and actual listing alongside recovered order.
    return {**namespace, 'retainedReadback': {'resultSha256': result_sha256,
                                             'directoryRosterSha256': roster_sha256}}


@contextmanager
def retained_archive_directory_roster(
    session, result_path, workspace, *, result_sha256, roster_database_bytes, limits=DEFAULT_LIMITS,
):
    """Yield the fully checked local directory population in binary path order.

    Rows are (relative path, POSIX mode), including the root as an empty path
    and directories without files. Keep the archive catalogue and the existing
    workspace admission open. No rows escape before the exact local bytes and
    the sealed directory count are verified, and iteration is scoped.
    """
    roster, declared, namespace = _retained_directory_input(session, result_path, result_sha256, limits)
    _check_archive_namespace_proof(session, namespace)
    workspace = _exact(workspace)
    if workspace.is_relative_to(session.original_root):
        raise ValueError('archive directory workspace intersects the original source')
    if type(roster_database_bytes) is not int or roster_database_bytes <= 0:
        raise ValueError('archive directory roster needs a bounded workspace allowance')
    expected_count = session.seal['original']['directoryCount']
    if (type(expected_count) is not int or expected_count <= 0
            or type(namespace.get('directoryCount')) is not int or namespace['directoryCount'] != expected_count):
        raise OSError('verified custody directory population differs from its seal')

    with recovery_temporary_directory(prefix='backup4-directory-roster-', dir=workspace) as private:
        with closing(job_connect(Path(private) / 'directories.sqlite', spool=True)) as db:
            pages = roster_database_bytes // db.execute('PRAGMA page_size').fetchone()[0]
            if pages < 2 or db.execute(f'PRAGMA max_page_count={pages}').fetchone()[0] != pages:
                raise SnapshotResourceRefusal('archive directory roster exceeds its workspace allowance')
            db.execute('PRAGMA journal_mode=OFF')
            db.execute('PRAGMA cache_size=-2048')
            db.execute('CREATE TABLE directories(path TEXT PRIMARY KEY, mode INTEGER NOT NULL) WITHOUT ROWID')
            count = 0
            root_seen = False

            def record_directory(path, mode):
                nonlocal count, root_seen
                count += 1
                if count > expected_count:
                    raise OSError('verified custody directory population exceeds its seal')
                if db.execute('INSERT OR IGNORE INTO directories VALUES (?, ?)', (path, mode)).rowcount != 1:
                    raise OSError('retained directory roster repeats a path')
                root_seen = root_seen or path == ''

            try:
                _read_directory_rows(roster, declared, limits, record_directory)
            except sqlite3.OperationalError as error:
                if error.sqlite_errorcode != sqlite3.SQLITE_FULL:
                    raise
                raise SnapshotResourceRefusal('archive directory roster exceeds its workspace allowance') from error
            if not root_seen or count != expected_count:
                raise OSError('verified custody directory population differs from its seal')
            with closing(db.execute('SELECT path, mode FROM directories ORDER BY path')) as rows:
                yield _retained_proof(namespace, result_sha256, declared['sha256']), rows


@contextmanager
def retained_archive_journal_namespace(
    session, result_path, workspace, *, result_sha256, roster_database_bytes, limits=DEFAULT_LIMITS,
):
    """Yield bounded journal names and both original and recovered roster identities.

    The owning request pins the already settled result bytes. The caller has
    opened its independently verified catalogue in the exact same archive.
    Only first-level journal names occupy the existing specialised spool.
    """
    roster, declared, namespace = _retained_directory_input(session, result_path, result_sha256, limits)

    def replay_roster(_session, _work, *, on_verified_directory, **_):
        _read_directory_rows(roster, declared, limits, on_verified_directory)
        return namespace

    with verify_archive_journal_namespace(
        session, workspace, assess_namespace=replay_roster, maximum_listing_bytes=namespace['listingBytes'],
        scratch_database_bytes=roster_database_bytes, roster_database_bytes=roster_database_bytes, limits=limits,
    ) as (proof, names):
        yield _retained_proof(proof, result_sha256, declared['sha256']), names
