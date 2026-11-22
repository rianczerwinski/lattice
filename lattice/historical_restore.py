"""HistoricalRestore/1.0: immutable receipt authority and pre-start detachment.

Receipts are CAS objects admitted by the existing append-only event ledger.
The original sealed image is retained in CAS, so membership and aliases remain
inspectable without a live source or the original snapshot directory. The small
acceptance pointer detects a missing/rebound ledger publication at startup; it
does not independently authorize a restore.
"""
from __future__ import annotations

from contextlib import closing, contextmanager
import hashlib
import fcntl
from itertools import zip_longest
import os
from pathlib import Path
import sqlite3
import stat
import threading
import time
import uuid

from .canonical import canonical_bytes, generated_object, strict_json_loads, validate_generated_object_envelope
from .snapshot_index import DEFAULT_LIMITS, SnapshotIndex, SnapshotResourceRefusal, read_bounded_document

CONTRACT = 'HistoricalRestore/1.0'
EVENT = 'snapshot.historical-restore'
POINTER = 'acceptance/historical-restore.json'
DEPENDENCIES = ('manifest', 'database', 'admissions', 'executions', 'ancestors')


def _digest(ref):
    if not isinstance(ref, str) or not ref.startswith('lattice:blob/'):
        raise OSError('historical receipt has an invalid CAS reference')
    digest = ref[13:]
    if len(digest) != 64 or any(c not in '0123456789abcdef' for c in digest):
        raise OSError('historical receipt has an invalid CAS identity')
    return digest


def blob_path(blobs, descriptor, resolver=None):
    digest = _digest(descriptor.get('content_ref'))
    size = descriptor.get('byte_count')
    if type(size) is not int or size < 0:
        raise OSError('historical receipt has an invalid byte count')
    path = resolver(digest) if resolver else blobs / digest[:2] / digest
    from .snapshot_capture import _hash
    if _hash(path) != (digest, size):
        raise OSError('historical receipt CAS identity differs')
    return path


@contextmanager
def _scoped_blob(blobs, descriptor, resolver, cas):
    if cas is None:
        yield blob_path(blobs, descriptor, resolver)
    else:
        from .snapshot_verification import _receipt_member
        with _receipt_member(blobs.parent, descriptor, cas=cas) as path:
            yield path


def _document(blobs, descriptor, limits, resolver=None, *, cas=None):
    if cas is not None and type(descriptor.get('byte_count')) is int and descriptor['byte_count'] > limits.document_bytes:
        raise SnapshotResourceRefusal('historical receipt document exceeds byte budget')
    with _scoped_blob(blobs, descriptor, resolver, cas) as path:
        raw = read_bounded_document(path, limits)
    value = strict_json_loads(raw)
    if canonical_bytes(value) != raw:
        raise OSError('historical receipt document is not canonical')
    return value


def _rows(blobs, descriptor, limits, resolver=None, *, cas=None):
    count = 0
    with _scoped_blob(blobs, descriptor, resolver, cas) as path, path.open('rb') as stream:
        while raw := stream.readline(limits.row_bytes + 1):
            if len(raw) > limits.row_bytes:
                raise SnapshotResourceRefusal('historical receipt row exceeds byte budget')
            value = strict_json_loads(raw)
            if canonical_bytes(value) + b'\n' != raw:
                raise OSError('historical receipt stream is not canonical')
            count += 1
            yield value
    if count != descriptor.get('item_count'):
        raise OSError('historical receipt stream count differs')


def iter_receipt_references(connection, blobs, *, limits=DEFAULT_LIMITS, blob_resolver=None, cas=None):
    """Bounded, connection-taking immutable receipt enumeration, in ledger order.

    The caller owns the SQLite generation. No live Store connection is opened.
    Bodies are byte-admitted before decoding; file dependencies stream hashes.
    This verifies receipt identity, not independent append-ledger consistency.
    """
    if blob_resolver is not None and cas is not None:
        raise ValueError('historical CAS reader and local resolver cannot be combined')
    if not connection.execute("SELECT 1 FROM sqlite_master WHERE name='events' AND type='table'").fetchone():
        return
    query = "SELECT seq,subject_id,payload_sha256,octet_length(payload_json),CASE WHEN octet_length(payload_json)<=? THEN payload_json END FROM events WHERE event_type=? ORDER BY seq"
    for seq, identity, payload_sha, size, raw in connection.execute(query, (limits.row_bytes, EVENT)):
        if size > limits.row_bytes:
            raise SnapshotResourceRefusal('historical receipt publication exceeds row budget')
        encoded = raw.encode('utf-8')
        publication = strict_json_loads(raw)
        if canonical_bytes(publication) != encoded or hashlib.sha256(encoded).hexdigest() != payload_sha or publication.get('contract_version') != CONTRACT or publication.get('artifact_id') != identity:
            raise OSError('historical receipt ledger publication differs')
        body = _document(blobs, publication, limits, blob_resolver, cas=cas)
        envelope = body.get('generated_object', {})
        validate_generated_object_envelope(envelope)
        if body.get('contract_version') != CONTRACT or envelope.get('artifact_id') != identity or envelope.get('schema') != {'name': 'lattice-historical-restore', 'version': 1} or envelope.get('role') != 'canonical' or body.get('policy') != 'detached-history-explicit-continuation-only':
            raise OSError('historical receipt body/identity differs')
        sources = body.get('sources', {})
        if set(sources) != set(DEPENDENCIES):
            raise OSError('historical receipt source membership differs')
        if envelope.get('sources') != [{'ref': sources[name]['content_ref'], 'revision': None, 'sha256': _digest(sources[name]['content_ref'])} for name in DEPENDENCIES]:
            raise OSError('historical receipt envelope sources differ')
        for source in sources.values():
            if cas is None:
                blob_path(blobs, source, blob_resolver)
            else:
                from .snapshot_verification import _check_receipt_member
                _check_receipt_member(blobs.parent, source, cas=cas)
        manifest = _document(blobs, sources['manifest'], limits, blob_resolver, cas=cas)
        if (manifest.get('generated_object', {}).get('artifact_id') != body.get('snapshot_artifact_id')
                or manifest.get('database', {}).get('sha256') != _digest(sources['database']['content_ref'])
                or manifest.get('database', {}).get('byte_count') != sources['database']['byte_count']):
            raise OSError('historical receipt snapshot/database binding differs')
        for name in ('admissions', 'executions'):
            descriptor = manifest.get('streams', {}).get(name + '.jsonl', {})
            if any(descriptor.get(key) != sources[name].get(key) for key in ('byte_count', 'item_count')) or descriptor.get('sha256') != _digest(sources[name]['content_ref']):
                raise OSError('historical receipt admission/execution binding differs')
        yield {'contract_version': CONTRACT, 'artifact_id': identity, 'content_ref': publication['content_ref'], 'byte_count': publication['byte_count'], 'event_seq': seq}


def receipt_blob_dependencies(connection, blobs, *, limits=DEFAULT_LIMITS, blob_resolver=None, cas=None):
    """Typed closure for receipt bodies and their finite stream/image sources."""
    for reference in iter_receipt_references(connection, blobs, limits=limits, blob_resolver=blob_resolver, cas=cas):
        yield _digest(reference['content_ref'])
        body = _document(blobs, reference, limits, blob_resolver, cas=cas)
        for source in body['sources'].values():
            yield _digest(source['content_ref'])
        # Ancestors must be ledger-admitted too, not arbitrary file pointers.
        with closing(_rows(blobs, body['sources']['ancestors'], limits, blob_resolver, cas=cas)) as ancestors:
            for ancestor in ancestors:
                found = connection.execute("SELECT 1 FROM events WHERE event_type=? AND subject_id=? AND seq<?", (EVENT, ancestor['artifact_id'], reference['event_seq'])).fetchone()
                if not found:
                    raise OSError('historical receipt ancestor lacks ledger admission')
                yield _digest(ancestor['content_ref'])


def _ro(path):
    connection = sqlite3.connect(path.as_uri() + '?mode=ro&immutable=1', uri=True)
    connection.execute('PRAGMA cache_size=-2048')
    connection.execute('PRAGMA temp_store=FILE')
    connection.execute('PRAGMA mmap_size=0')
    return connection


def _event_prefix(connection, ceiling, limits):
    fields = ('seq', 'event_id', 'project_id', 'event_type', 'subject_type', 'subject_id', 'payload_json', 'payload_sha256', 'occurred_at')
    size = '+'.join(f'coalesce(octet_length({field}),0)' for field in fields)
    selected = ','.join(f'CASE WHEN ({size})<=? THEN {field} END' for field in fields)
    for row in connection.execute(f'SELECT ({size}),{selected} FROM events WHERE seq<=? ORDER BY seq', (*([limits.document_bytes] * len(fields)), ceiling)):
        if row[0] > limits.document_bytes:
            raise SnapshotResourceRefusal('historical ledger prefix row exceeds byte budget')
        yield row[1:]


def check_boundary(root, *, limits=DEFAULT_LIMITS):
    """Validate authority before Store migration or any process/journal recovery.

    Restored images are already detached transactionally before publication.
    This rejects resurrection and missing/rebound receipt evidence on restart.
    """
    root = Path(root)
    database = root / 'lattice.sqlite3'
    pointer_path = root / POINTER
    if not database.exists():
        if pointer_path.exists():
            raise OSError('historical receipt lost its destination database')
        return None
    # The active database can have committed WAL pages. Never use immutable=1
    # here; that flag is reserved for original sealed CAS images.
    with closing(sqlite3.connect(database.as_uri() + '?mode=ro', uri=True)) as current:
        current.execute('BEGIN')
        try:
            latest = None
            for reference in iter_receipt_references(current, root / 'blobs', limits=limits):
                latest = reference
            if latest is None:
                if pointer_path.exists():
                    raise OSError('historical receipt pointer has no ledger authority')
                return None
            if not pointer_path.exists() or strict_json_loads(read_bounded_document(pointer_path, limits)) != latest:
                raise OSError('historical receipt pointer missing/rebound')
            body = _document(root / 'blobs', latest, limits)
            source_path = blob_path(root / 'blobs', body['sources']['database'])
            with closing(_ro(source_path)) as sealed:
                ceiling = sealed.execute('SELECT coalesce(max(seq),0) FROM events').fetchone()[0]
                if body.get('through_seq') != ceiling:
                    raise OSError('historical receipt finite ledger cursor differs')
                # Compare exact event bytes through the sealed cursor. This is a
                # prefix identity check, not the separate change-ledger validator.
                sentinel = object()
                for expected, actual in zip_longest(_event_prefix(sealed, ceiling, limits), _event_prefix(current, ceiling, limits), fillvalue=sentinel):
                    if expected != actual:
                        raise OSError('historical receipt original ledger prefix differs')
                for table, states in (('attempts', "'leased','running'"), ('run_attempts', "'running','waiting','stopping'")):
                    from .recovery_references import _admitted_values
                    for identity in _admitted_values(sealed, table, 'attempt_id', limits):
                        if current.execute(f'SELECT 1 FROM {table} WHERE attempt_id=? AND state IN ({states})', (identity,)).fetchone():
                            raise OSError('historical receipt detachment missing/resurrected')
                from .snapshot_capture import admission_rows
                sentinel = object()
                for wanted, observed in zip_longest(admission_rows(sealed, root, limits), _rows(root / 'blobs', body['sources']['admissions'], limits), fillvalue=sentinel):
                    if wanted != observed:
                        raise OSError('historical receipt admitted boundary omitted/rebound')
                for digest in receipt_blob_dependencies(sealed, root / 'blobs', limits=limits):
                    # Force inherited dependency validation to exhaustion.
                    pass
                ancestors = iter_receipt_references(sealed, root / 'blobs', limits=limits)
                for wanted, observed in zip_longest(ancestors, _rows(root / 'blobs', body['sources']['ancestors'], limits), fillvalue=sentinel):
                    if wanted != observed:
                        raise OSError('historical receipt ancestry omitted/rebound')
            return {'reference': latest, 'body': body, 'database_path': source_path}
        finally:
            current.rollback()


def maintenance_adoption_binding(store, current, request):
    """Revalidate existing restore authority and bind its exact sealed hold.

    Called off-loop under the control writer reservation, before any append.
    The receipt supplies provenance, never admission or process authority.
    """
    from .maintenance import state
    from .store import LatticeConflict
    boundary = check_boundary(store.config.data_root.resolve())
    if boundary is None or request['restore_receipt'] != boundary['reference']:
        raise LatticeConflict('restore adoption receipt does not match verified restore')
    with closing(_ro(boundary['database_path'])) as sealed:
        sealed.row_factory = sqlite3.Row
        source = state(sealed)
    if source['phase'] == 'serving' or source.get('identity') != request['source_identity']:
        raise LatticeConflict('restore adoption source hold identity differs')
    binding = {'receipt': boundary['reference'], 'source_event_id': source['event_id'],
               'source_identity': source['identity'], 'source_phase': source['phase']}
    if current.get('restore_adoption') == binding:
        # An identical interrupted request can observe its own committed append.
        # The caller still checks exact target, digest, revision and owner.
        return binding
    if current != source:
        raise LatticeConflict('restore adoption hold differs from sealed source')
    return binding


def is_historical(store, table, identity):
    boundary = getattr(store, 'historical_restore', None)
    if boundary is None:
        return False
    keys = {'attempts': 'attempt_id', 'run_attempts': 'attempt_id', 'invocations': 'invocation_id', 'conversation_rounds': 'round_id'}
    key = keys[table]
    with closing(_ro(boundary['database_path'])) as connection:
        return connection.execute(f'SELECT 1 FROM {table} WHERE {key}=?', (identity,)).fetchone() is not None


def _atomic_json(path, value, *, temporary_directory=None):
    from .durability import sync_file, sync_directory
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temporary = (temporary_directory or path.parent) / (path.name + '.' + uuid.uuid4().hex + '.pending')
    with temporary.open('xb') as stream:
        os.chmod(temporary, 0o600)
        stream.write(canonical_bytes(value))
        stream.flush()
        sync_file(stream.fileno())
    if temporary.parent != path.parent:
        # Retain interrupted diagnostics outside the payload's exact census.
        # Publish their directory entry before the cross-directory rename.
        sync_directory(temporary.parent)
    os.replace(temporary, path)
    sync_directory(path.parent)
    if temporary.parent != path.parent:
        sync_directory(temporary.parent)


def _restore_store(root):
    """Use native connection/UDF/ledger machinery without migrations/startup."""
    from .store import LatticeStore
    from .config import LatticeConfig
    from .blob_store import BlobStore
    store = object.__new__(LatticeStore)
    store.config = LatticeConfig(data_root=root, axisvi_root=None)
    store.blobs = BlobStore(root / 'blobs')
    store._write_lock = threading.RLock()
    return store


def _detach(store, receipt, reference):
    """One destination-only transaction: receipt admission and detachment.

    Native ledger triggers record every changed view. Original process records,
    immutable executions, requests, steering and completed units are untouched.
    """
    from .canonical import stamp
    # This destination-only write is already owned by the verified restore
    # workflow. It may detach historical identities under a hold, but never
    # changes maintenance history or publishes a serving state.
    with store.transaction(_maintenance_control=True) as connection:
        if connection.execute('SELECT 1 FROM events WHERE event_type=? AND subject_id=?', (EVENT, reference['artifact_id'])).fetchone():
            return
        now = stamp()
        for identity, invocation in connection.execute("SELECT attempt_id,invocation_id FROM attempts WHERE state IN ('leased','running')"):
            connection.execute("UPDATE attempts SET state='orphaned',failure_kind='historical_restore',error_text='Historical snapshot boundary; explicit continuation required',completed_at=? WHERE attempt_id=?", (now, identity))
            connection.execute("UPDATE invocations SET state='interrupted',terminal_kind='historical_restore',completed_at=? WHERE invocation_id=?", (now, invocation))
        connection.execute("UPDATE leases SET state='released',released_at=? WHERE state='active'", (now,))
        connection.execute("UPDATE native_session_leases SET state='released',released_at=? WHERE state='active'", (now,))
        for identity, run in connection.execute("SELECT attempt_id,run_id FROM run_attempts WHERE state IN ('running','waiting','stopping')"):
            # Dependencies were admitted before the snapshot; their completed
            # units remain completed. Only interrupted active units re-enter the
            # eligible/pending frontier, never completed work.
            connection.execute("UPDATE run_units SET state=CASE WHEN NOT EXISTS (SELECT 1 FROM json_each(run_units.depends_on_json) d JOIN run_units prior ON prior.run_id=run_units.run_id AND prior.unit_key=d.value WHERE prior.state<>'completed') THEN 'eligible' ELSE 'pending' END,active_attempt_id=NULL,started_at=NULL WHERE run_id=? AND state='running'", (run,))
            connection.execute("UPDATE run_attempts SET state='orphaned',failure_kind='historical_restore',error_text='Historical snapshot boundary; explicit continuation required',completed_at=? WHERE attempt_id=?", (now, identity))
            connection.execute("UPDATE runs SET state='stopped',updated_at=?,terminal_at=? WHERE run_id=?", (now, now, run))
        connection.execute("UPDATE conversation_rounds SET state='needs_attention' WHERE state IN ('queued','active')")
        connection.execute("UPDATE conversation_imports SET state='interrupted',error_text='Historical restore; explicit import continuation required',completed_at=? WHERE state='running'", (now,))
        connection.execute("UPDATE workflow_commands SET state='interrupted',error_text='Historical restore; explicit continuation required',completed_at=? WHERE state='running'", (now,))
        store._event(connection, project_id=None, event_type=EVENT, subject_type='historical-restore', subject_id=reference['artifact_id'], payload=reference)


def _admit_file(blobs, path):
    digest, size = blobs.put_file(path)
    return {'content_ref': 'lattice:blob/' + digest, 'byte_count': size}


def _producer():
    from .snapshot_capture import _producer as capture_producer, _hash
    digest = hashlib.sha256(bytes.fromhex(capture_producer()))
    for name in ('store.py', 'blob_store.py', 'config.py', 'conversation_schema.py'):
        digest.update(name.encode())
        digest.update(bytes.fromhex(_hash(Path(__file__).with_name(name))[0]))
    return digest.hexdigest()


def _prove_detached_state(store):
    """Publication gate, before any explicit post-restore continuation exists.

    Startup permits new operator-authorized work. Publication has no such work,
    so neither a receipt event nor an earlier copy marker can waive this gate.
    """
    with store._connect() as connection:
        for table, states in (('attempts', "'leased','running'"),
                              ('run_attempts', "'running','waiting','stopping'"),
                              ('run_units', "'running'"),
                              ('leases', "'active'"), ('native_session_leases', "'active'"),
                              ('conversation_rounds', "'queued','active'"),
                              ('conversation_imports', "'running'"),
                              ('workflow_commands', "'running'")):
            if connection.execute(f'SELECT 1 FROM {table} WHERE state IN ({states}) LIMIT 1').fetchone():
                raise OSError(f'historical restore detachment missing: {table}')


def _prove_restored_payload(snapshot_root, stage, manifest, reference, sources, limits):
    """Reconcile retained bytes after resume/detachment, outside copy flags.

    Only the detached database, receipt pointer and individually named new CAS
    objects differ from source inventory. A copied marker cannot waive census.
    """
    from .snapshot import iter_snapshot_inventory
    from .snapshot_capture import _hash, iter_stream, RETAINED
    with SnapshotIndex(limits=limits) as index:
        extras = index.connection
        extras.execute('CREATE TABLE permitted(path TEXT PRIMARY KEY)')
        for descriptor in (reference, *sources.values()):
            digest = _digest(descriptor['content_ref'])
            blob_path(stage / 'blobs', descriptor)
            extras.execute('INSERT OR IGNORE INTO permitted VALUES(?)', ('blobs/' + digest[:2] + '/' + digest,))
        for item in iter_snapshot_inventory(snapshot_root, manifest, limits=limits):
            if item['path'] not in {'lattice.sqlite3', POINTER}:
                index.add('declared', item)
        for relative, kind in index.walk(stage):
            if kind != 'file' or relative in {'lattice.sqlite3', POINTER}:
                continue
            if extras.execute('SELECT 1 FROM permitted WHERE path=?', (relative,)).fetchone() and not extras.execute('SELECT 1 FROM declared WHERE path=?', (relative,)).fetchone():
                continue
            path = stage / relative
            sha, size = _hash(path)
            index.add('actual', {'path': relative, 'sha256': sha, 'byte_count': size, 'mode': stat.S_IMODE(path.stat().st_mode)})
        index.prove_membership()
    for row in iter_stream(snapshot_root, manifest['streams'][RETAINED], RETAINED, limits):
        path = stage / row['path']
        if row['kind'] == 'directory' and (not path.is_dir() or path.is_symlink()):
            raise OSError('restored retained directory missing/redirected')


def restore_online(snapshot_root, destination, manifest, *, durable=True, limits=DEFAULT_LIMITS):
    """Serialize one destination generation; retain failure/status externally."""
    snapshot_root = Path(snapshot_root).expanduser().resolve(strict=True)
    destination = Path(destination).expanduser().resolve()
    if destination == snapshot_root or destination.is_relative_to(snapshot_root):
        raise OSError('restore destination cannot live inside its immutable snapshot')
    manifest_sha = hashlib.sha256(canonical_bytes(manifest)).hexdigest()
    work = destination.with_name('.' + destination.name + '.restore-' + manifest_sha + '.work')
    destination.parent.mkdir(parents=True, exist_ok=True)
    work.mkdir(mode=0o700, exist_ok=True)
    descriptor = os.open(work / 'restore.lock', os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise BlockingIOError('another restore owns this destination generation') from error
        return _restore_online(snapshot_root, destination, manifest, work=work, durable=durable, limits=limits)
    except BaseException as error:
        if not isinstance(error, BlockingIOError):
            try:
                status_path = work / 'status.json'
                previous = strict_json_loads(read_bounded_document(status_path, limits)) if status_path.exists() else {}
                _atomic_json(status_path, {**previous, 'phase': 'failed', 'failure': {'type': type(error).__name__, 'message': str(error)}})
            except Exception as status_error:
                error.add_note(f'restore failure status could not be retained: {status_error}')
        raise
    finally:
        os.close(descriptor)


def _restore_online(snapshot_root, destination, manifest, *, work, durable=True, limits=DEFAULT_LIMITS):
    """Verify/copy, admit receipt+detach, barrier, then atomically publish.

    Completed file copies survive interruption in a deterministic sibling work
    home. A post-rename retry checks the same receipt rather than minting a new
    generation. Earlier different destinations are never replaced.
    """
    from .snapshot import _copy_regular, iter_snapshot_inventory
    from .snapshot_capture import _hash, iter_stream, RETAINED, ADMISSIONS, EXECUTIONS
    from .durability import sync_checkpoint, sync_tree_directories, sync_directory
    manifest_raw = read_bounded_document(snapshot_root / 'snapshot.json', limits)
    manifest_sha = hashlib.sha256(manifest_raw).hexdigest()
    started = time.monotonic()
    def status(phase, **fields):
        import resource
        import shutil
        _atomic_json(work / 'status.json', {'phase': phase, 'manifest_sha256': manifest_sha, 'elapsed_seconds_this_process': time.monotonic() - started, 'eta_seconds': None, 'eta_qualification': 'unqualified', 'max_rss_platform_units': resource.getrusage(resource.RUSAGE_SELF).ru_maxrss, 'free_bytes': shutil.disk_usage(work).free, **fields})
    status('validating-source')
    if ADMISSIONS not in manifest.get('streams', {}):
        raise OSError('Backup/5 restore requires a qualified admission stream')
    with closing(_ro(snapshot_root / 'lattice.sqlite3')) as sealed:
        for table in ('events', 'attempts', 'run_attempts', 'invocations', 'runs', 'leases', 'native_session_leases', 'conversation_rounds', 'conversation_imports', 'workflow_commands', 'run_units'):
            if not sealed.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone():
                raise OSError(f'Backup/5 restore requires native Lattice execution tables: {table}')
    if destination.exists():
        existing = check_boundary(destination, limits=limits)
        if existing and _digest(existing['body']['sources']['manifest']['content_ref']) == manifest_sha:
            sync_directory(destination.parent)
            status('complete', new_files_this_process=0, receipt=existing['reference'])
            return manifest
        raise FileExistsError(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    stage = work / 'payload'
    stage.mkdir(mode=0o700, exist_ok=True)
    plan_path = work / 'plan.json'
    if not plan_path.exists():
        _atomic_json(plan_path, {'manifest_sha256': manifest_sha, 'snapshot_alias': str(snapshot_root), 'producer_sha256': _producer(), 'envelope': generated_object(kind='lattice-historical-restore', schema_name='lattice-historical-restore', subject='lattice:historical-execution-boundary', sources=[{'ref': 'snapshot:snapshot.json', 'sha256': manifest_sha, 'revision': None}])})
    plan = strict_json_loads(read_bounded_document(plan_path, limits))
    if plan['manifest_sha256'] != manifest_sha:
        raise OSError('historical restore work generation differs')
    if plan['producer_sha256'] != _producer():
        raise OSError('historical restore producer changed during resume')
    copied = work / 'copied.json'
    if not copied.exists():
        files, directories = [], set()
        completed = copied_bytes = new_files = retained_files = 0
        with SnapshotIndex(limits=limits) as index:
            for item in iter_snapshot_inventory(snapshot_root, manifest, limits=limits):
                path = stage / item['path']
                if path.exists():
                    if path.is_symlink() or _hash(path) != (item['sha256'], item['byte_count']):
                        path.rename(work / ('rejected-' + uuid.uuid4().hex))
                if not path.exists():
                    _copy_regular(snapshot_root / item['path'], path, durable=False)
                    new_files += 1
                else:
                    retained_files += 1
                completed += 1
                copied_bytes += item['byte_count']
                os.chmod(path, item['mode'])
                files.append(path)
                parent = path.parent
                while parent != work:
                    directories.add(parent)
                    parent = parent.parent
                index.add('declared', item)
                if len(files) >= 64:
                    sync_checkpoint(stage, files, directories)
                    status('copying', complete_files=completed, total_files=manifest['inventory']['item_count'], complete_bytes=copied_bytes, new_files_this_process=new_files, revalidated_files_this_process=retained_files)
                    files, directories = [], set()
            if files:
                sync_checkpoint(stage, files, directories)
            status('verifying-inventory', complete_files=completed, total_files=manifest['inventory']['item_count'], complete_bytes=copied_bytes, new_files_this_process=new_files, revalidated_files_this_process=retained_files)
            for relative, kind in index.walk(stage):
                if kind == 'file':
                    path = stage / relative
                    sha, size = _hash(path)
                    index.add('actual', {'path': relative, 'sha256': sha, 'byte_count': size, 'mode': stat.S_IMODE(path.stat().st_mode)})
            index.prove_membership()
        for row in iter_stream(snapshot_root, manifest['streams'][RETAINED], RETAINED, limits):
            if row['kind'] == 'directory':
                (stage / row['path']).mkdir(mode=0o700, parents=True, exist_ok=True)
        sync_tree_directories(stage)
        _atomic_json(copied, {'manifest_sha256': manifest_sha})
    elif strict_json_loads(read_bounded_document(copied, limits)) != {'manifest_sha256': manifest_sha}:
        raise OSError('historical restore copied checkpoint binding differs')
    status('receipting', complete_files=manifest['inventory']['item_count'])
    # A crash after the DB transaction but before the pointer can be completed
    # from its exact persisted plan/receipt; no original workers are consulted.
    store = _restore_store(stage)
    sources_path = work / 'sources.json'
    if not sources_path.exists():
        sources = {'manifest': _admit_file(store.blobs, snapshot_root / 'snapshot.json'),
                   'database': _admit_file(store.blobs, stage / 'lattice.sqlite3')}
        for name in ('admissions', 'executions'):
            sources[name] = {**_admit_file(store.blobs, snapshot_root / (name + '.jsonl')), 'item_count': manifest['streams'][name + '.jsonl']['item_count']}
        ancestors_path = work / 'ancestors.jsonl'
        count = 0
        with closing(_ro(blob_path(stage / 'blobs', sources['database']))) as sealed, ancestors_path.open('wb') as output:
            for reference in iter_receipt_references(sealed, stage / 'blobs', limits=limits):
                output.write(canonical_bytes(reference) + b'\n')
                count += 1
        sources['ancestors'] = {**_admit_file(store.blobs, ancestors_path), 'item_count': count}
        _atomic_json(sources_path, sources)
    sources = strict_json_loads(read_bounded_document(sources_path, limits))
    with closing(_ro(blob_path(stage / 'blobs', sources['database']))) as sealed:
        ceiling = sealed.execute('SELECT coalesce(max(seq),0) FROM events').fetchone()[0]
    envelope = plan['envelope']
    envelope['sources'] = [{'ref': sources[name]['content_ref'], 'revision': None, 'sha256': _digest(sources[name]['content_ref'])} for name in DEPENDENCIES]
    receipt = {'contract_version': CONTRACT, 'generated_object': envelope, 'snapshot_artifact_id': manifest['generated_object']['artifact_id'], 'sources': sources, 'through_seq': ceiling, 'policy': 'detached-history-explicit-continuation-only', 'aliases': {'original_data_root': manifest['generation_binding'].get('source'), 'original_snapshot': plan['snapshot_alias']}, 'proof_limit': 'independent-append-ledger-current-view-validation-required'}
    raw = canonical_bytes(receipt)
    digest = store.blobs.put(raw)
    reference = {'contract_version': CONTRACT, 'artifact_id': envelope['artifact_id'], 'content_ref': 'lattice:blob/' + digest, 'byte_count': len(raw)}
    _detach(store, receipt, reference)
    with store._connect() as connection:
        seq = connection.execute('SELECT seq FROM events WHERE event_type=? AND subject_id=?', (EVENT, reference['artifact_id'])).fetchone()[0]
        reference = {**reference, 'event_seq': seq}
        connection.execute('PRAGMA wal_checkpoint(TRUNCATE)')
    _atomic_json(stage / POINTER, reference, temporary_directory=work)
    status('verifying', receipt=reference)
    _prove_detached_state(store)
    check_boundary(stage, limits=limits)
    # End staging WAL mode explicitly. A read-only WAL connection can leave
    # SHM/empty WAL projections behind; the SQLite engine retires them here only
    # after a successful checkpoint. No committed WAL pages are omitted.
    with store._connect() as connection:
        if connection.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()[0] != 0:
            raise OSError('historical restore destination WAL checkpoint is busy')
        if connection.execute('PRAGMA journal_mode=DELETE').fetchone()[0] != 'delete':
            raise OSError('historical restore could not seal destination WAL state')
    _prove_restored_payload(snapshot_root, stage, manifest, reference, sources, limits)
    sync_tree_directories(stage)
    with (stage / 'lattice.sqlite3').open('rb') as database:
        from .durability import sync_file
        sync_file(database.fileno())
    status('publishing', receipt=reference)
    os.rename(stage, destination)
    sync_directory(destination.parent)
    _atomic_json(work / 'published.json', reference)
    status('complete', receipt=reference, complete_files=manifest['inventory']['item_count'])
    return manifest
