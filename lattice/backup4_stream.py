"""Bounded recovered Backup/4 members; no archive or application attestation.

The custody reader owns immutable archive/namespace identity and native process
qualification. These helpers independently check actual member bytes against
an already sealed original catalogue. Full SQL/CAS/journal recovery remains a
separate consumer, never implied by successful decoding of an image.
"""
from __future__ import annotations

from contextlib import closing, contextmanager
import gzip
import hashlib
from itertools import groupby, islice
import os
from pathlib import Path
import sqlite3
import stat
import tempfile

from . import diagnostics
from .backup4_catalogue import (
    CONTRACT, MAX_DATABASE_BYTES, _digest, _exact, _get, _regular, _token, open_catalogue,
)
from .canonical import canonical_bytes, strict_json_loads
from .snapshot_index import (
    DEFAULT_LIMITS, SnapshotIndex, SnapshotResourceRefusal, check_resources, checked_path,
    job_connect, recovery_temporary_directory, resource_file,
)

BLOCK_BYTES = 1024**2
PUBLICATION_BYTES = 1024**2


class _MemberBytes:
    """Read bounded blocks and prove the original member count and digest."""
    def __init__(self, stream, expected):
        self.stream, self.expected = stream, expected
        self.bytes = 0
        self.digest = hashlib.sha256()

    def read(self, size):
        if type(size) is not int or size < 0:
            raise OSError('unbounded archive member read')
        # Include one excess byte to distinguish exact EOF from an overflow.
        size = min(size, BLOCK_BYTES, self.expected['byte_count'] - self.bytes + 1)
        raw = self.stream.read(size)
        if not isinstance(raw, bytes) or len(raw) > size:
            raise OSError('binary member reader exceeded requested bound')
        self.bytes += len(raw)
        if self.bytes > self.expected['byte_count']:
            raise OSError('archive member exceeds original catalogue size')
        self.digest.update(raw)
        check_resources()
        return raw

    def complete(self):
        if self.read(1) or self.bytes != self.expected['byte_count'] or self.digest.hexdigest() != self.expected['sha256']:
            raise OSError('archive member differs from original catalogue')


@contextmanager
def _private_archive_output(destination):
    partial = destination.with_name(destination.name + '.partial')
    if destination.exists() or destination.is_symlink():
        raise FileExistsError('recovered image destination already exists')
    fd = os.open(partial, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, 'wb') as output:
        yield output
        output.flush()
        os.fsync(output.fileno())
    saved = partial.lstat()
    if not stat.S_ISREG(saved.st_mode) or saved.st_nlink != 1:
        raise OSError('recovered image partial ownership differs')
    # Only the new private partial is linked. Never replace an existing result.
    os.link(partial, destination, follow_symlinks=False)
    partial.unlink()
    directory = os.open(destination.parent, os.O_RDONLY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def _recovery_destination(destination, original):
    destination = _exact(destination)
    if destination.is_relative_to(Path(original).absolute()):
        raise ValueError('recovery output must stay outside original source')
    return destination


def materialize_archive_catalogue(archive, destination, *, admission):
    """Stage the exact catalogue from an already bound custody archive session.

    The owning operation accounts for the copy and admits reusable state.
    This result proves member bytes. The archive's catalogue_scope must still
    open and validate original declarations before interpreting any payload.
    """
    descriptor = archive.descriptor
    if descriptor.get('contract_version') != CONTRACT or descriptor.get('proof_scope') != 'original-declarations-only':
        raise ValueError('unsupported archive catalogue descriptor')
    expected = descriptor['catalogue']
    destination = _recovery_destination(destination, descriptor['intent']['binding']['source'])
    if destination == Path(expected['path']):
        raise ValueError('archive catalogue destination must differ from the original catalogue')
    size, sha = expected['byte_count'], expected['sha256']
    if type(size) is not int or not 1 <= size <= MAX_DATABASE_BYTES or not _digest(sha):
        raise OSError('archive catalogue requires a bounded byte identity')
    with admission(destination.parent, size + PUBLICATION_BYTES):
        with _private_archive_output(destination) as output:
            with archive.open_catalogue_bytes() as raw:
                member = _MemberBytes(raw, expected)
                while block := member.read(BLOCK_BYTES):
                    output.write(block)
                member.complete()
    return {'proof_scope': 'catalogue-image-only', 'path': str(destination),
            'byte_count': size, 'sha256': sha, 'planned_peak_bytes': size + PUBLICATION_BYTES}


def decode_database(descriptor, open_member, destination, *, admission, catalogue_path=None):
    """Open the descriptor's exact catalogue and recover one logical image."""
    with open_catalogue(descriptor, catalogue_path=catalogue_path) as catalogue:
        return decode_catalogued_database(catalogue, open_member, destination, admission=admission)


def decode_catalogued_database(catalogue, open_member, destination, *, admission):
    """Decode one gzip image using an already independently verified catalogue.

    Use this while custody's catalogue_scope is active. A second catalogue
    validation is unnecessary. Commit the result only after the member's late
    native exit has succeeded. Existing outputs and partials are refused.
    """
    binding = _get(catalogue, 'intent')['binding']
    destination = _recovery_destination(destination, binding['source'])
    logical = binding['database']
    row = catalogue.execute('SELECT byte_count,sha256 FROM entry WHERE path=?', (logical['path'],)).fetchone()
    if row is None:
        raise OSError('original compressed database member missing')
    compressed = {'byte_count': row[0], 'sha256': row[1]}
    digest, size = hashlib.sha256(), 0
    with admission(destination.parent, logical['byte_count'] + PUBLICATION_BYTES):
        with _private_archive_output(destination) as output:
            with open_member(logical['path']) as raw:
                member = _MemberBytes(raw, compressed)
                with gzip.GzipFile(fileobj=member, mode='rb') as decoded:
                    while block := decoded.read(min(BLOCK_BYTES, logical['byte_count'] - size + 1)):
                        check_resources()
                        size += len(block)
                        if size > logical['byte_count']:
                            raise OSError('decoded database exceeds original logical size')
                        digest.update(block)
                        output.write(block)
                member.complete()
                if size != logical['byte_count'] or digest.hexdigest() != logical['sha256']:
                    raise OSError('decoded database differs from original logical identity')
    return {'proof_scope': 'database-image-only', 'path': str(destination),
            'byte_count': size, 'sha256': digest.hexdigest(), 'compressed': compressed,
            'planned_peak_bytes': logical['byte_count'] + PUBLICATION_BYTES}


@contextmanager
def verified_database(catalogue, image, *, limits=DEFAULT_LIMITS):
    """Pin and assess the exact decoded image for subsequent native reads.

    The caller owns the admitted private recovery directory and an already
    verified catalogue connection. The pinned connection and SQL report remain
    in scope for journal and CAS census. Completion must follow context exit.
    """
    with _pinned_verified_database(catalogue, image, limits=limits) as (connection, report, _):
        yield connection, report


@contextmanager
def _pinned_verified_database(catalogue, image, *, limits):
    image = _exact(image)
    original = Path(_get(catalogue, 'intent')['binding']['source'])
    if image.is_relative_to(original):
        raise OSError('recovered database must be independent of the original source')
    header = strict_json_loads(_get(catalogue, 'original_header'))
    expected = header['database']
    companions = tuple(image.with_name(image.name + suffix) for suffix in ('-wal', '-shm', '-journal'))

    def standalone():
        if any(path.exists() or path.is_symlink() for path in companions):
            raise OSError('recovered database is not a standalone image')

    standalone()
    with _regular(image) as raw:
        opened = os.fstat(raw.fileno())
        if opened.st_size != expected['byte_count']:
            raise OSError('recovered database length differs from the original declaration')
        identity = _token(opened)

        def check_image():
            standalone()
            try:
                current = image.lstat()
            except FileNotFoundError as error:
                raise OSError('recovered database file identity changed') from error
            if _token(current) != identity or _token(os.fstat(raw.fileno())) != identity:
                raise OSError('recovered database file identity changed')

        member = _MemberBytes(raw, expected)
        while member.read(BLOCK_BYTES):
            pass
        member.complete()
        check_image()
        with closing(job_connect(image.as_uri() + '?mode=ro&immutable=1', uri=True)) as connection:
            check_image()
            connection.row_factory = sqlite3.Row
            connection.execute('PRAGMA foreign_keys=ON')
            diagnostics._begin_read_snapshot(connection)
            report = diagnostics.assess_database(connection, limits=limits)
            expected_state = header.get('state_digest')
            if expected_state is not None and report['state_digest'] != expected_state:
                raise OSError('recovered database state differs from the original snapshot')
            # Store assessment uses named rows. The independent receipt reader
            # compares native SQLite tuples against retained values.
            connection.row_factory = None
            check_image()
            yield connection, report, check_image
            check_image()


def _journal_references(run, prefix, members, limits):
    """Keep native control references inside the exact staged population."""
    def member(name, *, document=False):
        checked_path(name, limits)
        size = members.get(prefix + name)
        if size is None:
            raise OSError('journal control refers to a missing declared member')
        if document and size > limits.document_bytes:
            raise SnapshotResourceRefusal('journal control exceeds document limit')
        return run / name

    start = diagnostics._read_json_object(member('start.json', document=True), limits=limits)
    for key, default in (('stdout', 'stdout.log'), ('stderr', 'stderr.log'), ('progress', 'progress.jsonl')):
        member(str(start.get(key, default)))
    if prefix + 'checkpoint.json' in members:
        checkpoint = diagnostics._read_json_object(member('checkpoint.json', document=True), limits=limits)
        request = diagnostics._read_json_object(member(checkpoint.get('request'), document=True), limits=limits)
        for key in ('prompt', 'provider_prompt', 'system_prompt'):
            if key == 'prompt' or request.get(key) is not None:
                member(request.get(key), document=True)


def _journal_members(catalogue, journal, *, max_bytes, max_files, limits):
    checked_path(journal, limits)
    if '/' in journal:
        raise ValueError('one journal identity required')
    if type(max_bytes) is not int or max_bytes < 0 or type(max_files) is not int or not 1 <= max_files <= 4096:
        raise ValueError('finite per-journal byte and file caps required')
    prefix = 'model-runs/' + journal + '/'
    end = prefix[:-1] + '0'
    query = 'SELECT path,byte_count,sha256 FROM entry WHERE path>=? AND path<? ORDER BY path'
    rows = catalogue.execute(query + ' LIMIT ?', (prefix, end, max_files + 1)).fetchall()
    total = sum(size for _, size, _ in rows)
    if not rows:
        raise OSError('journal has no declared members')
    if len(rows) > max_files or total > max_bytes:
        raise SnapshotResourceRefusal('journal exceeds declared file or byte cap')
    return prefix, rows, total


def _staged_journal_state(run, prefix, rows, journal_census, ancestry_checked, limits):
    historical = journal_census if ancestry_checked else None
    is_historical = historical is not None and historical.execute(
        'SELECT 1 FROM diagnostic_journals WHERE id=?', (run.name,)
    ).fetchone() is not None
    if not is_historical:
        _journal_references(run, prefix, {name: size for name, size, _ in rows}, limits)
    return diagnostics._assess_one_model_run(
        run, limits=limits, historical_journals=historical, admitted_journals=journal_census,
    )


def assess_journal(catalogue, journal, open_member, workspace, *, admission, journal_census,
                   ancestry_checked=False, max_bytes, max_files, limits=DEFAULT_LIMITS):
    """Assess one declared journal using ordinary Lattice journal semantics.

    The caller keeps a verified `open_catalogue` connection and binds the exact
    archive and whole namespace. Its journal_census comes from the same pinned
    recovered SQL as diagnostics; ancestry_checked selects only independently
    qualified historical membership. This result covers one journal. The
    caller commits accepted results and checks the complete journal roster.
    """
    workspace = _exact(workspace)
    original = Path(_get(catalogue, 'intent')['binding']['source'])
    if workspace.is_relative_to(original):
        raise ValueError('journal workspace intersects the original source')
    prefix, rows, total = _journal_members(catalogue, journal, max_bytes=max_bytes, max_files=max_files, limits=limits)
    # Budget block rounding for each file plus each possible path prefix on
    # the staging volume. Content writes have the separate exact logical cap.
    unit = os.statvfs(workspace).f_frsize
    overhead = unit * (2 + sum(name.count('/') for name, _, _ in rows))
    with admission(workspace, total + overhead + PUBLICATION_BYTES):
        with tempfile.TemporaryDirectory(dir=workspace, prefix='journal-') as work:
            run = Path(work) / journal
            run.mkdir(mode=0o700)
            for name, size, sha in rows:
                local = run / checked_path(name[len(prefix):], limits)
                local.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
                fd = os.open(local, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
                with os.fdopen(fd, 'wb') as output, open_member(name) as raw:
                    member = _MemberBytes(raw, {'byte_count': size, 'sha256': sha})
                    while block := member.read(BLOCK_BYTES):
                        output.write(block)
                    member.complete()
            result = _staged_journal_state(run, prefix, rows, journal_census, ancestry_checked, limits)
    return {'proof_scope': 'journal-only', 'journal': journal, 'file_count': len(rows),
            'byte_count': total, 'journal_state': result}



def assess_staged_journal(catalogue, journal, stage, *, journal_census, ancestry_checked=False,
                          max_bytes, max_files, limits=DEFAULT_LIMITS):
    """Interpret one custody-verified journal directly in its private batch.

    The caller supplies the independently validated exact members and holds the
    exclusive staging scope through return. This checks native journal
    semantics against the pinned database census. The caller admits neither
    this verdict nor batch bytes until its native batch boundary settles.
    """
    stage = _exact(stage)
    original = Path(_get(catalogue, 'intent')['binding']['source'])
    if stage.is_relative_to(original) or original.is_relative_to(stage):
        raise OSError('staged journal workspace intersects the original source')
    prefix, rows, total = _journal_members(catalogue, journal, max_bytes=max_bytes, max_files=max_files, limits=limits)
    run = _exact(stage / prefix)
    directory = run.lstat()
    if not stat.S_ISDIR(directory.st_mode):
        raise OSError('verified batch has no original journal directory')
    before = _token(directory)
    files = []
    for name, size, _ in rows:
        check_resources()
        member = _exact(stage / name)
        info = member.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size != size:
            raise OSError('staged journal member differs from its verified declaration')
        files.append((member, _token(info)))

    result = _staged_journal_state(run, prefix, rows, journal_census, ancestry_checked, limits)
    if _token(_exact(run).lstat()) != before or any(_token(_exact(path).lstat()) != token for path, token in files):
        raise OSError('staged journal changed during native assessment')
    return {'proof_scope': 'journal-only', 'journal': journal, 'file_count': len(rows),
            'byte_count': total, 'journal_state': result}


def _observed_original_blob(catalogue, observed_identity, digest):
    declaration = catalogue.execute('SELECT sha256,byte_count FROM entry WHERE path=?',
                                    (f'blobs/{digest[:2]}/{digest}',)).fetchone()
    if declaration is None or declaration[0] != digest:
        raise OSError('required blob is absent from the original inventory: ' + digest)
    identity = observed_identity(digest)
    if (not isinstance(identity, tuple) or len(identity) != 2 or type(identity[1]) is not int
            or identity != declaration):
        raise OSError('required blob lacks matching completed archive byte evidence: ' + digest)
    return declaration


def _original_cas(catalogue, cas):
    from .snapshot_verification import ObservedRecoveryCAS

    def observed(digest):
        return _observed_original_blob(catalogue, cas.observed_identity, digest)

    return ObservedRecoveryCAS(observed, cas.borrow)


@contextmanager
def archive_cas_scope(catalogue, open_member, observed_identity, workspace, *, admission, max_workspace_bytes):
    """Borrow actual structured bytes from the same qualified archive as the audit.

    The caller supplies a completed byte-observation lookup and the immutable
    archive session's member reader. One existing volume admission covers the
    combined live borrows, including nested receipt streams next to an ancestral
    database. The caller accounts separately for the archive transport and other
    verification work. Private copies are disposable and never public evidence.
    """
    from .snapshot_verification import ObservedRecoveryCAS

    if type(max_workspace_bytes) is not int or max_workspace_bytes < 0:
        raise ValueError('finite archive CAS workspace byte cap required')
    workspace = _exact(workspace)
    original = Path(_get(catalogue, 'intent')['binding']['source'])
    if workspace.is_relative_to(original):
        raise ValueError('archive CAS workspace intersects the original source')
    block_size = os.statvfs(workspace).f_frsize
    reserved = 0
    admitted = False

    @contextmanager
    def borrow(digest):
        nonlocal reserved
        if not admitted:
            raise OSError('archive CAS workspace admission is closed')
        if not _digest(digest):
            raise OSError('invalid original blob digest')
        _, size = _observed_original_blob(catalogue, observed_identity, digest)
        # Round the payload to the allocation unit and budget two additional
        # blocks for its private directory and file metadata.
        planned = ((size + block_size - 1) // block_size + 2) * block_size
        if reserved + planned > max_workspace_bytes:
            raise SnapshotResourceRefusal('archive CAS borrow exceeds aggregate workspace byte cap')
        reserved += planned
        try:
            with tempfile.TemporaryDirectory(dir=workspace, prefix='archive-cas-') as home:
                path = Path(home) / 'member'
                with resource_file(path):
                    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
                    with os.fdopen(fd, 'wb') as output, open_member(f'blobs/{digest[:2]}/{digest}') as raw:
                        member = _MemberBytes(raw, {'byte_count': size, 'sha256': digest})
                        while block := member.read(BLOCK_BYTES):
                            output.write(block)
                        member.complete()
                    # A stream can reject at native close after yielding all bytes.
                    yield path
        finally:
            reserved -= planned

    with admission(workspace, max_workspace_bytes):
        admitted = True
        try:
            yield ObservedRecoveryCAS(observed_identity, borrow)
        finally:
            admitted = False


def assess_required_blobs(connection, catalogue, cas, workspace, *, limits=DEFAULT_LIMITS):
    """Compare native SQL dependencies to the original catalogue and byte audit.

    The caller owns a pinned verified_database connection and an already
    qualified byte observation scope for the exact archive. Only structured
    objects are borrowed individually. This phase writes no payload or proof
    files and shares the caller's native spool and disk admission.
    """
    if not connection.in_transaction:
        raise OSError('archive blob census requires the pinned recovered database')
    from .recovery_references import iter_referenced_blob_digests
    checked = _original_cas(catalogue, cas)
    count = size = 0
    roster = hashlib.sha256()
    root = _exact(workspace)
    original = Path(_get(catalogue, 'intent')['binding']['source'])
    if root.is_relative_to(original):
        raise OSError('blob census spool intersects the original source')
    with closing(iter_referenced_blob_digests(connection, root / 'blobs', limits=limits,
                                             spool_directory=root, cas=checked)) as required:
        for digest in required:
            check_resources()
            _, byte_count = checked.observed_identity(digest)
            count += 1
            size += byte_count
            roster.update(bytes.fromhex(digest))
            roster.update(byte_count.to_bytes(8, 'big'))
    return {'proof_scope': 'required-blobs-only', 'referenced_blob_count': count,
            'referenced_blob_bytes': size, 'required_blobs_sha256': roster.hexdigest()}



@contextmanager
def archive_journal_census(connection, catalogue, open_member, cas, workspace, *, limits=DEFAULT_LIMITS):
    """Keep journal admission and optional ancestry together under one pinned read."""
    if not connection.in_transaction:
        raise OSError('archive journal census requires the pinned recovered database')
    workspace = _exact(workspace)
    original = Path(_get(catalogue, 'intent')['binding']['source'])
    if workspace.is_relative_to(original):
        raise OSError('journal census spool intersects the original source')
    from .historical_restore import POINTER

    row = catalogue.execute('SELECT byte_count,sha256 FROM entry WHERE path=?', (POINTER,)).fetchone()
    pointer = None
    if row is not None:
        size, digest = row
        if size > limits.document_bytes:
            raise SnapshotResourceRefusal('historical receipt pointer exceeds document limit')
        pointer = bytearray()
        with open_member(POINTER) as raw:
            member = _MemberBytes(raw, {'byte_count': size, 'sha256': digest})
            while block := member.read(BLOCK_BYTES):
                pointer.extend(block)
            member.complete()
        pointer = bytes(pointer)

    with SnapshotIndex(directory=workspace, limits=limits) as index:
        historical = diagnostics._historical_journals(
            connection, workspace, index.connection, limits=limits,
            cas=_original_cas(catalogue, cas), pointer_bytes=pointer, spool_directory=workspace,
        )
        diagnostics._admitted_journals(connection, index.connection)
        yield index.connection, historical


def _archive_journal_plans(catalogue, limits, *, max_bytes, max_files):
    """Stable, finite file groups from the already verified original catalogue."""
    if catalogue.execute("SELECT 1 FROM entry WHERE path='model-runs'").fetchone():
        raise OSError('original model-runs must be a directory')
    rows = catalogue.execute(
        "SELECT path,sha256,byte_count,mode FROM entry "
        "WHERE path>='model-runs/' AND path<'model-runs0' ORDER BY path COLLATE BINARY"
    )

    def identity(row):
        parts = checked_path(row[0], limits).split('/', 2)
        if len(parts) != 3:
            raise OSError('original model-runs files must be inside a journal')
        return parts[1]

    for name, members in groupby(rows, key=identity):
        digest = hashlib.sha256()
        count = size = 0
        for path, sha, byte_count, mode in members:
            check_resources()
            digest.update(canonical_bytes([path, sha, byte_count, mode]) + b'\n')
            count += 1
            size += byte_count
            if count > max_files or size > max_bytes:
                raise SnapshotResourceRefusal('journal exceeds declared file or byte cap')
        yield {'journal': name, 'file_count': count, 'byte_count': size,
               'members_sha256': digest.hexdigest()}


def archive_journal_plans(catalogue, *, max_bytes, max_files, limits=DEFAULT_LIMITS):
    """Enumerate the canonical contiguous journal plans used by native custody."""
    if type(max_bytes) is not int or max_bytes < 0 or type(max_files) is not int or not 1 <= max_files <= 4096:
        raise ValueError('finite per-journal byte and file caps required')
    plans = _archive_journal_plans(catalogue, limits, max_bytes=max_bytes, max_files=max_files)
    for ordinal, plan in enumerate(plans):
        yield {'ordinal': ordinal, **plan}


def assess_archive_journal_batch(
    session, journal_plans, *, read_journal_batch, journal_census, byte_limit,
    max_bytes, max_files, ancestry_checked=False, limits=DEFAULT_LIMITS,
):
    """Return provisional native verdicts only after the verified batch closes.

    The operator selects a contiguous range from archive_journal_plans and
    supplies the pinned application admission and ancestry census. The custody
    context proves selection and bytes and rechecks the private stage on exit.
    This unit does not admit a whole-archive proof or a final journal checkpoint.
    """
    catalogue = session.members
    if not session.active or catalogue is None:
        raise OSError('journal assessment requires the exact open archive and catalogue')
    # CustodyBackup4JournalBatch/1 admits at most 128 journal plans.
    plans = [dict(plan) for plan in islice(journal_plans, 129)]
    if not 1 <= len(plans) <= 128:
        raise ValueError('journal assessment needs a bounded custody batch')
    with read_journal_batch(session, plans, byte_limit=byte_limit) as batch:
        proof = batch.proof
        binding = {**_archive_receipt_binding(session), 'contract': 'CustodyBackup4JournalBatch/1',
                   'fileCount': sum(plan['file_count'] for plan in plans),
                   'logicalBytes': sum(plan['byte_count'] for plan in plans)}
        if (not isinstance(proof, dict) or any(proof.get(key) != value for key, value in binding.items())
                or canonical_bytes(proof.get('plans')) != canonical_bytes(plans)
                or not _digest(proof.get('selectorSha256')) or not _digest(proof.get('nativeOutputSha256'))):
            raise OSError('staged journal proof differs from the requested archive batch')
        verdicts = []
        for plan in plans:
            report = assess_staged_journal(
                catalogue, plan['journal'], batch.root, journal_census=journal_census,
                ancestry_checked=ancestry_checked, max_bytes=max_bytes, max_files=max_files, limits=limits,
            )
            if (report['file_count'], report['byte_count']) != (plan['file_count'], plan['byte_count']):
                raise OSError('staged journal result differs from its exact plan')
            verdicts.append({'ordinal': plan['ordinal'], **report})
    return {'custody': proof, 'journals': verdicts}


def _archive_journal_input(catalogue, archive_input_sha256, verifier_sha256, max_bytes, max_files, limits):
    binding = _get(catalogue, 'intent')['binding']
    return hashlib.sha256(canonical_bytes({
        'archive': archive_input_sha256,
        'verifier': verifier_sha256,
        'snapshot': binding['controls']['snapshot.json']['sha256'],
        'inventory': binding['inventory']['sha256'],
        'database': binding['database']['sha256'],
        'max_bytes': max_bytes,
        'max_files': max_files,
        'limits': {key: getattr(limits, key) for key in ('document_bytes', 'path_bytes', 'path_depth', 'row_bytes')},
    })).hexdigest()


def iter_archive_journals(
    connection, catalogue, open_member, cas, workspace, *, admission, archive_input_sha256,
    verifier_sha256, max_bytes, max_files, admitted_prefix=(), admit_journal=None, limits=DEFAULT_LIMITS,
):
    """Yield archive-bound journal outcomes in verified catalogue order.

    The installed caller supplies the exact archive/namespace evidence digest,
    verifier closure and a previously admitted prefix from its existing durable
    operation. Each yielded record covers one checked journal. A caller may
    admit it as a resume unit only after the separate native member reader has
    successfully closed. Whole namespace and recovery are separate outcomes.
    """
    if not _digest(archive_input_sha256) or not _digest(verifier_sha256):
        raise ValueError('exact archive and verifier binding digests required')
    if type(max_bytes) is not int or max_bytes < 0 or type(max_files) is not int or not 1 <= max_files <= 4096:
        raise ValueError('finite per-journal byte and file caps required')
    input_sha256 = _archive_journal_input(
        catalogue, archive_input_sha256, verifier_sha256, max_bytes, max_files, limits,
    )
    committed = iter(admitted_prefix)
    pending = object()
    prior = next(committed, pending)
    with archive_journal_census(connection, catalogue, open_member, cas, workspace, limits=limits) as (census, historical):
        plans = archive_journal_plans(catalogue, max_bytes=max_bytes, max_files=max_files, limits=limits)
        for plan in plans:
            base = {'contract_version': 'LatticeArchiveJournalCheck/1.0', 'input_sha256': input_sha256, **plan}
            if prior is not pending:
                if (not isinstance(prior, dict) or set(prior) != set(base) | {'journal_state'}
                        or prior['journal_state'] not in ('ordinary', 'initializer', 'terminal', 'historical')
                        or canonical_bytes(prior) != canonical_bytes({**base, 'journal_state': prior['journal_state']})):
                    raise OSError('admitted journal prefix differs from the current archive proof input')
                outcome = prior
                prior = next(committed, pending)
            else:
                report = assess_journal(
                    catalogue, plan['journal'], open_member, workspace,
                    admission=admission, journal_census=census, ancestry_checked=historical,
                    max_bytes=max_bytes, max_files=max_files, limits=limits,
                )
                if (report['file_count'], report['byte_count']) != (plan['file_count'], plan['byte_count']):
                    raise OSError('verified journal differs from its original plan')
                outcome = {**base, 'journal_state': report['journal_state']}
                if admit_journal is not None:
                    admit_journal(dict(outcome))
            yield outcome
        if prior is not pending:
            raise OSError('admitted journal prefix exceeds the original roster')


def _archive_receipt_binding(session):
    return {'snapshot': session.snapshot, 'repositoryId': session.scope.repository_id,
            'receiptSha256': session.receipt_digest, 'manifestSha256': session.manifest_digest}


def _check_archive_namespace_proof(session, proof):
    binding = {
        **_archive_receipt_binding(session),
        'contract': 'CustodyBackup4ArchiveNamespace/1',
        'scope': 'namespace-and-file-metadata-only',
        'directoryNamespaceSha256': session.namespace['sha256'],
    }
    if (not isinstance(proof, dict) or any(proof.get(key) != value for key, value in binding.items())
            or not _digest(proof.get('listingSha256'))):
        raise OSError('verified custody namespace belongs to another archive session')


@contextmanager
def verify_archive_journal_namespace(
    session, workspace, *, assess_namespace, maximum_listing_bytes,
    scratch_database_bytes, roster_database_bytes, limits=DEFAULT_LIMITS, on_progress=None,
):
    """Keep the verified custody directory roster in the enclosing workspace.

    The same-session custody verifier emits its callbacks only after its
    complete native listing closes. The operator's existing capacity admission
    covers both its scratch allowance and this disposable, bounded roster.
    The returned proof is namespace evidence only. Consume the names while the
    context is open, and bind payload observations to the same archive later.
    """
    workspace = _exact(workspace)
    if workspace.is_relative_to(session.original_root):
        raise ValueError('archive journal workspace intersects the original source')
    if type(roster_database_bytes) is not int or roster_database_bytes <= 0:
        raise ValueError('archive journal namespace needs a bounded roster allowance')
    expected_count = session.seal['original']['directoryCount']
    if type(expected_count) is not int or expected_count <= 0:
        raise ValueError('archive journal namespace needs a sealed directory population')
    prefix = 'model-runs/'
    count = 0
    root_seen = False

    with recovery_temporary_directory(prefix='backup4-journal-roster-', dir=workspace) as private:
        with closing(job_connect(Path(private) / 'directories.sqlite', spool=True)) as db:
            pages = roster_database_bytes // db.execute('PRAGMA page_size').fetchone()[0]
            if pages < 2 or db.execute(f'PRAGMA max_page_count={pages}').fetchone()[0] != pages:
                raise SnapshotResourceRefusal('archive journal roster exceeds its workspace allowance')
            db.execute('PRAGMA journal_mode=OFF')
            db.execute('PRAGMA cache_size=-2048')
            db.execute('CREATE TABLE verified_journal_dirs(name TEXT PRIMARY KEY) WITHOUT ROWID')

            def record_directory(relative_path, _mode):
                nonlocal count, root_seen
                check_resources()
                count += 1
                if count > expected_count:
                    raise OSError('verified custody directory population exceeds its seal')
                if not relative_path:
                    if relative_path != '' or root_seen:
                        raise OSError('verified custody directory root differs')
                    root_seen = True
                    return
                if relative_path.startswith(prefix):
                    name = relative_path[len(prefix):]
                    if '/' not in name:
                        checked_path(name, limits)
                        if db.execute('INSERT OR IGNORE INTO verified_journal_dirs VALUES (?)', (name,)).rowcount != 1:
                            raise OSError('verified custody directory roster repeats a journal')

            proof = assess_namespace(
                session, workspace, maximum_listing_bytes=maximum_listing_bytes,
                scratch_database_bytes=scratch_database_bytes, on_progress=on_progress,
                on_verified_directory=record_directory,
            )
            _check_archive_namespace_proof(session, proof)
            reported_count = proof.get('directoryCount')
            if not root_seen or count != expected_count or type(reported_count) is not int or reported_count != count:
                raise OSError('verified custody directory population differs from its seal')
            with closing(db.execute('SELECT name FROM verified_journal_dirs ORDER BY name')) as rows:
                yield proof, (row[0] for row in rows)


def native_archive_application_input(session, namespace, coverage):
    """Bind the complete native custody proofs to this application input.

    Obtain both proof objects from the installed custody verifiers in the
    enclosing archive and catalogue context. This check binds the results of
    those verifiers, including the complete ordered unit chain, so a previous
    journal checkpoint cannot be replayed under a different archive audit.
    """
    if not session.active or session.members is None:
        raise OSError('application proof needs an active archive and catalogue')
    _check_archive_namespace_proof(session, namespace)
    archive = {
        **_archive_receipt_binding(session), 'archiveRoot': str(session.original_root),
        'catalogueSha256': session.descriptor['catalogue']['sha256'],
    }
    if (not isinstance(coverage, dict) or coverage.get('contract') != 'CustodyBackup4PayloadCoverage/1'
            or coverage.get('scope') != 'all-original-file-bytes' or coverage.get('archive') != archive
            or not _digest(coverage.get('planSha256'))):
        raise OSError('complete custody payload coverage belongs to another archive session or proof scope')
    accepted = coverage.get('acceptedUnitSha256')
    if not isinstance(accepted, list) or not accepted or not all(_digest(digest) for digest in accepted):
        raise OSError('complete custody payload coverage lacks a settled unit chain')
    sealed = session.seal['original']
    for field in ('fileCount', 'logicalBytes'):
        for proof in (namespace, coverage):
            if type(proof.get(field)) is not int or proof[field] != sealed[field]:
                raise OSError('custody archive population differs from its original seal')
    if type(namespace.get('directoryCount')) is not int or namespace['directoryCount'] != sealed['directoryCount']:
        raise OSError('custody archive directory population differs from its original seal')
    return hashlib.sha256(canonical_bytes({'namespace': namespace, 'payload': coverage})).hexdigest()


def _check_archive_journal_roster(catalogue, journal_namespace, workspace, max_bytes, max_files, limits):
    # Store only the expected journal names in the native workspace. Custody
    # can stream directory names in its own order, including empty directories.
    workspace = _exact(workspace)
    if workspace.is_relative_to(Path(_get(catalogue, 'intent')['binding']['source'])):
        raise OSError('archive journal workspace intersects the original source')
    plans = _archive_journal_plans(catalogue, limits, max_bytes=max_bytes, max_files=max_files)
    with SnapshotIndex(directory=workspace, limits=limits) as index, closing(plans):
        roster = index.connection
        roster.execute('CREATE TABLE expected_journals(name TEXT PRIMARY KEY) WITHOUT ROWID')
        roster.executemany('INSERT INTO expected_journals VALUES (?)', ((plan['journal'],) for plan in plans))
        for actual in journal_namespace:
            check_resources()
            checked_path(actual, limits)
            if roster.execute('DELETE FROM expected_journals WHERE name=?', (actual,)).rowcount != 1:
                raise OSError('verified archive directory membership contains an unexpected or repeated journal')
        if roster.execute('SELECT 1 FROM expected_journals LIMIT 1').fetchone() is not None:
            raise OSError('verified archive directory membership omits an original journal')


def _archive_journal_summary(journals):
    roster = hashlib.sha256()
    model_runs = {'run_count': 0, 'terminal_count': 0, 'journal_bytes': 0,
                  'historical_diagnostic_count': 0, 'unadmitted_initializer_count': 0}
    for journal in journals:
        state = journal['journal_state']
        model_runs['run_count'] += 1
        model_runs['terminal_count'] += state == 'terminal'
        model_runs['journal_bytes'] += journal['byte_count']
        model_runs['historical_diagnostic_count'] += state == 'historical'
        model_runs['unadmitted_initializer_count'] += state == 'initializer'
        roster.update(canonical_bytes(journal) + b'\n')
    return model_runs, roster.hexdigest()


def assess_archive_application(
    catalogue, image, open_member, cas, workspace, *, admission, snapshot_sha256,
    archive_input_sha256, verifier_sha256, journal_namespace, max_bytes, max_files,
    admitted_prefix=(), admit_journal, limits=DEFAULT_LIMITS,
):
    """Assess application state on an already qualified custody readback.

    The operator supplies the verified archive header digest, complete byte
    observations and the first-level model-runs directory names from the same
    verified namespace. Any empty journal directory must still appear. The
    catalogue order defines journal checkpoints independently of directory
    enumeration. Admission and publication belong to the enclosing custody
    operation.
    """
    if not all(_digest(value) for value in (snapshot_sha256, archive_input_sha256, verifier_sha256)):
        raise ValueError('exact snapshot, archive and verifier binding digests required')
    if type(max_bytes) is not int or max_bytes < 0 or type(max_files) is not int or not 1 <= max_files <= 4096:
        raise ValueError('finite per-journal byte and file caps required')
    if not callable(admit_journal):
        raise ValueError('the enclosing operation must admit verified journals')
    binding = _get(catalogue, 'intent')['binding']
    if binding['controls']['snapshot.json']['sha256'] != snapshot_sha256:
        raise OSError('qualified archive header differs from original catalogue')

    _check_archive_journal_roster(catalogue, journal_namespace, workspace, max_bytes, max_files, limits)

    with _pinned_verified_database(catalogue, image, limits=limits) as (connection, database, check_image):
        def admit_verified_journal(outcome):
            # Refuse before the caller can retain an invalid outcome as a resumable unit.
            check_image()
            admit_journal(outcome)

        blobs = assess_required_blobs(connection, catalogue, cas, workspace, limits=limits)
        results = iter_archive_journals(
            connection, catalogue, open_member, cas, workspace, admission=admission,
            archive_input_sha256=archive_input_sha256, verifier_sha256=verifier_sha256,
            max_bytes=max_bytes, max_files=max_files, admitted_prefix=admitted_prefix,
            admit_journal=admit_verified_journal, limits=limits,
        )
        with closing(results):
            model_runs, journal_digest = _archive_journal_summary(results)
    return {'proof_scope': 'application-semantics-only', 'snapshot_sha256': snapshot_sha256,
            'archive_input_sha256': archive_input_sha256, 'verifier_sha256': verifier_sha256,
            'database': database, 'required_blobs': blobs, 'model_runs': model_runs,
            'journal_results_sha256': journal_digest}
