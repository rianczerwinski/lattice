"""Database-only local upgrade recovery. External canonical evidence stays in place.

The image is not a standalone disaster backup. A live permit and native writer
reservation authorize migration; persisted metadata never grants that authority.
"""
from contextlib import closing
from contextlib import contextmanager
from contextlib import ExitStack
from itertools import zip_longest
import json
import os
import resource
import re
from pathlib import Path
import sqlite3
import stat
import sys
import time
import uuid


CONTRACT = 'LatticeLocalUpgradeRollback/1.0'
INTEGRITY_REPORT_SECONDS = 15


@contextmanager
def _bounded_reads(*connections, observe_sql=None):
    """Use the enclosing preparation allowance, including Python iteration.

    This is the existing bounded SQLite reader policy. Progress callbacks
    interrupt SQL; the yielded check covers Python work between statements.
    Recovery already enters an independent scope with its retained limits.
    """
    from lattice.migration_permit import preparation_deadline, remaining_seconds, preparation_error
    deadline = preparation_deadline()
    def check():
        remaining_seconds(deadline)
    def progress():
        now = time.monotonic()
        if now >= deadline:
            return 1
        if observe_sql is not None:
            observe_sql(now)
        return 0
    for db in connections:
        db.execute('PRAGMA cache_size=-2048')
        db.execute('PRAGMA temp_store=FILE')
        db.execute('PRAGMA mmap_size=0')
        db.set_progress_handler(progress, 1000)
    try:
        check()
        yield check
        check()
    except sqlite3.Error as error:
        converted = preparation_error(error)
        if converted is error:
            raise
        raise converted from error
    finally:
        for db in connections:
            db.set_progress_handler(None, 0)


def _rows_equal(old, new, table, order, check, *, head=None, excluded=()):
    """Exact comparison with a sequential fast path, then logical-key fallback.

    SQLite backup preserves row layout, as does the restricted 17→17 reopen.
    Physical traversal avoids random payload reads through text-key indexes.
    Rowid is never evidence: if order differs, compare by the original keys.
    The fallback keeps valid logical equality across rebuilt/reordered tables.
    """
    missing = object()
    for traversal in ('_rowid_', order):
        original = old.execute('SELECT * FROM "'+table+'" ORDER BY '+traversal)
        query = 'SELECT * FROM "'+table+'"'
        parameters = ()
        if head is not None:
            column, value = head
            query += ' WHERE "'+column+'"<=?'
            parameters = (value,)
        actual = new.execute(query+' ORDER BY '+traversal, parameters)
        try:
            selected = (row for row in actual if not excluded or row['profile_id'] not in excluded)
            for index, (left, right) in enumerate(zip_longest(original, selected, fillvalue=missing)):
                if index % 256 == 0:
                    check()
                if left is missing or right is missing or tuple(left) != tuple(right):
                    break
            else:
                check()
                return True
        finally:
            original.close()
            actual.close()
    return False


def status(i, home, phase, **extra):
    # Observations are intentionally outside immutable permission bindings.
    path = home/'status.json'
    value = json.loads(path.read_bytes()) if path.exists() else dict(started_at=time.strftime('%Y%m%dT%H%M%S'), started_seconds=time.time())
    usage=resource.getrusage(resource.RUSAGE_SELF)
    value.update(phase=phase, elapsed_seconds=max(0, time.time()-value['started_seconds']),
        cpu_seconds=usage.ru_utime+usage.ru_stime, max_rss_native_units=usage.ru_maxrss,
        local_image_bytes=(home/'lattice.sqlite3').stat().st_size if (home/'lattice.sqlite3').exists() else 0,
        eta=None, eta_qualification='unmeasured', **extra)
    i.write_atomic(path, json.dumps(value, sort_keys=True).encode(), mode=0o600)


def selected(i):
    """Schema-sized routing only; actual guarded transaction rechecks all state."""
    from lattice import LatticeConfig, LatticeStore
    from lattice.restricted_upgrade import _schema, admitted_reference, transition_reference
    database = i.DEFAULT_DATA_ROOT/'lattice.sqlite3'
    if not database.exists():
        return False
    store = object.__new__(LatticeStore)
    store.config = LatticeConfig(data_root=i.DEFAULT_DATA_ROOT, axisvi_root=None)
    with closing(sqlite3.connect(database.as_uri()+'?mode=ro', uri=True)) as db:
        versions = [r[0] for r in db.execute('SELECT version FROM schema_migrations ORDER BY version')]
        if versions not in (list(range(1,17)), list(range(1,18))):
            return False
        try:
            admitted_reference(store, _schema(db), version=versions[-1])
        except OSError:
            if versions[-1] == 17:
                raise  # Unsupported current layouts must not silently initialize.
            return False
        return True


def check_candidate_profiles(i, target, *, allow_additions=False):
    """Bind absent candidate profiles before holding admissions; refuse drift.

    Only the recognized schema-17 local route can admit additions. The child
    rechecks this exact delta under the one-use writer grant; this read grants
    no initialization authority and never substitutes for current-row checks.
    """
    catalog = i.candidate_provider_profile_catalog(target)
    with closing(sqlite3.connect((i.DEFAULT_DATA_ROOT/'lattice.sqlite3').as_uri()+'?mode=ro', uri=True)) as db:
        db.row_factory = sqlite3.Row
        versions = [r[0] for r in db.execute('SELECT version FROM schema_migrations ORDER BY version')]
        additions = {}
        for key, expected in catalog.items():
            actual = db.execute('SELECT * FROM provider_profiles WHERE profile_id=?', (key,)).fetchone()
            if actual is None and allow_additions and versions == list(range(1,18)):
                additions[key] = expected
            elif actual is None or any(actual[name] != value for name, value in expected.items()):
                raise OSError('restricted publication candidate profile not admitted or differs: '+key)
        return additions


def _candidate(i, home, kind, name):
    directory = home/(kind+'-candidates')/uuid.uuid4().hex
    directory.mkdir(parents=True, mode=0o700)
    i.sync_directory(directory.parent)
    i.sync_directory(home)
    return directory/name


def _publish_image(i, candidate, published, digest):
    """Publish synchronized exact bytes without replacing any existing member.

    The hard link is an atomic no-clobber publication on this same filesystem.
    Retaining its candidate name also preserves completed-copy evidence.
    """
    if i.exact_sha256(candidate) != digest:
        raise i.MaintenanceRecoveryRefused('local image candidate binding differs')
    with candidate.open('rb') as stream:
        i.sync_file(stream.fileno())
    i.sync_directory(candidate.parent)
    try:
        os.link(candidate, published)
    except FileExistsError:
        if published.is_symlink() or i.exact_sha256(published) != digest:
            raise i.MaintenanceRecoveryRefused('local image publication binding differs')
    i.sync_directory(published.parent)


def _retain_unsealed(i, home, path, kind):
    # Older installers could die before writing a completion record. Preserve
    # that uncommitted member, never treating its mere pathname as completion.
    retained = _candidate(i, home, kind, path.name)
    for suffix in ('', '-journal', '-wal', '-shm'):
        member = Path(str(path)+suffix)
        if member.exists() or member.is_symlink():
            os.rename(member, Path(str(retained)+suffix))
            i.sync_directory(retained.parent)
            i.sync_directory(home)


def _no_pending_journal(source):
    if os.path.lexists(str(source) + '-journal'):
        return False
    try:
        wal = Path(str(source) + '-wal').lstat()
    except FileNotFoundError:
        return True
    return stat.S_ISREG(wal.st_mode) and wal.st_size == 0


def _clone_quiet_database(source, candidate):
    """Clone the opened database while the caller holds the SQLite writer fence."""
    from lattice.snapshot_capture import _identity, _try_clone_extent

    if sys.platform != 'darwin' or not _no_pending_journal(source):
        return False
    fd = os.open(source, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, 'rb'):
        before = os.fstat(fd)
        identity = _identity(before)
        if not stat.S_ISREG(before.st_mode) or identity != _identity(source.lstat()):
            raise OSError('local rollback clone source changed before capture')
        if not _try_clone_extent(fd, candidate):
            return False
        cloned = candidate.lstat()
        if not stat.S_ISREG(cloned.st_mode) or os.path.samestat(before, cloned):
            raise OSError('local rollback clone requires an independent file')
        if (identity != _identity(os.fstat(fd)) or identity != _identity(source.lstat())
                or not _no_pending_journal(source)):
            raise OSError('local rollback clone source changed during capture')
    return True


def capture(i, home, target, *, writer_guarded=False):
    """Allow a raw clone only within native quiescence's held writer fence."""
    home.mkdir(parents=True, exist_ok=True, mode=0o700)
    manifest = home/'snapshot.json'
    if manifest.exists():
        value = verify(i, home)
        if value['candidate_manifest_sha256'] != i.exact_sha256(target/'runtime.json'):
            raise i.MaintenanceRecoveryRefused('local rollback candidate differs')
        return value
    image = home/'lattice.sqlite3'
    ready = home/'capture-ready.json'
    if ready.exists():
        checkpoint = json.loads(ready.read_bytes())
        value = checkpoint['snapshot']
        if (value['candidate_manifest_sha256'] != i.exact_sha256(target/'runtime.json')
                or value['source'] != str(i.DEFAULT_DATA_ROOT.resolve())):
            raise i.MaintenanceRecoveryRefused('local rollback candidate differs')
        _publish_image(i, home/checkpoint['candidate'], image, value['image_sha256'])
        i.write_atomic(manifest, json.dumps(value, sort_keys=True).encode(), mode=0o600)
        status(i, home, 'local-image-complete', completed=['copy'], remaining=['migration','startup'])
        return value
    if any(Path(str(image)+suffix).exists() or Path(str(image)+suffix).is_symlink()
           for suffix in ('', '-journal', '-wal', '-shm')):
        _retain_unsealed(i, home, image, 'capture')
    candidate = _candidate(i, home, 'capture', 'lattice.sqlite3')
    status(i, home, 'copying-local-database', completed=[], remaining=['copy','migration','startup'])
    database = i.DEFAULT_DATA_ROOT/'lattice.sqlite3'
    with _bounded_reads():
        cloned = writer_guarded and _clone_quiet_database(database, candidate)
    last_progress = None
    integrity_started = integrity_reported = None
    integrity_callbacks = 0

    def report_integrity(now, phase, state):
        status(i, home, phase, active_candidate=str(candidate),
               capture_method='filesystem-clone' if cloned else 'sqlite-backup',
               sqlite_integrity={'state': state, 'progress_callbacks': integrity_callbacks,
                                 'elapsed_seconds': now - integrity_started,
                                 'candidate_bytes': candidate.stat().st_size})

    def observe_sql(now):
        nonlocal integrity_callbacks, integrity_reported
        if integrity_started is None:
            return
        integrity_callbacks += 1
        if now - integrity_reported >= INTEGRITY_REPORT_SECONDS:
            report_integrity(now, 'checking-local-image-integrity', 'running')
            integrity_reported = now

    with ExitStack() as stack:
        source = None if cloned else stack.enter_context(closing(sqlite3.connect(database.as_uri()+'?mode=ro', uri=True)))
        destination = stack.enter_context(closing(sqlite3.connect(candidate)))
        readers = (destination,) if cloned else (source, destination)
        check = stack.enter_context(_bounded_reads(*readers, observe_sql=observe_sql))
        def progress(code, remaining, total):
            nonlocal last_progress
            check()
            now = time.monotonic()
            # Observational progress is not a reusable copy checkpoint. Keep
            # first/final and one-second updates; never fsync every 1 MiB.
            if last_progress is None or remaining == 0 or now-last_progress >= 1:
                status(i, home, 'copying-local-database', active_candidate=str(candidate), pages_complete=total-remaining, pages_total=total)
                last_progress = now
        if source is not None:
            source.backup(destination, pages=256, progress=progress)
        if destination.execute('PRAGMA journal_mode=DELETE').fetchone()[0] != 'delete':
            raise OSError('local rollback image did not seal standalone')
        integrity_started = integrity_reported = time.monotonic()
        report_integrity(integrity_started, 'checking-local-image-integrity', 'running')
        if destination.execute('PRAGMA integrity_check').fetchone()[0] != 'ok':
            raise OSError('local rollback image integrity failure')
        report_integrity(time.monotonic(), 'sealing-local-image', 'checked')
    candidate.chmod(0o600)
    with candidate.open('rb') as stream:
        i.sync_file(stream.fileno())
    i.sync_directory(candidate.parent)
    digest = i.exact_sha256(candidate)
    with closing(sqlite3.connect(candidate.as_uri()+'?mode=ro&immutable=1', uri=True)) as db:
        versions = [r[0] for r in db.execute('SELECT version FROM schema_migrations ORDER BY version')]
        if versions not in (list(range(1,17)), list(range(1,18))):
            raise i.MaintenanceRecoveryRefused('local rollback image migration history differs')
    value = dict(contract_version=CONTRACT, schema_version=versions[-1], source=str(i.DEFAULT_DATA_ROOT.resolve()),
        image_sha256=digest, candidate_manifest_sha256=i.exact_sha256(target/'runtime.json'),
        generated_object=dict(contract_version=1, role='canonical', kind='local-upgrade-rollback',
            schema=dict(name='local-upgrade-rollback',version=1), artifact_id='artifact:'+str(uuid.uuid4()),
            generated_at=time.strftime('%Y%m%dT%H%M%S'), producer=dict(name='lattice-installer',version='0.3.1'),
            subject=str(i.DEFAULT_DATA_ROOT.resolve()), sources=[dict(ref=str(image),revision=None,sha256=digest),
                dict(ref=str(target/'runtime.json'),revision=None,sha256=i.exact_sha256(target/'runtime.json'))]))
    i.write_atomic(ready, json.dumps(dict(candidate=str(candidate.relative_to(home)), snapshot=value), sort_keys=True).encode(), mode=0o600)
    _publish_image(i, candidate, image, digest)
    i.write_atomic(manifest,json.dumps(value,sort_keys=True).encode(),mode=0o600)
    i.sync_directory(home)
    status(i,home,'local-image-complete',completed=['copy'],remaining=['migration','startup'])
    return value


def _stage_restore(i, home, staged, digest):
    ready = home/'restore-ready.json'
    if ready.exists():
        checkpoint = json.loads(ready.read_bytes())
        if checkpoint['image_sha256'] != digest:
            raise i.MaintenanceRecoveryRefused('local restore candidate differs')
        if os.path.samefile(home/'lattice.sqlite3',home/checkpoint['candidate']):
            raise i.MaintenanceRecoveryRefused('local restore must have an independent inode')
        _publish_image(i, home/checkpoint['candidate'], staged, digest)
        return
    if staged.exists() or staged.is_symlink():
        if not staged.is_symlink() and i.exact_sha256(staged) == digest:
            if os.path.samefile(home/'lattice.sqlite3',staged):
                raise i.MaintenanceRecoveryRefused('local restore must have an independent inode')
            # Exact completed staging from the previous installer is reusable.
            with staged.open('rb') as stream:
                i.sync_file(stream.fileno())
            i.sync_directory(home)
            return
        _retain_unsealed(i, home, staged, 'restore')
    candidate = _candidate(i, home, 'restore', 'restore.sqlite3')
    status(i, home, 'staging-local-restore', active_candidate=str(candidate), completed=['copy'], remaining=['restore','prior-startup'])
    from lattice.snapshot_capture import copy_extent, _identity
    from lattice.snapshot_index import check_resources
    source = home/'lattice.sqlite3'
    copy_extent(source, candidate, _identity(source.stat()), check_resources,
        expected_sha=digest, require_clone=getattr(i, '_local_restore_clone_required', False))
    if os.path.samefile(source, candidate):
        raise i.MaintenanceRecoveryRefused('local restore must have an independent inode')
    candidate.chmod(0o600)
    if i.exact_sha256(candidate) != digest:
        raise i.MaintenanceRecoveryRefused('local restore staging differs')
    with candidate.open('rb') as stream:
        i.sync_file(stream.fileno())
    i.sync_directory(candidate.parent)
    i.write_atomic(ready, json.dumps(dict(candidate=str(candidate.relative_to(home)), image_sha256=digest), sort_keys=True).encode(), mode=0o600)
    _publish_image(i, candidate, staged, digest)


def verify(i, home):
    value = json.loads((home/'snapshot.json').read_bytes())
    if (value.get('contract_version') != CONTRACT or value.get('source') != str(i.DEFAULT_DATA_ROOT.resolve())
            or value.get('schema_version') not in (16, 17) or i.exact_sha256(home/'lattice.sqlite3') != value.get('image_sha256')):
        raise i.MaintenanceRecoveryRefused('local rollback image binding differs')
    return value


def compare(i, home, *, migrated, profile_additions=None):
    """Independent exact old-row oracle; no external file tree or history counts."""
    from lattice import LatticeConfig, LatticeStore
    from lattice.restricted_upgrade import _schema, admitted_reference, transition_reference
    value = verify(i, home)
    version = value['schema_version']
    same_schema = version == 17
    access = object.__new__(LatticeStore)
    access.config = LatticeConfig(data_root=i.DEFAULT_DATA_ROOT, axisvi_root=None)
    with closing(sqlite3.connect((home/'lattice.sqlite3').as_uri()+'?mode=ro&immutable=1',uri=True)) as old, access._connect(set_journal_mode=False) as new, _bounded_reads(old, new) as check:
        old.row_factory = sqlite3.Row
        new.execute('BEGIN')
        predecessor = admitted_reference(access, _schema(old), version=version)
        if [r[0] for r in old.execute('SELECT version FROM schema_migrations ORDER BY version')] != list(range(1, version+1)):
            raise i.RollbackSnapshotStale('local rollback image migration history differs')
        expected = transition_reference(access, predecessor)[0] if migrated and not same_schema else predecessor
        if _schema(new) != expected:
            raise i.RollbackSnapshotStale('restricted outcome schema differs')
        if same_schema and list(old.execute('SELECT type,name,tbl_name,sql FROM sqlite_schema ORDER BY name')) != list(new.execute('SELECT type,name,tbl_name,sql FROM sqlite_schema ORDER BY name')):
            # Compare original declarations, not their supported-admission tokens.
            raise i.RollbackSnapshotStale('restricted publication changed stored declarations')
        additions = profile_additions or {}
        if additions and (not migrated or not same_schema):
            raise i.RollbackSnapshotStale('profile additions require migrated schema 17')
        # The producer is not the oracle: demand every exact new row, no old
        # identity reuse and no qualification transfer, then compare all originals.
        for key, expected_profile in additions.items():
            if old.execute('SELECT 1 FROM provider_profiles WHERE profile_id=?', (key,)).fetchone():
                raise i.RollbackSnapshotStale('profile addition reuses an original identity')
            row = new.execute('SELECT * FROM provider_profiles WHERE profile_id=?', (key,)).fetchone()
            if row is None:
                raise i.RollbackSnapshotStale('profile addition missing: '+key)
            profile = dict(row)
            created = profile.pop('created_at', None)
            if (profile != expected_profile or not isinstance(created, str)
                    or re.fullmatch(r'[0-9]{8}T[0-9]{6}', created) is None):
                raise i.RollbackSnapshotStale('profile addition differs: '+key)
        if additions:
            head = old.execute('SELECT coalesce(max(seq),0) FROM ledger_changes').fetchone()[0]
            seen = set()
            for row in new.execute('SELECT * FROM ledger_changes WHERE seq>? ORDER BY seq', (head,)):
                key = json.loads(row['primary_key_json'])
                profile_id = key.get('profile_id') if isinstance(key, dict) else None
                if (row['table_name'] != 'provider_profiles' or row['operation'] != 'insert'
                        or key != {'profile_id': profile_id} or profile_id not in additions
                        or profile_id in seen):
                    raise i.RollbackSnapshotStale('profile addition unexpected change ledger entry')
                actual_profile = dict(new.execute('SELECT * FROM provider_profiles WHERE profile_id=?', (profile_id,)).fetchone())
                if json.loads(row['row_json']) != actual_profile:
                    raise i.RollbackSnapshotStale('profile addition change ledger image differs')
                seen.add(profile_id)
            if seen != set(additions):
                raise i.RollbackSnapshotStale('profile addition change ledger coverage differs')
        examined=0
        for (table,) in old.execute("SELECT name FROM sqlite_schema WHERE type='table' AND name!='sqlite_sequence'"):
            check()
            status(i,home,'checking-current-rows', table=table, tables_complete=examined)
            examined+=1
            info = list(old.execute('PRAGMA table_info("'+table+'")'))
            columns = [r[1] for r in info]
            primary = [r[1] for r in sorted(info, key=lambda r: r[5]) if r[5]]
            order = ','.join('"'+c+'"' for c in primary)
            # Exact suffix sizes include only the normal open receipt and the
            # specifically checked profile-insert ledger/integrity entries.
            growth = {'events': 1, 'append_integrity': 1+len(additions)}
            if not same_schema:
                growth['schema_migrations'] = 1
            if additions:
                growth['ledger_changes'] = len(additions)
            original_head = None
            if migrated and table in growth:
                head = old.execute('SELECT coalesce(max("'+columns[0]+'"),0) FROM "'+table+'"').fetchone()[0]
                original_head = (columns[0], head)
                if new.execute('SELECT count(*) FROM "'+table+'" WHERE "'+columns[0]+'">?',(head,)).fetchone()[0] != growth[table]:
                    raise i.RollbackSnapshotStale('restricted outcome unexpected additions: '+table)
            if not _rows_equal(old, new, table, order, check, head=original_head,
                               excluded=additions if table == 'provider_profiles' else ()):
                raise i.RollbackSnapshotStale('restricted outcome changed original rows: '+table)
        if migrated:
            if [r[0] for r in new.execute('SELECT version FROM schema_migrations ORDER BY version')] != list(range(1,18)):
                raise i.RollbackSnapshotStale('restricted outcome missing migration')
            if same_schema:
                head = old.execute('SELECT coalesce(max(seq),0) FROM events').fetchone()[0]
                event = new.execute('SELECT * FROM events WHERE seq>?', (head,)).fetchone()
                if (event is None or event['project_id'] is not None
                        or (event['event_type'],event['subject_type'],event['subject_id']) !=
                           ('store.open-contract','store-schema','ordinary-open')
                        or json.loads(event['payload_json']) != dict(schema_version=17,
                            code_sha256=access._open_code_digest(), schema_sha256=access._schema_digest(new))):
                    raise i.RollbackSnapshotStale('restricted publication unexpected open event')
        sequences = dict(old.execute('SELECT name,seq FROM sqlite_sequence'))
        if migrated:
            for table, count in {'events': 1, 'append_integrity': 1+len(additions),
                                 **({'ledger_changes': len(additions)} if additions else {})}.items():
                sequences[table] = sequences.get(table, 0)+count
        if dict(new.execute('SELECT name,seq FROM sqlite_sequence')) != sequences:
            raise i.RollbackSnapshotStale('restricted outcome sequence state differs')
        status(i, home, 'checking-append-integrity', tables_complete=examined)
        check()
        access._verify_integrity_chain(new)
        status(i, home, 'checking-ledger-current-views')
        check()
        access._verify_current_views_against_change_ledger(new)
        status(i, home, 'checking-foreign-keys')
        check()
        if new.execute('PRAGMA foreign_key_check').fetchone() is not None:
            raise i.RollbackSnapshotStale('restricted outcome foreign keys differ')
        status(i, home, 'comparison-complete', migrated=migrated)


def restore(i, home):
    """Resumable exact-image replacement, under stopped jobs and writer exclusion.

    Archive each original sidecar independently. Persist destinations before any
    move so a replacement operator never overwrites the earlier failed state.
    """
    value = verify(i,home)
    intent = home/'restore.json'
    if intent.exists():
        state = json.loads(intent.read_bytes())
    else:
        archive = i.DEFAULT_DATA_ROOT/'acceptance'/'failed-upgrades'/uuid.uuid4().hex
        archive.mkdir(parents=True,mode=0o700)
        state = dict(archive=str(archive), phase='staging', moved=[], image_sha256=value['image_sha256'])
        i.write_atomic(intent,json.dumps(state).encode(),mode=0o600)
    if state['image_sha256'] != value['image_sha256']:
        raise i.MaintenanceRecoveryRefused('local restore intent differs')
    archive = Path(state['archive'])
    staged = home/'restore.sqlite3'
    database = i.DEFAULT_DATA_ROOT/'lattice.sqlite3'
    if state['phase'] == 'complete':
        return
    # Replacement can commit just before parent death and intent update.
    installed = (archive/'lattice.sqlite3').exists() and database.exists() and i.exact_sha256(database)==value['image_sha256'] and not (i.DEFAULT_DATA_ROOT/'lattice.sqlite3-wal').exists()
    if not installed:
        _stage_restore(i, home, staged, value['image_sha256'])
        if i.exact_sha256(staged)!=value['image_sha256']:
            raise i.MaintenanceRecoveryRefused('local restore staging differs')
        for name in ('lattice.sqlite3-wal','lattice.sqlite3-shm','lattice.sqlite3'):
            path = i.DEFAULT_DATA_ROOT/name
            if path.is_symlink():
                raise i.MaintenanceRecoveryRefused('local restore source is a symlink')
            if path.exists():
                if (archive/name).exists():
                    raise i.MaintenanceRecoveryRefused('local restore archive already exists with active source')
                os.replace(path,archive/name)
                i.sync_directory(archive)
                i.sync_directory(i.DEFAULT_DATA_ROOT)
            state['moved'].append(name)
            i.write_atomic(intent,json.dumps(state).encode(),mode=0o600)
        os.replace(staged,database)
        i.sync_directory(i.DEFAULT_DATA_ROOT)
        i.sync_directory(home)
    if i.exact_sha256(database)!=value['image_sha256']:
        raise i.MaintenanceRecoveryRefused('local rollback did not restore exact image')
    state['phase']='complete'
    i.write_atomic(intent,json.dumps(state).encode(),mode=0o600)
    status(i,home,'database-restored',completed=['copy','restore'],remaining=['prior-startup'])


class Permit:
    """Reuse existing one-use live parent/child protocol without file-tree capture."""
    def __new__(cls, i, target, home, identity, inputs, limits, *, profile_additions=None):
        class RestrictedPermit(i.PublicationPermit):
            def authorize(self, request, **kwargs):
                result = super().authorize(request, **kwargs)
                # Persist only after currentness validation under child's writer
                # reservation, before sending authority. No record => no DDL grant.
                i.write_atomic(self.home/'authorized.json', json.dumps(dict(request=request)).encode(), mode=0o600)
                return result
            def run(self, writer_descriptor):
                status(i, self.home, 'canonical-migration-active', completed=['copy'], remaining=['migration','startup'])
                if profile_additions:
                    return self._run(writer_descriptor, restricted=True, profile_additions=profile_additions)
                return self._run(writer_descriptor, restricted=True)
            def verify_outcome(self):
                self.verify_lease()
                self.inputs.verify()
                compare(i,self.home,migrated=True,profile_additions=profile_additions)
                status(i,self.home,'migration-verified',completed=['copy','migration'],remaining=['startup'])
        obj=object.__new__(RestrictedPermit)
        obj.target,obj.snapshot,obj.home=target,home,home
        obj.identity,obj.inputs,obj.limits=identity,inputs,limits
        obj.source_schema=verify(i, home)['schema_version']
        obj.source_root_identity=(i.DEFAULT_DATA_ROOT.stat().st_dev,i.DEFAULT_DATA_ROOT.stat().st_ino)
        obj.module=Path(json.loads((target/'runtime.json').read_bytes())['module_locations']['lattice']).resolve().parent/'store.py'
        obj.snapshot_digest=i.exact_sha256(home/'snapshot.json')
        obj.lease=None;obj.lease_identity=None;obj.used=False
        return obj
