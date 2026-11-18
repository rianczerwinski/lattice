"""Private input and routing boundary; no production entry point or native launcher.

The SQLite copy follows snapshot_capture.Capture.seal's WAL read transaction.
The operator must still compose this boundary with the supervised lifecycle.
"""
from contextlib import closing
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import sqlite3
import stat
import time
import uuid

ROOT = Path(__file__).resolve().parent
FLOOR = 10 * 1024**3


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def digest(path, check=lambda: None):
    h = hashlib.sha256()
    with Path(path).open('rb') as stream:
        before = os.fstat(stream.fileno())
        for block in iter(lambda: stream.read(1024*1024), b''):
            check()
            h.update(block)
        require(token(before) == token(os.fstat(stream.fileno())), 'hash input changed')
    require(token(before) == token(Path(path).stat()), 'hash path changed')
    return h.hexdigest()


def token(info):
    return [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns]


def plain(path):
    path = Path(os.path.abspath(path))
    require(not any(p.is_symlink() for p in (path, *path.parents)), 'redirected path: '+str(path))
    return path


def private(path, home):
    path, home = plain(path), plain(home)
    require(home != ROOT and ROOT in home.parents, 'run home outside rehearsal21 or packet root')
    require(path == home or home in path.parents, 'path outside private run home')
    return path


def save_new(path, value):
    """Retain completion/intents without replacing an earlier generation."""
    with Path(path).open('x') as stream:
        json.dump(value, stream, sort_keys=True, indent=2)
        stream.write('\n')
        stream.flush()
        os.fsync(stream.fileno())
    sync_directory(Path(path).parent)


def sync_directory(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def image_identity(root, db):
    root = plain(root)
    return dict(root=str(root), root_token=token(root.stat())[:2],
                database_token=token((root/'lattice.sqlite3').stat())[:2],
                schema_origin=db.execute('SELECT applied_at FROM schema_migrations ORDER BY version LIMIT 1').fetchone()[0])


def reject_runnable(db, idle_image):
    """Use existing idle proof, then cover queues intentionally absent from blockers.

    The sealed database is tested, not a pre-copy observation of live state.
    No row is changed. Missing tables/columns fail rather than mean empty.
    """
    observed = idle_image(db)
    queries = {
        'queued_conversations': "SELECT count(*) FROM conversation_rounds WHERE state='queued'",
        'unattempted_batch_members': "SELECT count(*) FROM invocation_batch_members m JOIN invocations i USING(invocation_id) WHERE i.state='sealed' AND NOT EXISTS (SELECT 1 FROM attempts a WHERE a.invocation_id=m.invocation_id)",
    }
    queues = {name: db.execute(sql).fetchone()[0] for name, sql in queries.items()}
    require(not any(queues.values()), 'captured runnable queues: '+str(queues))
    return dict(idle=observed, queues=queues)


def capture_input(source, image, *, home, limits, idle_image, event, check=lambda: None):
    """Read-only WAL-pinned Backup API copy. No hold, writer lease or live scan.

    limits is the existing CaptureLimits instance. Refusals retain partial bytes
    and their exclusive intent. A pending intent cannot automatically retry.
    """
    source = plain(source)
    image = private(image, home)
    require(image.name == 'lattice.sqlite3', 'input image must have canonical database name')
    require(not image.exists(), 'input path already exists')
    source_db = plain(source/'lattice.sqlite3')
    require(stat.S_ISREG(source_db.stat().st_mode), 'source database not regular')
    require(limits.min_free_bytes >= FLOOR, 'capture cannot reduce operating floor')
    image.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    intent = image.parent/'capture-intent.json'
    save_new(intent, dict(source=str(source), image=str(image), limits=vars(limits),
                          source_freshness='current only at pinned read boundary',
                          started_at=time.strftime('%Y%m%dT%H%M%S')))
    started = time.monotonic()
    previous = None
    restarts = 0
    last_report = -math.inf
    complete = False

    def pressure():
        check()
        require(time.monotonic()-started <= limits.deadline_seconds, 'capture deadline')
        wal = Path(str(source_db)+'-wal')
        require(not wal.is_symlink(), 'redirected WAL')
        require(not wal.exists() or wal.stat().st_size <= limits.max_wal_bytes, 'source WAL pressure')
        require(not image.exists() or image.stat().st_size <= limits.max_staging_bytes, 'capture staging budget')
        require(shutil.disk_usage(image.parent).free >= limits.min_free_bytes, 'capture free floor')

    def progress(code, remaining, total):
        nonlocal previous, restarts, last_report, complete
        if previous is not None and remaining > previous:
            restarts += 1
        previous = remaining
        require(restarts <= limits.max_restarts, 'capture restart budget')
        pressure()
        complete |= code == sqlite3.SQLITE_DONE
        now = time.monotonic()
        if now-last_report >= 1 or code == sqlite3.SQLITE_DONE:
            event('input-copy', remaining_pages=remaining, total_pages=total, restarts=restarts)
            last_report = now

    event('input-capture-start')
    try:
        with closing(sqlite3.connect(source_db.as_uri()+'?mode=ro', uri=True,
                                     timeout=limits.busy_seconds)) as old:
            before = image_identity(source, old)
            old.execute('PRAGMA cache_size=-2048')
            old.execute('PRAGMA mmap_size=0')
            boundary = time.time()
            old.execute('BEGIN')
            old.execute('SELECT rootpage FROM sqlite_schema LIMIT 1').fetchone()
            # Unlike the generic capture, this route promises no bulk read lock
            # on a rollback-journal live database; refuse that input explicitly.
            require(old.execute('PRAGMA journal_mode').fetchone()[0].lower() == 'wal',
                    'current read-only capture requires WAL snapshot pinning')
            pressure()
            with closing(sqlite3.connect(image)) as new:
                os.chmod(image, 0o600)
                new.execute('PRAGMA cache_size=-2048')
                new.execute('PRAGMA mmap_size=0')
                new.execute('PRAGMA temp_store=FILE')
                old.backup(new, pages=limits.pages, progress=progress, sleep=limits.busy_seconds)
                require(complete, 'Backup API did not complete')
                new.commit()
                require(new.execute('PRAGMA journal_mode=DELETE').fetchone()[0] == 'delete', 'input not standalone')
                new.row_factory = sqlite3.Row
                new.execute('BEGIN')
                require([tuple(r) for r in new.execute('PRAGMA integrity_check')] == [('ok',)], 'input integrity')
                require(new.execute('PRAGMA foreign_key_check').fetchone() is None, 'input foreign keys')
                idle = reject_runnable(new, idle_image)
                require(image_identity(source, old) == before, 'source identity replaced')
        pressure()
        with image.open('rb') as stream:
            os.fsync(stream.fileno())
        result = dict(complete=True, source=before, image=str(image), image_token=token(image.stat()),
                      image_sha256=digest(image, pressure), idle=idle, snapshot_epoch=boundary,
                      elapsed_seconds=time.monotonic()-started, intent_sha256=digest(intent),
                      publication_authority=False)
        save_new(image.parent/'capture-complete.json', result)
        event('input-capture-complete', receipt=str(image.parent/'capture-complete.json'))
        return result
    except BaseException as error:
        event('input-capture-refused', error_type=type(error).__name__, error=str(error))
        raise


def allocation_table(*, input_bytes, working_ceiling, evidence_bytes, spool_bytes,
                     wal_bytes, log_bytes):
    """Conservative retained peak for TWO independent lifecycle arms.

    One arm releases the candidate; one injects failure before release and
    recovers the prior. They cannot share mutable images or migration permits.
    Bounds are operator/source inputs, never inferred from free disk.
    """
    values = (input_bytes, working_ceiling, evidence_bytes, spool_bytes, wal_bytes, log_bytes)
    require(all(type(x) is int and x >= 0 for x in values) and input_bytes > 0
            and working_ceiling >= input_bytes and spool_bytes > 0 and log_bytes > 0,
            'positive source-derived allocation inputs required')
    rows = [dict(kind='sealed-input', count=1, bytes_each=input_bytes),
            dict(kind='working-or-retained-failed', count=2, bytes_each=working_ceiling),
            dict(kind='rollback-capture-distinct-inodes', count=2, bytes_each=working_ceiling),
            # Restored working files replace the originals which are retained;
            # staging becomes that working file. Charge once, not both names.
            dict(kind='recovery-staging-becomes-restored-working', count=1, bytes_each=working_ceiling),
            dict(kind='private-startup-evidence', count=2, bytes_each=evidence_bytes),
            dict(kind='concurrent-parent-and-native-spill', count=1, bytes_each=spool_bytes),
            dict(kind='wal-shm-journal-aggregate', count=1, bytes_each=wal_bytes),
            dict(kind='retained-attempts-logs-status', count=1, bytes_each=log_bytes)]
    return dict(rows=rows, planned_bytes=sum(r['count']*r['bytes_each'] for r in rows),
                free_floor_bytes=FLOOR,
                admission='planned_bytes + competing live reservations + unchanged 10GiB floor',
                policy='sampled owned allocation; not a hard disk or total RSS quota')


def migration_once(home, binding, action, verify):
    """Checkpoint one existing native Permit dispatch, never redispatch uncertainty.

    verify independently checks native outcome before completion is reusable.
    Caller retains writer/snapshot ownership; this wrapper grants neither.
    """
    home = Path(home)
    done, intent = home/'transition-complete.json', home/'transition-intent.json'
    if done.exists():
        result = json.loads(done.read_bytes())
        require(result['binding'] == binding, 'transition binding changed')
        require(digest(intent) == result['intent_sha256'], 'transition intent changed')
        verify()
        return result
    save_new(intent, dict(binding=binding, started_at=time.strftime('%Y%m%dT%H%M%S')))
    action()
    verify()
    result = dict(binding=binding, complete=True, intent_sha256=digest(intent))
    save_new(done, result)
    return result


class Endpoint:
    """An already-owned loopback listener, never an Outport lookup."""
    def __init__(self, listener, home, data_root):
        import socket
        host, port = listener.getsockname()[:2]
        require(listener.family == socket.AF_INET and host == '127.0.0.1' and port > 0,
                'private bound IPv4 loopback listener required')
        self.listener, self.port = listener, port
        self.home, self.data_root = plain(home), private(data_root, home)
        self.url = 'http://127.0.0.1:'+str(port)

    def check_health(self, value, target, version, *, held):
        require(value.get('runtime_id') == target.name and value.get('version') == version
                and value.get('port') == self.port
                and value.get('data_root') == str(self.data_root)
                and not value.get('startup_recovery_failures'), 'private endpoint identity/readiness differs')
        recovery = value.get('startup_recovery', {})
        require(not recovery.get('error'), 'private startup recovery failed')
        if held:
            require(recovery.get('state') == 'held' and value.get('maintenance_held') is True,
                    'candidate endpoint not held before release')
        else:
            require(recovery.get('state') == 'ready' and value.get('conversation_ready') is True
                    and value.get('durable_run_ready') is True
                    and value.get('maintenance_held') is False, 'private full readiness absent')
        return value


def verify_evidence(root, inventory, *, check=lambda: None):
    """Exact supplied startup members; never copies a home or operator token."""
    root = plain(root)
    allowed = {'blobs', 'model-runs', 'durable-runs', 'acceptance'}
    for relative, expected in inventory.items():
        parts = Path(relative).parts
        require(parts and parts[0] in allowed and '..' not in parts and not Path(relative).is_absolute(),
                'startup evidence path outside declared roots')
        path = plain(root/relative)
        require(stat.S_ISREG(path.stat().st_mode) and path.stat().st_size == expected['bytes']
                and digest(path, check) == expected['sha256'], 'required startup evidence missing or changed: '+relative)
    return dict(files=len(inventory), bytes=sum(v['bytes'] for v in inventory.values()))
