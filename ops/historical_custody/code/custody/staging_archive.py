"""Lossless, verified local Restic encoding of failed custody stages.

Unique historical bytes stay recoverable locally. This does not claim remote
coverage or remove recovery quarantine. The custody process lock excludes live
upload owners; each source has a resumable record outside its original path.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import resource
import shutil
import sqlite3
import stat
import time
from pathlib import Path
from contextlib import closing

import custody as job
import snapshot_evidence as evidence


def checkpoint_inventory(source: Path, database: Path, *, on_progress=None) -> dict:
    database.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with closing(sqlite3.connect(database)) as connection:
        connection.execute('PRAGMA synchronous=FULL')
        connection.execute('CREATE TABLE IF NOT EXISTS input(path PRIMARY KEY, kind, size, mtime_ns, inode, proof TEXT)')
        seen, total, last = set(), 0, 0.0
        for directory, dirs, files in os.walk(source, followlinks=False, onerror=lambda e: (_ for _ in ()).throw(e)):
            for name in sorted([*dirs, *files]):
                path = Path(directory) / name
                relative = path.relative_to(source).as_posix()
                info = path.lstat()
                kind = 'file' if stat.S_ISREG(info.st_mode) else 'directory' if stat.S_ISDIR(info.st_mode) else 'symlink' if stat.S_ISLNK(info.st_mode) else None
                if kind is None:
                    raise ValueError(f'unsupported stage entry: {path}')
                previous = connection.execute('SELECT kind,size,mtime_ns,inode,proof FROM input WHERE path=?', (relative,)).fetchone()
                token = (kind, info.st_size, info.st_mtime_ns, info.st_ino)
                if previous:
                    if tuple(previous[:4]) != token:
                        raise ValueError(f'frozen stage changed since checkpoint: {path}')
                    proof = json.loads(previous[4])
                else:
                    proof = {'kind': kind}
                    if kind == 'file':
                        proof.update(bytes=info.st_size, sha256=evidence.sha256(path))
                    elif kind == 'symlink':
                        proof['target'] = os.readlink(path)
                    after = path.lstat()
                    if (after.st_size, after.st_mtime_ns, after.st_ino) != token[1:]:
                        raise ValueError(f'stage changed while hashing: {path}')
                    connection.execute('INSERT INTO input VALUES(?,?,?,?,?,?)', (relative, *token, json.dumps(proof, sort_keys=True)))
                    connection.commit()  # Each finished file is a recovery boundary.
                seen.add(relative)
                total += proof.get('bytes', 0)
                if on_progress and time.monotonic() - last >= 30:
                    on_progress({'phase': 'inventory', 'files': len(seen), 'bytes': total})
                    last = time.monotonic()
        recorded = {row[0] for row in connection.execute('SELECT path FROM input')}
        if seen != recorded:
            raise ValueError('frozen stage lost checkpointed entries')
        return {row[0]: json.loads(row[1]) for row in connection.execute('SELECT path,proof FROM input ORDER BY path')}


def verify_exact(source: Path, entries: dict) -> None:
    if source.is_symlink() or not source.is_dir() or evidence.inventory(source) != entries:
        raise ValueError('stage file set, hashes, or symlinks differ from retained inventory')


def archive_stage(restic: str, source: Path, repository: Path, records: Path) -> dict:
    if source.is_symlink() or source.parent.resolve() != job.STAGING_DIR.resolve():
        raise ValueError("only an exact unredirected custody staging child may be archived")
    planned = 2 * job.capacity.measure(source)["logicalBytes"] if source.exists() else 0
    try:
        with job.capacity.reservation(records, planned, owner=f"custody-stage:{source.name}") as fd:
            previous = job._DISK_FDS
            job._DISK_FDS = (*previous, fd)
            try:
                return _archive_stage(restic, source, repository, records)
            finally:
                job._DISK_FDS = previous
    except job.capacity.InsufficientSpace as error:
        path = records / source.name / "status.json"
        status = json.loads(path.read_text()) if path.exists() else {"source": str(source), "repository": str(repository), "started": time.time(), "producerSha256": evidence.sha256(Path(__file__)), "completed": []}
        status.update(reason=str(error), deferred=True)
        if status.get("phase") != "retiring":
            status["phase"] = "deferred-space"
        evidence.atomic_json(path, status)
        return status


def _archive_stage(restic: str, source: Path, repository: Path, records: Path) -> dict:
    if source.is_symlink() or source.parent.resolve() != job.STAGING_DIR.resolve():
        raise ValueError('only an exact unredirected custody staging child may be archived')
    root = records / source.name
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    status_path = root / 'status.json'
    status = json.loads(status_path.read_text()) if status_path.exists() else {
        'source': str(source), 'repository': str(repository), 'started': time.time(),
        'producerSha256': evidence.sha256(Path(__file__)), 'completed': [],
    }
    if status['source'] != str(source) or status['repository'] != str(repository):
        raise ValueError('archive resume identity differs')
    if status['producerSha256'] != evidence.sha256(Path(__file__)):
        raise ValueError('archive code changed since admission')
    if status.get('phase') == 'complete':
        return status
    def progress(update):
        if update.get('phase') == 'complete':
            # Upload telemetry describes an earlier phase; a finished archive
            # must not display its stale partial-transfer percentage or ETA.
            for key in ('bytes_done', 'total_bytes', 'files_done', 'total_files', 'seconds_remaining', 'percent_done'):
                status.pop(key, None)
            update = {**update, 'percent_done': 1, 'seconds_remaining': 0}
        status.update(update, elapsedSeconds=time.time() - status['started'],
                      cpuSeconds=sum(resource.getrusage(resource.RUSAGE_SELF)[:2]),
                      memoryBytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                      freeBytes=shutil.disk_usage(root).free)
        evidence.atomic_json(status_path, status)
        print(json.dumps({'stage': source.name, **update}), flush=True)
    if status.get('phase') == 'retiring' or not source.exists():
        retirement = json.loads((root / 'retirement.json').read_text())
        inventory = json.loads((root / 'inventory.json').read_text())
        if (retirement['snapshot'] != status.get('snapshot') or retirement['source'] != str(source)
                or retirement['repository'] != str(repository)
                or retirement['inventorySha256'] != evidence.sha256(root / 'inventory.json')):
            raise ValueError('interrupted retirement evidence differs')
        target = root / 'restore'
        # Directory retirement can itself be interrupted. Re-materialize the
        # pinned local snapshot over this unit's partial disposable restore.
        result, _ = job.run_restic(restic, ['-r', str(repository), 'restore', status['snapshot'], '--target', str(target), '--verify'])
        if result['exit'] != 0:
            raise ValueError('interrupted retirement cannot restore its replacement')
        verify_exact(target / source.relative_to('/'), inventory['entries'])
        if source.exists():
            remainder = evidence.inventory(source)
            if any(inventory['entries'].get(name) != entry for name, entry in remainder.items()):
                raise ValueError('partially retired source contains changed or foreign entries')
            shutil.rmtree(source)
        shutil.rmtree(target)
        progress({'phase': 'complete', 'completed': sorted(set(status['completed']) | {'source-retired', 'restore-retired'})})
        return status
    progress({'phase': 'inventory'})
    entries = checkpoint_inventory(source, root / 'inventory.sqlite', on_progress=progress)
    total = sum(e.get('bytes', 0) for e in entries.values())
    need = 2 * total + 10 * 1024**3
    if shutil.disk_usage(root).free < need:
        progress({'phase': 'deferred-space', 'requiredBytes': need, 'sourceBytes': total})
        return status
    status['completed'] = sorted(set(status['completed']) | {'inventory'})
    evidence.atomic_json(root / 'inventory.json', {'schemaVersion': 1, 'source': str(source), 'entries': entries})
    if not status.get('snapshot'):
        progress({'phase': 'archiving', 'sourceBytes': total})
        unit_tag = 'custody-stage-unit:' + hashlib.sha256(json.dumps({'source': str(source), 'entries': entries}, sort_keys=True).encode()).hexdigest()
        result, output = job.run_restic(restic, ['-r', str(repository), 'snapshots', '--json', '--tag', unit_tag])
        if result['exit'] != 0:
            raise ValueError('local archive checkpoint lookup unavailable')
        snapshots = json.loads(output)
        if not isinstance(snapshots, list) or any(unit_tag not in row.get('tags', []) or str(source) not in row.get('paths', []) for row in snapshots):
            raise ValueError('local archive checkpoint identity differs')
        if snapshots:
            status['snapshot'] = max(snapshots, key=lambda row: (row['time'], row['id']))['id']
        else:
            result, output = job.run_restic_backup(restic, ['-r', str(repository), 'backup', str(source), '--tag', 'custody-failed-stage', '--tag', unit_tag, '--json'], on_progress=progress)
            result.update(job.summarize_backup(output))
            if result['exit'] != 0 or not result.get('snapshot'):
                progress({'phase': 'failed', 'error': result})
                return status
            status['snapshot'] = result['snapshot']
        status['completed'].append('archived')
        progress({'phase': 'archived'})
    target = root / 'restore'
    progress({'phase': 'restoring'})
    result, _ = job.run_restic(restic, ['-r', str(repository), 'restore', status['snapshot'], '--target', str(target), '--verify'])
    if result['exit'] != 0:
        progress({'phase': 'failed', 'error': result})
        return status
    restored = target / source.relative_to('/')
    progress({'phase': 'verifying-restored'})
    verify_exact(restored, entries)
    progress({'phase': 'verifying-source'})
    verify_exact(source, entries)
    # Publish recoverability before retiring either exact duplicate. If killed
    # here, a replacement operator repeats comparison rather than guessing.
    retirement = {'source': str(source), 'snapshot': status['snapshot'], 'repository': str(repository),
                  'inventorySha256': evidence.sha256(root / 'inventory.json'), 'bytes': total,
                  'freeBytesBefore': shutil.disk_usage(root).free,
                  'reason': 'independent local Restic restore matches every original entry; original source rechecked unchanged',
                  'restoreCommand': ['restic', '-r', str(repository), 'restore', status['snapshot'], '--target', '<new-directory>']}
    evidence.atomic_json(root / 'retirement.json', retirement)
    progress({'phase': 'retiring', 'completed': sorted(set(status['completed']) | {'restored-and-compared'})})
    shutil.rmtree(source)  # Exactly the proven original staging child.
    shutil.rmtree(target)  # Exactly this unit's verified disposable restore.
    retirement['freeBytesAfter'] = shutil.disk_usage(root).free
    evidence.atomic_json(root / 'retirement.json', retirement)
    progress({'phase': 'complete', 'completed': sorted(set(status['completed']) | {'source-retired', 'restore-retired'})})
    return status


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('stages', nargs='+', help='exact immediate stage directory names')
    args = parser.parse_args()
    job.configure_logging(None)
    restic = job.find_restic()
    if not restic:
        raise RuntimeError('Restic unavailable')
    repository = job.STATE_DIR / 'stage-history-restic'
    records = job.STATE_DIR / 'stage-history-records'
    # A local repository path explicitly overrides every inherited remote route.
    os.environ['RESTIC_REPOSITORY'] = str(repository)
    with job.exclusive_run():
        if not (repository / 'config').exists():
            result, _ = job.run_restic(restic, ['-r', str(repository), 'init'])
            if result['exit'] != 0:
                raise RuntimeError('local stage-history repository initialization failed')
        for name in args.stages:
            if Path(name).name != name or name in ('.', '..'):
                raise ValueError('an exact immediate stage name is required')
            source = job.STAGING_DIR / name
            record = records / name / 'status.json'
            if not source.exists() and record.exists() and json.loads(record.read_text()).get('phase') == 'complete':
                continue
            result = archive_stage(restic, source, repository, records)
            if result.get('phase') != 'complete':
                raise RuntimeError(f'stage remains {result.get("phase")}: {name}')


if __name__ == '__main__':
    main()
