"""Frozen custody inputs and exact restore comparison, independent of restic.

The manifest describes bytes, not a claim that an upload succeeded. A restore
must match every named entry before its SQLite or source-coverage claims count.
"""

from __future__ import annotations

import ctypes
import fnmatch
import hashlib
import json
import os
import sqlite3
import stat
import sys
import time
import uuid
from pathlib import Path


def sha256(path: Path, limit: int | None = None, *, on_bytes=None) -> str:
    digest = hashlib.sha256()
    remaining = limit
    with path.open('rb') as handle:
        while remaining is None or remaining > 0:
            block = handle.read(1024 * 1024 if remaining is None else min(1024 * 1024, remaining))
            if not block:
                break
            digest.update(block)
            if on_bytes is not None:
                on_bytes(len(block))
            if remaining is not None:
                remaining -= len(block)
    if remaining:
        raise ValueError(f'short source prefix: {path}')
    return digest.hexdigest()


# A scheduled run may outlive a working-tree edit. Bind loaded code, not the
# replacement file that happens to exist when the run finally publishes.
LOADED_SOURCE_SHA256 = sha256(Path(__file__))


def atomic_json(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temporary = path.with_name(f'.{path.name}.{uuid.uuid4().hex}.tmp')
    with temporary.open('x', encoding='utf-8') as handle:
        os.chmod(temporary, 0o600)
        json.dump(value, handle, sort_keys=True, indent=2)
        handle.write('\n')
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)
    descriptor = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def clone_file(source: Path, target: Path) -> None:
    """Darwin clonefile(2); unsupported storage fails without a full-copy fallback."""
    if sys.platform != 'darwin':
        raise OSError('custody tree snapshots require clonefile on Darwin')
    libc = ctypes.CDLL(None, use_errno=True)
    clone = libc.clonefile
    clone.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_int]
    clone.restype = ctypes.c_int
    if clone(os.fsencode(source), os.fsencode(target), 0) != 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error), str(source))


def excluded(relative: Path, patterns: tuple[str, ...]) -> str | None:
    for pattern in patterns:
        pattern = pattern.rstrip('/')
        if '/' in pattern:
            if relative.as_posix() == pattern or relative.as_posix().startswith(pattern + '/'):
                return pattern
        elif any(fnmatch.fnmatchcase(part, pattern) for part in relative.parts):
            return pattern
    return None


def freeze_tree(source: Path, target: Path, patterns: tuple[str, ...]) -> dict:
    """Freeze each file's exact bytes; record the census interval, not a fictitious atomic tree."""
    if not source.is_dir():
        raise ValueError(f'tree source unavailable: {source}')
    target.mkdir(mode=0o700)
    omitted: dict[str, int] = {}
    for directory, dirs, files in os.walk(source, followlinks=False, onerror=lambda error: (_ for _ in ()).throw(error)):
        for name in sorted([*dirs, *files]):
            path = Path(directory) / name
            relative = path.relative_to(source)
            reason = excluded(relative, patterns)
            if reason:
                omitted[reason] = omitted.get(reason, 0) + 1
                if name in dirs:
                    dirs.remove(name)
                continue
            destination = target / relative
            mode = path.lstat().st_mode
            if stat.S_ISLNK(mode):
                destination.symlink_to(os.readlink(path))
            elif stat.S_ISDIR(mode):
                destination.mkdir(mode=0o700)
            elif stat.S_ISREG(mode):
                clone_file(path, destination)
            else:
                raise ValueError(f'unsupported source entry: {path}')
    return omitted


def inventory(root: Path, *, on_progress=None) -> dict:
    """Hash regular files; compare symlinks literally without reading their targets."""
    entries = {}
    done, reported = 0, 0.0
    def progress(count):
        nonlocal done, reported
        done += count
        if on_progress is not None and time.monotonic() - reported >= 30:
            reported = time.monotonic()
            on_progress({'stage': 'hashing', 'bytes_done': done, 'files_done': len(entries)})
    for directory, dirs, files in os.walk(root, followlinks=False, onerror=lambda error: (_ for _ in ()).throw(error)):
        for name in sorted([*dirs, *files]):
            path = Path(directory) / name
            relative = path.relative_to(root).as_posix()
            mode = path.lstat().st_mode
            if stat.S_ISLNK(mode):
                entries[relative] = {'kind': 'symlink', 'target': os.readlink(path)}
            elif stat.S_ISDIR(mode):
                entries[relative] = {'kind': 'directory'}
            elif stat.S_ISREG(mode):
                entries[relative] = {'kind': 'file', 'bytes': path.stat().st_size, 'sha256': sha256(path, on_bytes=progress)}
            else:
                raise ValueError(f'unsupported restored entry: {path}')
    return entries


def sqlite_identity(path: Path, *, full: bool = False) -> dict:
    if path.stat().st_size < 512:
        raise ValueError('empty or truncated SQLite file')
    connection = sqlite3.connect(path.as_uri() + '?mode=ro&immutable=1', uri=True)
    try:
        quick = connection.execute('PRAGMA quick_check').fetchall()
        if quick != [('ok',)]:
            raise ValueError(f'SQLite quick_check failed: {quick[:5]}')
        if full and connection.execute('PRAGMA integrity_check').fetchall() != [('ok',)]:
            raise ValueError('SQLite integrity_check failed')
        if connection.execute('PRAGMA foreign_key_check').fetchall():
            raise ValueError('SQLite foreign_key_check failed')
        schema = connection.execute("SELECT type,name,tbl_name,sql FROM sqlite_master WHERE sql IS NOT NULL ORDER BY type,name").fetchall()
        if not schema:
            raise ValueError('SQLite schema is empty')
        tables = {row[1] for row in schema if row[0] == 'table'}
        identity = {'schema': schema, 'userVersion': connection.execute('PRAGMA user_version').fetchone()[0]}
        for name in ('storage_metadata', 'capture_stream_watermarks'):
            if name in tables:
                identity[name] = sorted(connection.execute(f'SELECT * FROM {name}').fetchall())
        return json.loads(json.dumps(identity))
    finally:
        connection.close()


def manifest(store, payload: Path, *, started: float, exclusions: dict | None = None, on_progress=None) -> dict:
    entries = inventory(payload, on_progress=on_progress)
    census_hash = hashlib.sha256(json.dumps(entries, sort_keys=True).encode()).hexdigest()
    result = {
        'schemaVersion': 1, 'store': store.name, 'kind': store.kind, 'source': str(store.path),
        'producerSha256': LOADED_SOURCE_SHA256,
        'payload': str(payload), 'startedAt': started, 'completedAt': time.time(),
        'entries': entries, 'excludedByRule': exclusions or {},
        'totalBytes': sum(entry.get('bytes', 0) for entry in entries.values()),
        'generated_object': {
            'contract_version': 1, 'role': 'snapshot', 'kind': 'custody.byte-manifest',
            'schema': {'name': 'custody.byte-manifest', 'version': 1},
            'artifact_id': f'artifact:{uuid.uuid4()}', 'generated_at': time.strftime('%Y%m%dT%H%M%S', time.gmtime()),
            'subject': f'custody-store:{store.name}',
            'producer': {'name': 'custody-snapshot-evidence', 'version': '1.0.0'},
            # The receipt resolves this historical path inside its exact Restic
            # snapshot; revision is the sorted file-census hash, not live bytes.
            'sources': [{'ref': f'custody-staged:{payload}', 'revision': census_hash, 'sha256': None}],
        },
    }
    if store.kind == 'sqlite':
        databases = [name for name, entry in entries.items() if entry['kind'] == 'file']
        if len(databases) != 1:
            raise ValueError('SQLite snapshot must contain exactly one database')
        result['sqlite'] = {databases[0]: sqlite_identity(payload / databases[0])}
    return result


def verify(payload: Path, expected: dict, *, on_progress=None) -> dict:
    if expected.get('schemaVersion') != 1 or not isinstance(expected.get('entries'), dict):
        raise ValueError('missing exact-byte manifest; legacy snapshot is unverified')
    if not payload.is_dir() or payload.is_symlink():
        raise ValueError('restored payload is missing or redirected')
    actual = inventory(payload,on_progress=on_progress)
    if actual != expected['entries']:
        raise ValueError('restored file set, bytes, or symlink targets differ from the frozen source')
    envelope = expected.get('generated_object', {})
    if envelope.get('kind') != 'custody.byte-manifest':
        raise ValueError('legacy custody envelope requires a successor snapshot')
    census_hash = hashlib.sha256(json.dumps(actual, sort_keys=True).encode()).hexdigest()
    if envelope.get('sources') != [{'ref': f"custody-staged:{expected['payload']}", 'revision': census_hash, 'sha256': None}]:
        raise ValueError('frozen source census binding differs from restored bytes')
    checks = {}
    for name, identity in expected.get('sqlite', {}).items():
        if sqlite_identity(payload / name, full=True) != identity:
            raise ValueError('restored SQLite identity differs from the frozen source')
        checks[name] = 'ok'
    coverage = source_coverage(payload, expected['sourcePrefixes']) if 'sourcePrefixes' in expected else None
    return {'verified': True, 'files': sum(v['kind'] == 'file' for v in actual.values()),
            'bytes': sum(v.get('bytes', 0) for v in actual.values()), 'quick_check': checks,
            **({'sourceCoverage': coverage} if coverage is not None else {})}


def source_coverage(payload: Path, prefixes: dict) -> dict:
    """Compare native-source prefixes against archived bytes, including absent files."""
    gaps = list(prefixes['gaps'])
    covered = 0
    for entry in prefixes['files']:
        path = payload / entry['archivePath']
        try:
            if not path.resolve().is_relative_to(payload.resolve()) or path.is_symlink():
                raise ValueError('source archive path is redirected')
            if sha256(path, entry['bytes']) != entry['sha256']:
                raise ValueError('native source prefix differs from archived bytes')
            covered += 1
        except (OSError, ValueError) as error:
            gaps.append({'source': entry['source'], 'archivePath': entry['archivePath'], 'error': str(error)})
    return {'complete': not gaps, 'sourceFiles': len(prefixes['files']), 'coveredFiles': covered, 'gaps': gaps}
