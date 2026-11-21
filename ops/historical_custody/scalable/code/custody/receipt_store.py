"""Lossless compressed storage for immutable custody receipts.

Legacy .json names are aliases for the same decompressed bytes. Compression is
an encoding change, not a new snapshot or a regenerated proof. Publication is
atomic and a source is retired only after independent decompression matches it.
"""
from __future__ import annotations

import gzip
import hashlib
import json
import os
import re
import shutil
import tempfile
import time
from pathlib import Path


def _identifier(path: Path) -> str:
    identifier = path.name.removesuffix('.gz').removesuffix('.json')
    if not re.fullmatch(r'[0-9a-f]{64}', identifier):
        raise ValueError(f'invalid receipt name: {path.name}')
    return identifier


def _regular(path: Path) -> None:
    if path.is_symlink() or not path.is_file():
        raise ValueError(f'receipt must be a regular unredirected file: {path}')


def read_bytes(path: Path) -> bytes:
    # Preserve immutable historical references to the original .json address.
    if not path.exists() and not path.is_symlink() and path.suffix == '.json':
        path = path.with_suffix('.json.gz')
    _regular(path)
    return gzip.decompress(path.read_bytes()) if path.suffix == '.gz' else path.read_bytes()


def read(path: Path) -> dict:
    value = json.loads(read_bytes(path))
    if not isinstance(value, dict) or value.get('snapshot') != _identifier(path):
        raise ValueError('receipt identity differs from its address')
    return value


def publish(path: Path, raw: bytes) -> Path:
    """Publish gzip bytes without replacing another immutable generation."""
    identifier = _identifier(path)
    if json.loads(raw).get('snapshot') != identifier:
        raise ValueError('receipt snapshot differs from publication address')
    destination = path.with_name(f'{identifier}.json.gz')
    destination.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    if destination.exists() or destination.is_symlink():
        if read_bytes(destination) != raw:
            raise ValueError('immutable compressed receipt already has different bytes')
        return destination
    fd, name = tempfile.mkstemp(prefix='.receipt-', dir=destination.parent)
    temporary = Path(name)
    try:
        with os.fdopen(fd, 'wb') as handle:
            handle.write(gzip.compress(raw, compresslevel=6, mtime=0))
            handle.flush()
            os.fsync(handle.fileno())
        if gzip.decompress(temporary.read_bytes()) != raw:
            raise ValueError('compressed receipt failed exact-byte comparison')
        # A hard link publishes without silently replacing a concurrent writer.
        try:
            os.link(temporary, destination)
        except FileExistsError:
            if read_bytes(destination) != raw:
                raise ValueError('concurrent receipt publication differs')
        directory = os.open(destination.parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
        return destination
    finally:
        temporary.unlink(missing_ok=True)


def _event(journal: Path, event: dict) -> None:
    journal.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with journal.open('a', encoding='utf-8') as handle:
        handle.write(json.dumps({'at': time.strftime('%Y%m%dT%H%M%S', time.gmtime()), **event}, sort_keys=True) + '\n')
        handle.flush()
        os.fsync(handle.fileno())


def compact(directory: Path, journal: Path, *, on_result=None) -> dict:
    """Caller holds custody's process lock; each receipt is an atomic unit."""
    results = []
    for source in sorted(directory.glob('*.json')):
        _regular(source)
        before = source.stat()
        raw = source.read_bytes()
        read(source)  # Bad historical proof is retained, never guessed away.
        target = publish(source, raw)
        if read_bytes(target) != raw:
            raise ValueError('receipt replacement no longer matches source')
        after = source.stat()
        if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns) != (
            after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns
        ) or source.read_bytes() != raw:
            raise ValueError('receipt source changed during compaction')
        result = {
            'source': str(source), 'replacement': str(target),
            'sourceSha256': hashlib.sha256(raw).hexdigest(),
            'compressedSha256': hashlib.sha256(target.read_bytes()).hexdigest(),
            'beforeBytes': len(raw), 'afterBytes': target.stat().st_size,
            'freeBytesBeforeRetirement': shutil.disk_usage(directory).free,
            'reason': 'exact original receipt bytes survive in verified gzip encoding',
        }
        _event(journal, {'phase': 'verified-before-retirement', **result})
        source.unlink()
        result['freeBytesAfterRetirement'] = shutil.disk_usage(directory).free
        _event(journal, {'phase': 'retired', **result})
        results.append(result)
        if on_result:
            on_result(result)
    return {'converted': len(results), 'beforeBytes': sum(r['beforeBytes'] for r in results),
            'afterBytes': sum(r['afterBytes'] for r in results), 'journal': str(journal)}


def retire_absent(directory: Path, repository: str, snapshots: list[dict], protected: set[str], journal: Path) -> dict:
    """Retire detailed restore manifests only for conclusively absent snapshots.

    Caller supplies Restic's complete, unfiltered successful snapshot census and
    holds its operation lock. A compact historical receipt remains in the log;
    retained snapshots and restore floors always keep their full manifests.
    """
    if not re.fullmatch(r'[0-9a-f]{64}', repository) or not isinstance(snapshots, list):
        raise ValueError('repository census is malformed')
    retained = set()
    for snapshot in snapshots:
        identifier = snapshot.get('id') if isinstance(snapshot, dict) else None
        if not isinstance(identifier, str) or not re.fullmatch(r'[0-9a-f]{64}', identifier):
            raise ValueError('snapshot census contains an invalid identity')
        retained.add(identifier)
    if not snapshots:
        raise ValueError('empty repository census cannot authorize receipt retirement')
    _event(journal, {'phase': 'repository-census', 'repositoryId': repository,
                     'retainedSnapshots': sorted(retained), 'protectedSnapshots': sorted(protected)})
    retired = []
    for path in sorted(directory.glob('*.json.gz')):
        value = read(path)
        identifier = value['snapshot']
        if value.get('repositoryId') != repository:
            raise ValueError('receipt belongs to another repository')
        if identifier in retained or identifier in protected:
            continue
        raw = read_bytes(path)
        proof = value.get('manifest', {})
        historical = {key: value.get(key) for key in ('schemaVersion', 'snapshot', 'repositoryId', 'store', 'manifestPath', 'manifestSha256')}
        historical['manifestSummary'] = {key: proof.get(key) for key in ('schemaVersion', 'generated_object', 'started', 'finished', 'totalBytes', 'fileCount', 'directoryCount', 'symlinkCount', 'excludedByRule', 'sourceCoverage')}
        event = {'phase': 'restore-manifest-retired', 'source': str(path), 'sourceSha256': hashlib.sha256(raw).hexdigest(),
                 'bytes': path.stat().st_size, 'receipt': historical, 'retainedSnapshotCount': len(retained),
                 'freeBytesBeforeRetirement': shutil.disk_usage(directory).free,
                 'reason': 'complete authoritative repository census excludes snapshot; no retained restore references depend on it'}
        _event(journal, event)
        if read_bytes(path) != raw:
            raise ValueError('receipt changed before retirement')
        path.unlink()
        _event(journal, {'phase': 'retired-absent-receipt', 'snapshot': identifier,
                         'freeBytesAfterRetirement': shutil.disk_usage(directory).free})
        retired.append(identifier)
    return {'retired': retired, 'retainedSnapshotCount': len(retained), 'journal': str(journal)}
