"""Bounded recovered Backup/4 members; no archive or application attestation.

The custody reader owns immutable archive/namespace identity and native process
qualification. These helpers independently check actual member bytes against
an already sealed original catalogue. Full SQL/CAS/journal recovery remains a
separate consumer, never implied by successful decoding of an image.
"""
from __future__ import annotations

import gzip
import hashlib
import os
from pathlib import Path
import stat

from .backup4_catalogue import _exact, _get, open_catalogue
from .snapshot_index import check_resources

BLOCK_BYTES = 1024**2
PUBLICATION_BYTES = 1024**2


class _MemberBytes:
    """Bound compressed consumption before trusting gzip's logical identity."""
    def __init__(self, stream, expected):
        self.stream, self.expected = stream, expected
        self.bytes = 0
        self.digest = hashlib.sha256()

    def read(self, size):
        if type(size) is not int or size < 0:
            raise OSError('unbounded compressed-member read')
        # Include one excess byte to distinguish exact EOF from an overflow.
        size = min(size, BLOCK_BYTES, self.expected['byte_count'] - self.bytes + 1)
        raw = self.stream.read(size)
        if not isinstance(raw, bytes) or len(raw) > size:
            raise OSError('binary member reader exceeded requested bound')
        self.bytes += len(raw)
        if self.bytes > self.expected['byte_count']:
            raise OSError('compressed member exceeds original catalogue size')
        self.digest.update(raw)
        check_resources()
        return raw

    def complete(self):
        if self.read(1) or self.bytes != self.expected['byte_count'] or self.digest.hexdigest() != self.expected['sha256']:
            raise OSError('compressed member differs from original catalogue')


def decode_database(descriptor, open_member, destination, *, admission, catalogue_path=None):
    """Recover one logical image without storing a compressed second copy.

    ``open_member(name)`` is D's context-managed binary reader. Its successful
    exit (including native final status) is REQUIRED before publication. The
    caller binds its exact immutable archive context separately; this result
    proves only the original compressed and decoded image identities.

    ``admission(path, planned_bytes)`` holds the existing native volume lease.
    No fallback bypasses it. Only one B-sized partial image is written. A failed
    partial remains for diagnosis; an existing destination/partial is refused,
    never overwritten or silently counted as completed. The owning durable job
    records the successful returned unit before starting application assessment.
    """
    destination = _exact(destination)
    partial = destination.with_name(destination.name + '.partial')
    with open_catalogue(descriptor, catalogue_path=catalogue_path) as db:
        binding = _get(db, 'intent')['binding']
        logical = binding['database']
        if destination.is_relative_to(Path(binding['source']).absolute()):
            raise ValueError('recovery output must stay outside original source')
        row = db.execute('SELECT byte_count,sha256 FROM entry WHERE path=?', (logical['path'],)).fetchone()
        if row is None:
            raise OSError('original compressed database member missing')
        compressed = {'byte_count': row[0], 'sha256': row[1]}
        with admission(destination.parent, logical['byte_count'] + PUBLICATION_BYTES):
            if destination.exists() or destination.is_symlink():
                raise FileExistsError('recovered image destination already exists')
            # Open our exact partial privately and exclusively, even with a
            # permissive caller umask. Source/archive bytes are never modified.
            fd = os.open(partial, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
            digest, size = hashlib.sha256(), 0
            with os.fdopen(fd, 'wb') as output:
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
                # A reader may refuse only on context exit after stdout EOF.
                # Do not publish until that final native result is accepted.
                output.flush()
                os.fsync(output.fileno())
            if not stat.S_ISREG(partial.lstat().st_mode) or partial.lstat().st_nlink != 1:
                raise OSError('recovered image partial ownership differs')
            # link is an exclusive same-volume publication, never replacement.
            # This links only our new private partial, NEVER original history.
            os.link(partial, destination, follow_symlinks=False)
            partial.unlink()
            directory = os.open(destination.parent, os.O_RDONLY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
            return {'proof_scope': 'database-image-only', 'path': str(destination),
                    'byte_count': size, 'sha256': digest.hexdigest(), 'compressed': compressed,
                    'planned_peak_bytes': logical['byte_count'] + PUBLICATION_BYTES}
