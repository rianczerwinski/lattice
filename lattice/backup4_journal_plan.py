"""Build exact ordered journal batches from a sealed Backup/4 catalogue."""
import hashlib
from itertools import groupby

from .canonical import canonical_bytes
from .snapshot_index import DEFAULT_LIMITS, SnapshotResourceRefusal, check_resources, checked_path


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
