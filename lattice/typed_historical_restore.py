"""Run native filesystem restore behind a commissioned archive materializer."""
from contextlib import contextmanager
import hashlib
from pathlib import Path
import tempfile

from .canonical import canonical_bytes
from .diagnostics import assess_data_root
from .historical_custody import MAX_ARCHIVE_HEADER, _exact, archive_address_scope
from .repository_checkpoint import publish_materialization
from .snapshot import _sync_directory, restore_snapshot
from .snapshot_index import InventoryLimits, read_bounded_document


def _overlaps(first, second):
    return first.is_relative_to(second) or second.is_relative_to(first)


def restore_archive_address(
    backups, selected, destination, *, open_operation, inherited_fds, limits, expected_source=None,
):
    """Restore exact archive bytes before exclusive final application publication.

    The owning operation supplies the immutable reader closure, reader context,
    backend scope and live descriptors. Its materializer yields a fully verified
    original tree while both relevant volume leases remain held. The alias
    supplies none of these authorities.
    """
    address, destination = _exact(selected.original_address), _exact(destination)
    if address.exists():
        raise OSError('the original local generation still owns this address')
    if destination.exists():
        raise FileExistsError(destination)
    if _overlaps(address, destination):
        raise OSError('typed archive destination overlaps its original address')

    with open_operation(selected, destination, inherited_fds=inherited_fds) as operation:
        @contextmanager
        def open_exact_receipt(ref, digest, **authority):
            if (ref, digest) != (selected.receipt_ref, selected.receipt_sha256):
                raise OSError('typed archive address changed after operation selection')
            with operation.open_archive(ref, digest, **authority) as archive:
                yield archive

        stage_home = None
        try:
            with archive_address_scope(
                backups, address, open_archive=open_exact_receipt,
                reader_sha256=operation.reader_sha256, authorized_scope=operation.authorized_scope,
                lease_fds=operation.lease_fds, expected_source=expected_source,
            ) as (archive, header), operation.materialize(archive) as raw:
                root = _exact(raw)
                if not root.is_dir() or _overlaps(root, address) or _overlaps(root, destination):
                    raise OSError('materialized archived original overlaps an active address or destination')
                original = read_bounded_document(root / 'snapshot.json', InventoryLimits(document_bytes=MAX_ARCHIVE_HEADER))
                if hashlib.sha256(original).hexdigest() != selected.snapshot_sha256 or original != canonical_bytes(header):
                    raise OSError('materialized archived snapshot header differs from its exact original')

                destination.parent.mkdir(parents=True, exist_ok=True)
                stage_home = Path(tempfile.mkdtemp(prefix=f'.{destination.name}.typed-restore-', dir=destination.parent))
                staged = stage_home / 'application'
                manifest = restore_snapshot(root, staged, limits=limits, materialize_inventory=False)
                if hashlib.sha256(canonical_bytes(manifest)).hexdigest() != selected.snapshot_sha256:
                    raise OSError('native restored manifest differs from its exact original')
                report = assess_data_root(staged, limits=limits)
                if manifest.get('state_digest') is not None and report['state_digest'] != manifest['state_digest']:
                    raise OSError('restored Lattice state does not match its snapshot')
            # Transport/materializer closure is part of verification. Keep the
            # owner reservation live through the exclusive final rename.
            publish_materialization(_exact(staged), _exact(destination))
        except BaseException as error:
            if stage_home is not None and stage_home.is_dir():
                error.add_note(f'unpublished typed restore retained at {stage_home}')
            raise
        _sync_directory(destination.parent)
        stage_home.rmdir()
    return {
        'destination': str(destination), 'source_snapshot': str(address), 'backend': 'typed-archive-filesystem',
        'artifact_id': manifest['generated_object']['artifact_id'], 'state_digest': report['state_digest'],
        'recovery_boundary': {'receipt_sha256': selected.receipt_sha256, 'snapshot_sha256': selected.snapshot_sha256,
                              'reader_sha256': selected.reader_sha256},
    }
