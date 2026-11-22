"""Source-bound recovery selection; live-source applicability is a separate claim."""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import asdict
from pathlib import Path

from .backup_operator import configuration
from .snapshot import verify_snapshot
from .snapshot_capture import CaptureLimits
from .snapshot_index import InventoryLimits
from .snapshot_verification import ValidationLimits, capture_clock, verify_snapshot_v5


def settings(*, data_root, runtime=None, operator_config=None, bind_source=True):
    if operator_config is not None:
        _, operator = configuration(Path(operator_config))
        if bind_source and Path(operator['source']).resolve() != data_root.resolve():
            raise ValueError('recovery configuration source differs')
        return operator
    from .scheduled_settings import resolve
    return resolve(runtime, data_root=data_root).operator


def limits(operator):
    rows = InventoryLimits(**operator.get('row_limits', {})) if operator else InventoryLimits()
    validation = ValidationLimits(**asdict(rows), spool_bytes=CaptureLimits(**operator['capture_limits']).max_spool_bytes) if operator else ValidationLimits()
    return rows, validation


def candidate(path, *, source, operator=None):
    rows, validation = limits(operator)
    manifest = verify_snapshot(path, materialize_inventory=False, limits=rows)
    if manifest.get('contract_version') == 'LatticeBackup/5.0':
        verify_snapshot_v5(path, limits=validation)
        if manifest['generation_binding']['source'] != str(source.resolve()):
            raise ValueError('snapshot source differs: ' + str(path))
        clock = capture_clock(manifest['capture'])
    else:
        from .diagnostics import assess_backup
        assess_backup(path)
        if manifest.get('source_data_root') != str(source.resolve()):
            raise ValueError('snapshot source differs: ' + str(path))
        clock = {'sealed_at': manifest['generated_object']['generated_at'], 'sealed_epoch': None,
                 'seal_clock_status': 'legacy-unknown', 'age_basis': 'legacy local timestamp; epoch/timezone unknown'}
    return {'path': str(path.resolve()), 'artifact_id': manifest['generated_object']['artifact_id'], **clock}


@contextmanager
def repository_store(*, source, operator=None, repository=None, kit=None, control=None, inherited_fds=()):
    """Open configured custody, or an explicitly supplied separately retained kit.

    Control is rebuildable and may be fresh; repository and kit must exist.
    Never use backup-production binding, which requires the original catalog.
    """
    from .backup_repository import KIND, LEGACY
    from .repository_checkpoint import Checkpoints
    from .snapshot_repository import Repository, RepositoryLimits
    backend = operator.get('backend', LEGACY) if operator else LEGACY
    if not isinstance(backend, dict) or backend.get('kind') not in {KIND, LEGACY['kind']}:
        raise ValueError('unsupported recovery backend')
    explicit = (repository, kit, control)
    if any(value is not None for value in explicit):
        if not all(value is not None for value in explicit):
            raise ValueError('repository, recovery kit and recovery control must be supplied together')
        backend = {**backend, 'kind':KIND, 'repository':repository, 'kit':kit, 'control':control}
    if backend['kind'] == LEGACY['kind']:
        if backend != LEGACY:
            raise ValueError('unsupported recovery backend fields')
        yield None
        return
    if set(backend) - {'kind','repository','kit','control','limits'}:
        raise ValueError('unsupported recovery backend fields')
    paths = [Path(backend[name]).expanduser().absolute() for name in ('repository','kit','control')]
    for path in paths:
        if path.resolve() != path or path == source.resolve() or path.is_relative_to(source.resolve()) or source.resolve().is_relative_to(path):
            raise ValueError('unredirected recovery custody separate from source required')
    if any(a == b or a.is_relative_to(b) or b.is_relative_to(a) for i,a in enumerate(paths) for b in paths[i+1:]):
        raise ValueError('repository, kit and control must be separate')
    for path in paths[:2]:
        if not path.is_dir():
            raise OSError('recovery custody unavailable: ' + str(path))
    store = Checkpoints(Repository(*paths, limits=RepositoryLimits(**backend.get('limits', {})), inherited_fds=inherited_fds))
    try:
        yield store
    finally:
        store.close()


def native_candidate(store, snapshot, *, source=None, operator=None):
    """Verify native metadata and original semantic authority without payload scan."""
    from .canonical import strict_json_loads
    from .snapshot_repository import identity
    from .snapshot_verification import verified_repository_baseline
    _, validation = limits(operator)
    body = verified_repository_baseline(store, snapshot, limits=validation, recovery=True)
    entry = store.lookup(body['namespace'], 'snapshot.json')
    if entry is None or entry['byte_count'] > validation.document_bytes:
        raise OSError('native recovery manifest missing or exceeds limit')
    raw = store.repo.dump(entry['snapshot'], entry['member'], max_bytes=validation.document_bytes)
    if identity(raw) != (entry['sha256'], entry['byte_count']):
        raise OSError('native recovery manifest bytes differ')
    manifest = strict_json_loads(raw.read_bytes())
    semantic = body['semantic_qualification']['source_conclusion']
    if (manifest.get('contract_version') != 'LatticeBackup/5.0'
            or semantic.get('capture_verified') is not True
            or semantic['manifest_sha256'] != entry['sha256']
            or semantic['snapshot_artifact_id'] != manifest['generated_object']['artifact_id']):
        raise OSError('native recovery semantic manifest binding differs')
    if source is not None and manifest['generation_binding']['source'] != str(source.resolve()):
        raise ValueError('snapshot source differs: restic:' + snapshot)
    return {'path':'restic:' + snapshot, 'backend':'restic-online-v1',
            'repository_id':store.repo.repository_id, 'repository_snapshot':snapshot,
            'artifact_id':manifest['generated_object']['artifact_id'], **capture_clock(manifest['capture'])}



def retained_native_reference(raw_destination):
    """Select retained work before discovery; the engine verifies the full bind.

    A canonical request identifies a pending or completed native operation,
    never evidence of success. Do not infer ownership from payload presence.
    """
    from .snapshot_repository import document, exact_id
    raw = Path(raw_destination).absolute()
    home = raw.with_name('.' + raw.name + '.repository-restore')
    if raw.resolve() != raw or home.resolve() != home:
        raise OSError('redirected restore operation')
    request = home/'request.json'
    if request.is_symlink():
        raise OSError('redirected restore request')
    if not request.exists():
        return None
    retained = document(request)
    binding = retained.get('binding') if isinstance(retained, dict) else None
    if (not isinstance(binding, dict)
            or binding.get('contract_version') != 'LatticeRepositoryMaterialization/1.0'
            or binding.get('destination') != str(raw) or binding.get('operation') != str(home)):
        raise OSError('restore resume binding differs')
    return 'restic:' + exact_id(binding.get('snapshot'))


def native_candidates(store, *, source, operator):
    # Native batches share the data tag. Read only their bounded admission
    # metadata to distinguish roots; native upload order is not recovery order.
    from .snapshot_repository import document, exact_id
    found = []
    from .repository_listing import snapshot_rows
    for item in snapshot_rows(store.repo, 'lattice-purpose:data', max_bytes=store.catalog_bytes):
        snapshot = exact_id(item['id'])
        batch = document(store.repo.dump(snapshot, 'batch.json'))
        if (batch.get('contract_version') != 'LatticeRepositoryBatch/1.0'
                or batch.get('repository_id') != store.repo.repository_id
                or batch.get('purpose') != 'data' or not isinstance(batch.get('files'), dict)):
            raise OSError('native recovery batch metadata differs')
        root_path = any(Path(path).name == 'checkpoint.json' for path in item['paths'])
        if root_path != ('checkpoint.json' in batch['files']):
            raise OSError('native recovery root membership differs')
        if root_path:
            if set(batch['files']) != {'checkpoint.json'}:
                raise OSError('ambiguous native recovery root batch')
            found.append(native_candidate(store, snapshot, source=source, operator=operator))
    return found


def discover(*, source, backups, operator, store=None, allow_typed_archive=False):
    """Select a recovery candidate without substituting an older image after failure.

    Hidden work generations are unfinished state. An unknown clock cannot rank
    one candidate against another. A commissioned caller may receive a sole
    typed address whose source and contents must be verified during restore.
    """
    if store is None and operator.get('backend', {}).get('kind') == 'restic-online-v1':
        with repository_store(source=source, operator=operator) as opened:
            return discover(source=source, backups=backups, operator=operator, store=opened,
                            allow_typed_archive=allow_typed_archive)
    roots = {backups.absolute(), (Path(operator['control_root']) / 'generations').absolute()}
    found = native_candidates(store, source=source, operator=operator) if store is not None else []
    for root in sorted(roots):
        if not root.exists():
            continue
        if root.is_symlink() or not root.is_dir():
            raise OSError('recovery root is redirected or not a directory: ' + str(root))
        for path in root.iterdir():
            if path.name.startswith('.'):
                continue
            if path.is_symlink():
                raise OSError('recovery candidate is redirected: ' + str(path))
            if path.is_dir():
                found.append(candidate(path, source=source, operator=operator))
    from .historical_custody import archived_candidates
    verified_local_paths = {item['path'] for item in found}
    found.extend(archived_candidates(backups=backups, source=source, verified_local_paths=verified_local_paths,
                                    allow_typed_archive=allow_typed_archive))
    if not found:
        raise RuntimeError('no verified recovery generation; supply an explicit snapshot path/configuration')
    if len(found) > 1 and any(item['sealed_epoch'] is None for item in found):
        raise RuntimeError('ambiguous recovery boundaries: legacy/unknown clock; supply an explicit snapshot path')
    latest = max(found, key=lambda item: item['sealed_epoch'] or 0)
    if sum(item['sealed_epoch'] == latest['sealed_epoch'] for item in found) != 1:
        raise RuntimeError('ambiguous equal recovery boundaries; supply an explicit snapshot path')
    return latest
