"""Source-bound recovery selection; live-source applicability is a separate claim."""
from __future__ import annotations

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


def discover(*, source, backups, operator):
    """Verify admitted candidates, never substitute an older image after failure.

    Hidden work generations are unfinished state, not published candidates. An
    unknown clock cannot establish a newest boundary against another candidate.
    """
    roots = {backups.absolute(), (Path(operator['control_root']) / 'generations').absolute()}
    found = []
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
            # Publication is the non-hidden directory rename. A lost manifest
            # damages that generation; it must not erase it from discovery.
            if path.is_dir():
                found.append(candidate(path, source=source, operator=operator))
    if not found:
        raise RuntimeError('no verified recovery generation; supply an explicit snapshot path/configuration')
    if len(found) > 1 and any(item['sealed_epoch'] is None for item in found):
        raise RuntimeError('ambiguous recovery boundaries: legacy/unknown clock; supply an explicit snapshot path')
    latest = max(found, key=lambda item: item['sealed_epoch'] or 0)
    if sum(item['sealed_epoch'] == latest['sealed_epoch'] for item in found) != 1:
        raise RuntimeError('ambiguous equal recovery boundaries; supply an explicit snapshot path')
    return latest
