"""Read the installed scheduler's committed component bindings without installer code."""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import sys

from .backup_operator import configuration
from .backup_worker import _digest
from .canonical import strict_json_loads
from .snapshot_index import InventoryLimits, read_bounded_document


@dataclass(frozen=True)
class ScheduledSettings:
    runtime: Path
    home: Path
    wrapper: Path
    storage: Path
    configuration: Path
    operator: dict


def resolve(runtime: Path | None = None, *, data_root: Path) -> ScheduledSettings:
    """Validate exact receipt bytes; source existence is not recovery authority."""
    target = (runtime if runtime is not None else Path(sys.prefix).parent).expanduser().resolve(strict=True)
    receipt = strict_json_loads(read_bounded_document(target / 'scheduled-backup.json', InventoryLimits(document_bytes=128 * 1024)))
    if (receipt['contract_version'] != 'LatticeScheduledComponents/1.0'
            or receipt['runtime'] != str(target)
            or receipt['data_root'] != str(data_root.expanduser().resolve())
            or receipt['runtime_manifest_sha256'] != _digest(target / 'runtime.json')
            or receipt['interpreter_sha256'] != _digest(target / '.venv/bin/python')):
        raise RuntimeError('scheduled runtime identity differs; supply the correct installed runtime or explicit recovery path/configuration')
    generation = receipt['generation']
    if not isinstance(generation, str) or not generation or Path(generation).name != generation or generation in {'.', '..'}:
        raise ValueError('scheduled generation is invalid')
    home = target / 'scheduled-backup' / generation
    if home.resolve(strict=True) != home:
        raise RuntimeError('scheduled generation is redirected')
    for name in ('lattice_backup.py', 'storage.py', 'operator.json'):
        path = home / name
        if path.is_symlink() or path.stat().st_size > (128 * 1024 if name == 'operator.json' else 4 * 1024 * 1024) or _digest(path) != receipt['files'][name]:
            raise RuntimeError('scheduled component identity differs: ' + name)
    path, operator = configuration(home / 'operator.json')
    if Path(operator['source']).resolve() != data_root.expanduser().resolve() or operator['volume_reservation_required'] is not True:
        raise ValueError('scheduled operator source/reservation binding differs')
    return ScheduledSettings(target, home, home / 'lattice_backup.py', home / 'storage.py', path, operator)
