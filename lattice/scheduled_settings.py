"""Read the installed scheduler's committed component bindings without installer code."""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import os
import plistlib
import subprocess
import sys

from .backup_operator import configuration
from .backup_worker import _digest
from .canonical import strict_json_loads
from .config import user_data_root
from .snapshot_index import InventoryLimits, read_bounded_document


@dataclass(frozen=True)
class ScheduledSettings:
    runtime: Path
    home: Path
    wrapper: Path
    storage: Path
    configuration: Path
    operator: dict


def _present(path: Path) -> bool:
    try:
        path.lstat()
    except FileNotFoundError:
        return False
    return True  # Denied access and dangling redirects are not absence.


def _installed_plist(data_root: Path) -> Path | None:
    """Recognize an installed selection without capturing unrelated dev roots."""
    if sys.platform != 'darwin':
        return None
    root = data_root.expanduser().resolve()
    agents = Path.home() / 'Library/LaunchAgents'
    backup = agents / 'com.axisvi.lattice.backup.plist'
    current = _present(root / 'runtime/current')
    executing = Path(sys.prefix).expanduser().parent.resolve().parent == root / 'runtime/versions'
    primary = root == user_data_root().expanduser().resolve()
    # Staged versions alone do not constitute an installation. For the managed
    # root, either installed job also makes a missing backup binding an error.
    if current or executing or (primary and (
            _present(backup) or _present(agents / 'com.axisvi.lattice.plist'))):
        return backup
    return None


def resolve(runtime: Path | None = None, *, data_root: Path) -> ScheduledSettings:
    """Follow the installed backup; an explicit runtime bypasses that selection."""
    if runtime is not None:
        return _runtime_settings(runtime, data_root=data_root)
    path = _installed_plist(data_root)
    if path is None:
        return _runtime_settings(Path(sys.prefix).parent, data_root=data_root)
    raw = read_bounded_document(path, InventoryLimits(document_bytes=128 * 1024))
    try:
        payload = plistlib.loads(raw)
    except Exception as error:
        raise ValueError('installed backup plist cannot be decoded: ' + str(error)) from error
    if not isinstance(payload, dict):
        raise ValueError('installed backup plist must be a dictionary')
    arguments = payload.get('ProgramArguments')
    if (payload.get('Label') != 'com.axisvi.lattice.backup' or 'Program' in payload
            or not isinstance(arguments, list) or len(arguments) != 6
            or any(not isinstance(value, str) for value in arguments)
            or not Path(arguments[0]).is_absolute()):
        raise ValueError('installed backup plist has unsupported pinned arguments')
    # Keep the interpreter's lexical path: a venv Python may point to a framework.
    target = Path(arguments[0]).parent.parent.parent
    root = data_root.expanduser().resolve()
    if (target.parent != root / 'runtime/versions' or target.resolve(strict=True) != target
            or _present(target / '.pending')):
        raise RuntimeError('installed backup must pin a committed immutable runtime for this data root')
    selected = _runtime_settings(target, data_root=data_root)
    expected = [str(target / '.venv/bin/python'), str(selected.wrapper), '--data-root', str(root),
                '--operator-config', str(selected.configuration)]
    environment = payload.get('EnvironmentVariables')
    if (arguments != expected or payload.get('WorkingDirectory') != str(target)
            or environment != {'LATTICE_DATA_DIR': str(root), 'LATTICE_RUNTIME_ID': target.name,
                               'PATH': '/usr/bin:/bin:/usr/sbin:/sbin'}):
        raise RuntimeError('installed backup plist and scheduled receipt bindings differ')
    # Refuse a promotion observed during resolution. After return this command
    # keeps the chosen immutable generation, without holding an installer lock.
    if read_bounded_document(path, InventoryLimits(document_bytes=128 * 1024)) != raw:
        raise RuntimeError('installed backup selection changed during resolution; retry')
    return selected


def _runtime_settings(runtime: Path, *, data_root: Path) -> ScheduledSettings:
    """Validate exact receipt bytes; source existence is not recovery authority."""
    target = runtime.expanduser().resolve(strict=True)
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
    if operator.get('writer_boundary') is not None:
        from .production_writer_boundary import _document
        boundary = _document(operator['closure_qualification'])[1]['allocation_accounting']['supported_writers']
        if boundary['runtime'] != str(target):
            raise RuntimeError('scheduled executable and protected domain differ')
    return ScheduledSettings(target, home, home / 'lattice_backup.py', home / 'storage.py', path, operator)


def control(selected: ScheduledSettings, action: str, *, job: str | None = None) -> dict:
    """Use the selected package's existing operator controls and verifier."""
    if action not in {'status', 'cancel', 'protection'}:
        raise ValueError('unsupported scheduled backup control')
    root = Path(selected.operator['control_root']).expanduser().resolve()
    argv = [str(selected.runtime / '.venv/bin/python'), '-B', '-m', 'lattice.backup_operator',
            action, '--control-root', str(root)]
    if action == 'protection':
        argv += ['--max-age-seconds', str(selected.operator['max_age_seconds'])]
    else:
        if not isinstance(job, str) or len(job) != 32 or any(c not in '0123456789abcdef' for c in job):
            raise ValueError('invalid backup job identity')
        request_path = root / job / 'request.json'
        request = strict_json_loads(read_bounded_document(request_path))
        if (not isinstance(request, dict) or request.get('job_id') != job
                or request.get('source') != str(Path(selected.operator['source']).resolve())):
            raise RuntimeError('backup control request source/job binding differs')
        argv += ['--job', job]
    result = subprocess.run(argv, cwd=selected.runtime, capture_output=True, text=True, check=False,
        env={'LATTICE_DATA_DIR': selected.operator['source'], 'LATTICE_RUNTIME_ID': selected.runtime.name,
             'PATH': os.defpath, 'PYTHONDONTWRITEBYTECODE': '1'})
    if result.returncode:
        raise RuntimeError('installed backup operator failed: ' + (result.stderr.strip() or result.stdout.strip()))
    value = strict_json_loads(result.stdout)
    if not isinstance(value, dict):
        raise RuntimeError('installed backup operator returned no result object')
    if action == 'protection':
        if not isinstance(value.get('status'), str) or 'latest_verified_publication' not in value:
            raise RuntimeError('installed backup protection result is incomplete')
        publication = value['latest_verified_publication']
        if publication is not None and (not isinstance(publication, dict)
                or publication.get('source') != str(Path(selected.operator['source']).resolve())):
            raise RuntimeError('backup protection source differs from configured source')
    elif (not isinstance(value.get('state'), str) or value.get('job_id') != job
            or value.get('request') != str(request_path)):
        raise RuntimeError('installed backup control result job/request binding differs')
    return value
