"""Read-only backup controls for an intermediate same-schema service delivery.

No function here bootstraps, stops, rewrites or repairs a backup installation.
Unknown launchd observations refuse rather than treating failure as absence.
"""
from __future__ import annotations

import hashlib
import plistlib
import re
import subprocess
from pathlib import Path


MODE = 'service-only-preserve-backup'


def mode(value):
    if value not in ('paired', MODE):
        raise ValueError('unsupported publication mode: ' + str(value))
    return value


def _print(i, target):
    return subprocess.run(['launchctl', 'print', target], stdin=subprocess.DEVNULL,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False)


def _block(text, name):
    # launchctl print is diagnostic text, not a stable serialization API.
    # Accept only this observed structure; a future layout must fail closed.
    matches = re.findall(r'^\t' + re.escape(name) + r' = \{\n(.*?)^\t\}', text, re.M | re.S)
    if len(matches) != 1:
        raise RuntimeError('unsupported loaded backup ' + name + ' observation')
    return [line.strip() for line in matches[0].splitlines() if line.strip()]


def loaded(i, payload, plist_path, *, idle=False):
    domain = f'gui/{i.os.getuid()}'
    result = _print(i, domain + '/' + i.BACKUP_LABEL)
    if result.returncode:
        # A successful domain observation plus this exact diagnostic separates
        # an absent service from denied access, missing domains and command errors.
        error = result.stderr.decode('utf-8', errors='strict')
        absent = re.search(r'(?m)^Could not find service "' + re.escape(i.BACKUP_LABEL)
                           + r'" in domain for user gui: ' + str(i.os.getuid()) + r'\s*$', error)
        if absent is None or _print(i, domain).returncode:
            raise RuntimeError('backup loaded state is unobservable: ' + error.strip())
        return False
    text = result.stdout.decode('utf-8', errors='strict')
    if idle and (re.findall(r'^\tstate = (.*)$', text, re.M) != ['not running']
                 or re.findall(r'^\tactive count = (.*)$', text, re.M) != ['0']
                 or re.search(r'^\tpid = ', text, re.M)):
        raise RuntimeError('scheduled backup job is not demonstrably idle')
    expected = {'path': str(plist_path), 'program': payload['ProgramArguments'][0],
                'working directory': payload['WorkingDirectory']}
    for key, value in expected.items():
        if re.findall(r'^\t' + re.escape(key) + r' = (.*)$', text, re.M) != [value]:
            raise RuntimeError('loaded backup ' + key + ' differs from pinned plist')
    if _block(text, 'arguments') != payload['ProgramArguments']:
        raise RuntimeError('loaded backup arguments differ from pinned plist')
    environment = dict(line.split(' => ', 1) for line in _block(text, 'environment'))
    if any(environment.get(k) != v for k, v in payload['EnvironmentVariables'].items()):
        raise RuntimeError('loaded backup environment differs from pinned plist')
    return True


def pinned(i, state):
    """Validate exact backup bytes independently of what launchd has loaded."""
    payload = plistlib.loads(state.content)
    arguments = payload.get('ProgramArguments', [])
    if len(arguments) != 6 or not Path(arguments[0]).is_absolute():
        raise RuntimeError('unsupported backup installation; pinned operator arguments required')
    runtime = Path(arguments[0]).parent.parent.parent
    if runtime.resolve(strict=True) != runtime or runtime.parent != i.VERSIONS_ROOT.resolve(strict=True):
        raise RuntimeError('backup interpreter must pin an immutable installed runtime')
    selected = i.scheduled_components(runtime)
    expected = i.plist_payload(i.BACKUP_LABEL, backup=True, runtime_id=runtime.name, target=runtime)
    if payload != expected:
        raise RuntimeError('backup plist differs from supported pinned installation')
    manifest = i.json.loads((runtime / 'runtime.json').read_bytes())
    # The backup deliberately belongs to a different revision from the service.
    # verify_runtime_target compares against this checkout and cannot validate it.
    if (manifest['runtime_id'] != runtime.name or (runtime / '.pending').exists()
            or i.installed_tree_inventories(manifest['module_locations']) != manifest['source_trees']):
        raise RuntimeError('pinned backup runtime inventory differs')
    files = [runtime / 'runtime.json', runtime / 'scheduled-backup.json', runtime / '.venv/bin/python']
    files += [selected['home'] / name for name in selected['files']]
    return dict(runtime=str(runtime), files={str(p): i.exact_sha256(p) for p in files},
                plist_sha256=hashlib.sha256(state.content).hexdigest(), plist_mode=state.mode)


def capture(i, *, idle=False):
    path = i.LAUNCH_AGENTS / (i.BACKUP_LABEL + '.plist')
    state = i._file_state(path)
    if state is None:
        raise RuntimeError('service-only delivery requires a recoverable pinned backup plist')
    binding = pinned(i, state)
    active = loaded(i, plistlib.loads(state.content), path, idle=idle)
    return state, active, dict(binding, loaded=active)


def verify(i, prior):
    mode(prior.publication_mode)
    if prior.publication_mode == 'paired':
        return
    state, active, binding = capture(i)
    if (state != prior.backup_plist or active != prior.backup_loaded
            or not prior.preserved_backup or binding != prior.preserved_backup):
        raise i.MaintenanceRecoveryRefused('preserved backup installation or loaded state changed; no backup repair attempted')
