"""Backup-only selection through the ordinary installer and recovery entries."""
import fcntl
import json
import os
from pathlib import Path
import plistlib
import subprocess
import sys
from types import SimpleNamespace

import pytest

from ops import install as i
from ops import installer_backup_preservation as preservation
from ops import installer_backup_selection as selection
from test_migration_permit import candidate
from test_scheduler_publication import scheduled


@pytest.fixture
def installed(scheduled, monkeypatch):
    target, sources = scheduled
    native_sys = SimpleNamespace(**{**vars(sys), 'platform': 'darwin'})
    monkeypatch.setattr(i, 'sys', native_sys)
    monkeypatch.setattr(i, 'sync_file', os.fsync)
    monkeypatch.setattr(i, 'VERSIONS_ROOT', target.parent)
    monkeypatch.setattr(i, 'git_revision', lambda _: 'a' * 40)
    previous_runtime = target.parent / 'previous-runtime'
    previous_python = previous_runtime / '.venv/bin/python'
    previous_python.parent.mkdir(parents=True)
    previous_python.symlink_to(target / '.venv/bin/python')
    previous_home = previous_runtime / 'scheduled-backup/test'
    previous_home.mkdir(parents=True)
    package = previous_runtime / 'package/lattice'
    package.mkdir(parents=True)
    module = package / '__init__.py'
    module.write_text('')
    locations = {'lattice': str(module)}
    versions = target, previous_runtime
    for runtime in versions:
        manifest = runtime / 'runtime.json'
        record = json.loads(manifest.read_bytes()) if manifest.exists() else {
            'module_locations': locations,
            'source_trees': i.installed_tree_inventories(locations),
        }
        record['runtime_id'] = runtime.name
        manifest.write_text(json.dumps(record))
    configuration = json.loads(sources.configuration.read_bytes())
    control = Path(configuration['control_root'])
    control.mkdir()
    lock = control / 'worker.lock'
    lock.touch()
    i.prepare_scheduled_components(target, sources)
    components = ('lattice_backup.py', 'storage.py', 'operator.json')
    for name, original in zip(components, vars(sources).values(), strict=True):
        (previous_home / name).write_bytes(original.read_bytes())
    (previous_runtime / 'scheduled-backup.json').write_text(json.dumps({
        'contract_version': 'LatticeScheduledComponents/1.0',
        'generation': previous_home.name,
        'runtime': str(previous_runtime),
        'data_root': str(i.DEFAULT_DATA_ROOT),
        'files': {name: i.exact_sha256(previous_home / name) for name in components},
        'runtime_manifest_sha256': i.exact_sha256(previous_runtime / 'runtime.json'),
        'interpreter_sha256': i.exact_sha256(previous_python),
    }))
    i.LAUNCH_AGENTS.mkdir()
    path = i.LAUNCH_AGENTS / (i.BACKUP_LABEL + '.plist')
    previous = plistlib.dumps(i.plist_payload(i.BACKUP_LABEL, backup=True, target=previous_runtime))
    path.write_bytes(previous)
    path.chmod(0o640)
    service = i.LAUNCH_AGENTS / (i.SERVICE_LABEL + '.plist')
    service.write_bytes(b'independent service selection')
    i.CURRENT_LINK.symlink_to(previous_runtime)
    native = SimpleNamespace(loaded=plistlib.loads(previous), running=False, effects=[])

    def launch_print(_i, address):
        if address == f'gui/{os.getuid()}':
            return subprocess.CompletedProcess([], 0, b'domain exists', b'')
        assert address == f'gui/{os.getuid()}/{i.BACKUP_LABEL}'
        if native.loaded is None:
            return subprocess.CompletedProcess([], 113, b'', (
                f'Could not find service "{i.BACKUP_LABEL}" in domain for user gui: {os.getuid()}\n'
            ).encode())
        payload = native.loaded
        count, state = (1, 'running') if native.running else (0, 'not running')
        out = f'{address} = {{\n\tpath = {path}\n\tactive count = {count}\n\tstate = {state}\n'
        out += f'\tprogram = {payload["ProgramArguments"][0]}\n'
        out += '\targuments = {\n' + ''.join(f'\t\t{arg}\n' for arg in payload['ProgramArguments']) + '\t}\n'
        out += f'\tworking directory = {payload["WorkingDirectory"]}\n\tenvironment = {{\n'
        out += ''.join(f'\t\t{k} => {v}\n' for k, v in payload['EnvironmentVariables'].items()) + '\t}\n}\n'
        return subprocess.CompletedProcess([], 0, out.encode(), b'')

    def unload(label):
        assert label == i.BACKUP_LABEL
        assert not native.running
        assert_worker_excluded()
        native.effects.append('unload')
        native.loaded = None

    def reload(label, location):
        assert label == i.BACKUP_LABEL
        assert location == path
        assert native.loaded is None
        assert_worker_excluded()
        native.effects.append('reload')
        native.loaded = plistlib.loads(path.read_bytes())

    def assert_worker_excluded():
        with lock.open('rb') as competitor, pytest.raises(BlockingIOError):
            fcntl.flock(competitor, fcntl.LOCK_EX | fcntl.LOCK_NB)

    monkeypatch.setattr(preservation, '_print', launch_print)
    monkeypatch.setattr(i, 'unload_job', unload)
    monkeypatch.setattr(i, 'reload_job', reload)
    yield SimpleNamespace(target=target, native=native, path=path, previous=previous, lock=lock)
    assert service.read_bytes() == b'independent service selection'
    assert i.CURRENT_LINK.readlink() == previous_runtime


def test_backup_only_selects_and_reuses_the_immutable_runtime(installed):
    for _ in range(2):
        i.main(['--publish-backup-only', str(installed.target)])
    assert installed.native.effects == ['unload', 'reload']
    assert installed.path.stat().st_mode & 0o777 == 0o640
    assert installed.native.loaded['EnvironmentVariables']['LATTICE_RUNTIME_ID'] == installed.target.name
    assert not i.maintenance_record_path().exists()


@pytest.mark.parametrize('busy', ['launcher', 'worker'])
def test_busy_backup_refuses_before_switch_or_recovery_intent(installed, busy):
    with installed.lock.open('rb') as held:
        if busy == 'launcher':
            installed.native.running = True
        else:
            fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(RuntimeError if busy == 'launcher' else BlockingIOError):
            i.main(['--publish-backup-only', str(installed.target)])
    assert installed.native.effects == []
    assert installed.path.read_bytes() == installed.previous
    assert not i.maintenance_record_path().exists()


def test_refused_predecessor_must_be_resolved_by_its_worker_owner(installed):
    job = 'b' * 32
    domain = installed.lock.parent
    home = domain / job
    home.mkdir()
    (domain / 'active.json').write_text(json.dumps({'job_id': job}))
    (home / 'request.json').write_text('{"limits": {}}')
    status = home / 'status.json'
    status.write_text('{"state": "refused"}')
    with pytest.raises(i.MaintenanceRecoveryRefused, match=job):
        i.main(['--publish-backup-only', str(installed.target)])
    assert status.read_text() == '{"state": "refused"}'
    assert installed.native.effects == []
    assert installed.path.read_bytes() == installed.previous
    assert not i.maintenance_record_path().exists()


@pytest.mark.parametrize('published', [False, True])
def test_recovery_after_interruption_uses_actual_selected_backup(installed, monkeypatch, published):
    prior_reload = i.reload_job

    def interrupt(label, path):
        if published:
            prior_reload(label, path)
        raise InterruptedError('operator stopped at bootstrap boundary')

    def unavailable(*_):
        raise RuntimeError('same-process recovery unavailable')

    with monkeypatch.context() as failed:
        failed.setattr(i, 'reload_job', interrupt)
        failed.setattr(selection, '_settle', unavailable)
        with pytest.raises(BaseExceptionGroup):
            i.main(['--publish-backup-only', str(installed.target)])
    assert i.read_maintenance_record()['phase'] == selection.PHASE
    effects = list(installed.native.effects)
    with pytest.raises(i.MaintenanceRecoveryRefused, match='retained ownership'):
        i.clear_maintenance_record()
    i.main(['--recover'])
    assert not i.maintenance_record_path().exists()
    if published:
        assert installed.native.effects == effects
        assert installed.native.loaded['EnvironmentVariables']['LATTICE_RUNTIME_ID'] == installed.target.name
    else:
        assert installed.path.read_bytes() == installed.previous
        assert installed.native.loaded == plistlib.loads(installed.previous)
        assert installed.native.effects == [*effects, 'reload']


def test_recovery_preserves_foreign_plist(installed, monkeypatch):
    def interrupt(*_):
        raise InterruptedError('operator stopped at bootstrap boundary')

    with monkeypatch.context() as failed:
        failed.setattr(i, 'reload_job', interrupt)
        failed.setattr(selection, '_settle', interrupt)
        with pytest.raises(BaseExceptionGroup):
            i.main(['--publish-backup-only', str(installed.target)])
    installed.path.write_bytes(b'foreign state')
    with pytest.raises(i.MaintenanceRecoveryRefused, match='neither retained'):
        i.main(['--recover'])
    assert installed.path.read_bytes() == b'foreign state'
    assert i.read_maintenance_record()['phase'] == selection.PHASE
