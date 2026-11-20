"""Root40 scheduler identities: real candidate validation and plist construction."""
import hashlib
import json
import os
from pathlib import Path
import plistlib
import subprocess
import sys
from types import SimpleNamespace

import pytest

from ops import install
from test_migration_permit import candidate


@pytest.fixture
def scheduled(candidate, tmp_path, monkeypatch):
    frozen = Path(__file__).parent / 'fixtures/scheduled_storage'
    expected = {'lattice_backup.py': '06c9daa8ae3ad6f1df958cdf7c29ce1e37d80597d5f6c9d6178f41a6f1c8525e',
                'storage.py': 'c7bc3e54dfdb95dae35022a467fa737c7c70602f333fab9b479b530fd73b4594'}
    source = tmp_path / 'development'
    source.mkdir()
    for name, digest in expected.items():
        raw = (frozen / name).read_bytes()
        assert hashlib.sha256(raw).hexdigest() == digest
        (source / name).write_bytes(raw)
    root = tmp_path / 'data'
    root.mkdir()
    config = source / 'operator.json'
    config.write_text(json.dumps(dict(contract_version='BackupOperator/1.0', source=str(root),
        control_root=str(tmp_path / 'jobs'), reason='synthetic-scheduled',
        worker_limits={'wall_seconds': 25, 'poll_seconds': 0.05, 'terminate_seconds': 0.1},
        capture_limits={'deadline_seconds': 25, 'min_free_bytes': 0, 'checkpoint_files': 1},
        volume_reservation_required=True, max_age_seconds=3600)))
    monkeypatch.setattr(install, 'DEFAULT_DATA_ROOT', root)
    monkeypatch.setattr(install, 'CURRENT_LINK', tmp_path / 'never-installed')
    monkeypatch.setattr(install, 'LAUNCH_AGENTS', tmp_path / 'agents')
    monkeypatch.setattr(install, 'LOG_ROOT', tmp_path / 'logs')
    monkeypatch.setattr(install, 'AXISVI_ROOT', tmp_path / 'axis')
    monkeypatch.setattr(install, 'required_binary', lambda _: Path('/usr/bin/true'))
    monkeypatch.setattr(install, 'runtime_path', lambda: '/usr/bin:/bin')
    return candidate, install.ScheduledSources(source / 'lattice_backup.py', source / 'storage.py', config)


def test_exact_publication_and_real_plist_survive_source_mutation(scheduled, monkeypatch):
    target, sources = scheduled
    selected = install.prepare_scheduled_components(target, sources)
    for name, original in zip(('lattice_backup.py', 'storage.py', 'operator.json'), vars(sources).values()):
        assert hashlib.sha256((selected['home'] / name).read_bytes()).hexdigest() == hashlib.sha256(original.read_bytes()).hexdigest()
        original.write_text('development changed')
    calls = []
    def launchctl(command, **kwargs):
        assert command[0] == 'launchctl'
        calls.append(command)
        return subprocess.CompletedProcess(command, 1 if command[1] == 'print' else 0)
    monkeypatch.setattr(install.subprocess, 'run', launchctl)
    monkeypatch.setattr(install, 'sys', SimpleNamespace(**{**vars(sys), 'platform': 'darwin'}))
    monkeypatch.setattr(install, 'sync_file', os.fsync)
    install.install_launchd(target)
    payload = plistlib.loads((install.LAUNCH_AGENTS / (install.BACKUP_LABEL + '.plist')).read_bytes())
    assert payload['ProgramArguments'] == [str(target / '.venv/bin/python'), str(selected['home'] / 'lattice_backup.py'), '--data-root', str(install.DEFAULT_DATA_ROOT), '--operator-config', str(selected['home'] / 'operator.json')]
    assert 'AXISVI_ROOT' not in payload['EnvironmentVariables']
    assert len([c for c in calls if c[1] == 'bootstrap']) == 2
    assert install.scheduled_components(target)['files'] == selected['files']


@pytest.mark.parametrize('fault', ['missing', 'invalid', 'wrong-root', 'no-reservation'])
def test_configuration_refuses_actual_upgrade_before_stop(scheduled, monkeypatch, fault):
    target, sources = scheduled
    if fault == 'missing':
        sources = install.ScheduledSources(sources.wrapper, sources.storage, sources.configuration.with_name('absent.json'))
    elif fault == 'invalid':
        sources.configuration.write_text('{}')
    else:
        config = json.loads(sources.configuration.read_bytes())
        config['source' if fault == 'wrong-root' else 'volume_reservation_required'] = str(target) if fault == 'wrong-root' else False
        sources.configuration.write_text(json.dumps(config))
    monkeypatch.setattr(install, 'capture_publication_state', lambda: install.PublicationState(None, None, None, None, None, False, False))
    def forbidden(*args, **kwargs):
        pytest.fail('configuration failure reached service/launchd/admission')
    monkeypatch.setattr(install, 'unload_job', forbidden)
    monkeypatch.setattr(install, 'install_launchd', forbidden)
    monkeypatch.setattr(install, 'prepare_upgrade_admission', forbidden)
    with pytest.raises(RuntimeError):
        install.perform_upgrade(target, rollback_snapshot=None, verify_candidate=forbidden, before_cutover=forbidden, scheduled_sources=sources)
    assert not (target / 'scheduled-backup.json').exists()
    assert not install.maintenance_record_path().exists()


def test_interrupted_component_write_never_selects_generation(scheduled, monkeypatch):
    target, sources = scheduled
    original = install.write_atomic
    def interrupt(path, raw, **kwargs):
        if path.name == 'storage.py':
            raise InterruptedError('planted publication interruption')
        original(path, raw, **kwargs)
    with monkeypatch.context() as patch:
        patch.setattr(install, 'write_atomic', interrupt)
        with pytest.raises(InterruptedError):
            install.prepare_scheduled_components(target, sources)
    assert not (target / 'scheduled-backup.json').exists()
    assert len(list((target / 'scheduled-backup').glob('*/lattice_backup.py'))) == 1
    selected = install.prepare_scheduled_components(target, sources)
    assert selected['home'].is_dir()


@pytest.mark.parametrize('name', ['storage.py', 'lattice_backup.py', 'operator.json'])
def test_installed_drift_refuses_before_launchctl(scheduled, monkeypatch, name):
    target, sources = scheduled
    selected = install.prepare_scheduled_components(target, sources)
    path = selected['home'] / name
    path.chmod(0o600)
    path.write_text('planted corruption')
    monkeypatch.setattr(install, 'sys', SimpleNamespace(**{**vars(sys), 'platform': 'darwin'}))
    monkeypatch.setattr(install, 'sync_file', os.fsync)
    with pytest.raises(RuntimeError, match='component identity differs'):
        install.install_launchd(target)
    assert not install.LAUNCH_AGENTS.exists()


def test_partial_launchd_handover_restores_exact_prior_schedule(scheduled, monkeypatch, tmp_path):
    target, sources = scheduled
    install.prepare_scheduled_components(target, sources)
    monkeypatch.setattr(install, 'PREVIOUS_LINK', tmp_path / 'previous')
    monkeypatch.setattr(install, 'SHIM', tmp_path / 'bin/lattice')
    install.SHIM.parent.mkdir()
    install.SHIM.write_bytes(b'exact prior synthetic shim')
    prior_target = tmp_path / 'prior'
    prior_target.mkdir()
    install.CURRENT_LINK.symlink_to(prior_target)
    install.LAUNCH_AGENTS.mkdir()
    prior_service = plistlib.dumps({'Label': install.SERVICE_LABEL, 'ProgramArguments': ['/synthetic/prior/service']})
    prior_backup = plistlib.dumps({'Label': install.BACKUP_LABEL, 'ProgramArguments': ['/synthetic/prior/python', '/synthetic/prior/wrapper']})
    service_path = install.LAUNCH_AGENTS / (install.SERVICE_LABEL + '.plist')
    backup_path = install.LAUNCH_AGENTS / (install.BACKUP_LABEL + '.plist')
    service_path.write_bytes(prior_service)
    backup_path.write_bytes(prior_backup)
    loaded = {install.SERVICE_LABEL, install.BACKUP_LABEL}
    bootstraps = []
    fail = [True]
    def launchctl(command, **kwargs):
        assert command[0] == 'launchctl'
        operation = command[1]
        if operation == 'print':
            return subprocess.CompletedProcess(command, 0 if command[2].split('/')[-1] in loaded else 1)
        if operation == 'bootout':
            loaded.discard(command[2].split('/')[-1])
        elif operation == 'bootstrap':
            payload = plistlib.loads(Path(command[3]).read_bytes())
            if payload['Label'] == install.SERVICE_LABEL and fail[0]:
                fail[0] = False
                return subprocess.CompletedProcess(command, 1, b'', b'planted handover interruption')
            loaded.add(payload['Label'])
            bootstraps.append(payload)
        return subprocess.CompletedProcess(command, 0)
    monkeypatch.setattr(install.subprocess, 'run', launchctl)
    monkeypatch.setattr(install, 'sys', SimpleNamespace(**{**vars(sys), 'platform': 'darwin'}))
    monkeypatch.setattr(install, 'sync_file', os.fsync)
    prior = install.capture_publication_state()
    with pytest.raises(RuntimeError, match='planted handover interruption'):
        install.install_launchd(target)
    assert bootstraps[0]['ProgramArguments'][0] == str(target / '.venv/bin/python')
    install.restore_publication_state(prior)
    assert install.capture_publication_state() == prior
    assert backup_path.read_bytes() == prior_backup
    assert bootstraps[-2]['ProgramArguments'] == ['/synthetic/prior/python', '/synthetic/prior/wrapper']


def test_scheduler_publication_keeps_the_interpreter_platform(scheduled, monkeypatch):
    monkeypatch.setattr(sys, 'platform', 'linux')
    test_exact_publication_and_real_plist_survive_source_mutation(scheduled, monkeypatch)
    assert sys.platform == 'linux'
