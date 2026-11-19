"""Operator duration survives the actual plist publication boundary.

Launchd, migration and readiness are doubles; emitted plist bytes are real.
No provider, service or timeout15 process fixture is started by these tests.
"""
from contextlib import nullcontext
import json
import os
from pathlib import Path
import plistlib
import sys
from types import SimpleNamespace

import pytest

from lattice.config import LatticeConfig
from ops import install as i


KEY = 'LATTICE_PROVIDER_EXECUTION_SECONDS'


def state(value=None, *, mode='paired'):
    env = {'UNRELATED_PRIVATE_SETTING': 'must-not-be-copied'}
    if value is not None:
        env[KEY] = value
    return i.PublicationState(None, None, None,
        i.FileState(plistlib.dumps({'EnvironmentVariables': env}), 0o644),
        None, False, False, publication_mode=mode)


@pytest.fixture
def publication(tmp_path, monkeypatch):
    for key, value in {'LAUNCH_AGENTS': tmp_path/'agents', 'LOG_ROOT': tmp_path/'logs',
                       'DEFAULT_DATA_ROOT': tmp_path/'data', 'CURRENT_LINK': tmp_path/'current'}.items():
        monkeypatch.setattr(i, key, value)
    monkeypatch.setattr(i, 'sys', SimpleNamespace(**{**vars(sys), 'platform': 'darwin'}))
    monkeypatch.setattr(i, 'sync_file', os.fsync)
    monkeypatch.setattr(i, 'required_binary', lambda _: Path('/fixture/outport'))
    monkeypatch.setattr(i, 'runtime_path', lambda: '/fixture/bin:/usr/bin')
    monkeypatch.setattr(i, 'scheduled_components', lambda target: {'home': target/'scheduled'})
    monkeypatch.setattr(i, 'verify_preserved_backup', lambda prior: None)
    monkeypatch.setattr(i, 'installed_runtime_version', lambda _: 'fixture')
    monkeypatch.setattr(i, 'migrate_database_for_publication', lambda *args, **kwargs: None)
    monkeypatch.setattr(i, 'install_links', lambda _: None)
    monkeypatch.setattr(i, 'verify_live_service', lambda *args, **kwargs: None)
    events = []

    def reload(label, path):
        # Inspect the bytes handed to the existing single reload, not a helper.
        events.append((label, plistlib.loads(path.read_bytes())))

    monkeypatch.setattr(i, 'reload_job', reload)
    return tmp_path/'new-runtime', events


def test_publication_fixture_preserves_the_actual_platform(tmp_path, monkeypatch):
    monkeypatch.setattr(sys, 'platform', 'linux')
    publication.__wrapped__(tmp_path, monkeypatch)
    assert sys.platform == 'linux'
    assert i.sys.platform == 'darwin'


@pytest.mark.parametrize('mode', ['paired', 'service-only-preserve-backup'])
@pytest.mark.parametrize('prior_value,explicit,expected', [
    (None, None, '900'),
    ('1800.50', None, '1800.50'),
    ('1800.50', '2700.25', '2700.25'),
    ('invalid-old-value', '900', '900'),
])
def test_publication_binds_selected_duration_without_second_reload(publication, mode, prior_value, explicit, expected, monkeypatch):
    target, events = publication
    monkeypatch.setenv(KEY, '7777')  # Ambient shell must not become service input.
    i.publish_runtime(target, prior=state(prior_value, mode=mode), provider_execution_seconds=explicit)
    service_events = [payload for label, payload in events if label == i.SERVICE_LABEL]
    assert len(service_events) == 1
    env = service_events[0]['EnvironmentVariables']
    assert env[KEY] == expected
    assert 'UNRELATED_PRIVATE_SETTING' not in env
    # Decode the exact emitted launchd environment through the runtime parser.
    monkeypatch.setenv(KEY, env[KEY])
    config = LatticeConfig.from_environment()
    assert config.provider_execution_seconds == float(expected)
    assert config.lease_seconds == 900
    backup_events = [payload for label, payload in events if label == i.BACKUP_LABEL]
    assert len(backup_events) == (1 if mode == 'paired' else 0)
    assert all(KEY not in payload['EnvironmentVariables'] for payload in backup_events)


def test_initial_publication_explicit_and_default(publication):
    target, events = publication
    prior = i.PublicationState(None, None, None, None, None, False, False)
    assert i.selected_provider_execution_seconds(None) == '900'
    i.publish_runtime(target, prior=prior, provider_execution_seconds='1200.125')
    service = next(payload for label, payload in events if label == i.SERVICE_LABEL)
    assert service['EnvironmentVariables'][KEY] == '1200.125'


def test_direct_install_preserves_existing_plist(publication):
    target, events = publication
    i.LAUNCH_AGENTS.mkdir()
    path = i.LAUNCH_AGENTS/(i.SERVICE_LABEL+'.plist')
    path.write_bytes(state('1440.75').service_plist.content)
    i.install_launchd(target)
    service = next(payload for label, payload in events if label == i.SERVICE_LABEL)
    assert service['EnvironmentVariables'][KEY] == '1440.75'


@pytest.mark.parametrize('raw', ['0', '-1', 'nan', 'inf', '-inf', '1e999', '', 'forever'])
def test_invalid_cli_duration_refuses_before_maintenance(monkeypatch, raw, capsys):
    monkeypatch.setattr(sys, 'argv', ['install.py', '--provider-execution-seconds='+raw])
    monkeypatch.setattr(i, 'maintenance_lock', lambda: pytest.fail('invalid input reached maintenance'))
    with pytest.raises(SystemExit) as error:
        i.main()
    assert error.value.code == 2
    assert 'finite and positive' in capsys.readouterr().err


@pytest.mark.parametrize('raw', ['nan', '0', 1800, True])
def test_invalid_preserved_duration_refuses_before_migration(publication, monkeypatch, raw):
    target, events = publication
    monkeypatch.setattr(i, 'migrate_database_for_publication', lambda *a, **kw: pytest.fail('invalid setting reached migration'))
    with pytest.raises(i.argparse.ArgumentTypeError, match='finite and positive'):
        i.publish_runtime(target, prior=state(raw))
    assert events == []
    assert not i.LAUNCH_AGENTS.exists()


@pytest.mark.parametrize('arguments,expected', [([], None), (['--provider-execution-seconds', '1500.125'], '1500.125')])
def test_main_threads_explicit_input_into_upgrade(monkeypatch, tmp_path, arguments, expected):
    monkeypatch.setattr(sys, 'argv', ['install.py', *arguments])
    monkeypatch.setattr(i, 'maintenance_lock', nullcontext)
    monkeypatch.setattr(i, 'cancellation_scope', nullcontext)
    monkeypatch.setattr(i, 'recover_maintenance', lambda **kw: False)
    monkeypatch.setattr(i, 'selected_scheduled_sources', lambda *a: 'fixture-schedule')
    monkeypatch.setattr(i, 'preflight_upgrade_schema', lambda *a, **kw: None)
    monkeypatch.setattr(i, 'verify_source', lambda: 'fixture-revision')
    monkeypatch.setattr(i, 'migrate_legacy_data', lambda _: None)
    monkeypatch.setattr(i, 'install_runtime', lambda _: tmp_path/'runtime')
    seen = []
    monkeypatch.setattr(i, 'perform_upgrade', lambda target, **kw: seen.append(kw))
    i.main()
    assert len(seen) == 1
    assert seen[0]['provider_execution_seconds'] == expected


def test_recovery_cannot_silently_select_a_new_duration(monkeypatch, capsys):
    monkeypatch.setattr(sys, 'argv', ['install.py', '--recover', '--provider-execution-seconds', '1200'])
    monkeypatch.setattr(i, 'maintenance_lock', lambda: pytest.fail('conflicting recovery mutated state'))
    with pytest.raises(SystemExit) as error:
        i.main()
    assert error.value.code == 2
    assert 'cannot be used with --recover' in capsys.readouterr().err


def test_preparation_wrapper_threads_duration(monkeypatch, tmp_path):
    seen = []
    monkeypatch.setattr(i, '_perform_upgrade', lambda target, **kw: seen.append(kw))
    i.perform_upgrade(tmp_path/'target', rollback_snapshot=None, verify_candidate=lambda *_: None,
                      before_cutover=lambda: None, provider_execution_seconds='1800.5')
    assert seen[0]['provider_execution_seconds'] == '1800.5'


def test_restricted_preparation_binds_duration_and_refuses_changed_resume(monkeypatch, tmp_path):
    from ops import installer_local_rollback as local
    target = tmp_path/'candidate'
    target.mkdir()
    (tmp_path/'lattice').mkdir()
    (target/'runtime.json').write_text(json.dumps({'module_locations': {'lattice': str(tmp_path/'lattice')}, 'source_trees': {}}))
    (target/'scheduled-backup.json').write_text('{}')
    home = tmp_path/'preparation'
    home.mkdir()
    prior = state('1800.50')
    retained = {'phase': 'local-preparing', 'target': str(target), 'prior': i.encode_publication_state(prior), 'local_rollback': str(home)}
    monkeypatch.setattr(i, 'capture_publication_state', lambda: prior)
    monkeypatch.setattr(i, 'read_maintenance_record', lambda: retained)
    monkeypatch.setattr(i, 'recover_maintenance', lambda **kw: None)
    monkeypatch.setattr(i, 'preflight_candidate_imports', lambda _: None)
    monkeypatch.setattr(i, 'prepare_scheduled_components', lambda *a: {'files': {}, 'home': target})
    monkeypatch.setattr(i, 'installed_tree_inventories', lambda _: {})
    monkeypatch.setattr(i, 'verify_candidate_workflow_packs', lambda _: None)
    monkeypatch.setattr(local, 'check_candidate_profiles', lambda *a, **kw: [])

    class Inputs:
        def __init__(self, **kw): pass
        def file(self, path): pass
        def tree(self, path): pass
        def close(self): pass

    monkeypatch.setattr(i, 'QualifiedInputs', Inputs)
    class StopBeforeCutover(RuntimeError): pass
    def stop(): raise StopBeforeCutover('fixture stops before hold/stop/publication')
    kwargs = dict(historical_snapshot=None, before_cutover=stop, scheduled_sources=None)
    with pytest.raises(StopBeforeCutover):
        i._perform_restricted_upgrade(target, **kwargs)
    assert json.loads((home/'binding.json').read_bytes())['provider_execution_seconds'] == '1800.50'
    original = (home/'binding.json').read_bytes()
    with pytest.raises(i.MaintenanceRecoveryRefused, match='exact inputs changed'):
        i._perform_restricted_upgrade(target, provider_execution_seconds='1200', **kwargs)
    assert (home/'binding.json').read_bytes() == original
