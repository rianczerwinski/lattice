"""Disposable daemon rings preserve history and stay on explicit private paths.

Only the logging subprocess runs: launchd, app construction and server startup
are replaced at their boundaries. No sockets, native jobs or providers start.
"""
import json
import os
from pathlib import Path
import plistlib
import subprocess
import sys
from types import SimpleNamespace

import pytest

from lattice import cli
from lattice.config import LatticeConfig
from ops import install


LOGGING_CHILD = r'''
import json, logging, sys
from logging.handlers import RotatingFileHandler
import uvicorn
config = json.load(sys.stdin)
uvicorn.Config('unused:app', log_config=config, workers=1)
access = logging.getLogger('uvicorn.access')
diagnostic = logging.getLogger('uvicorn.error')
assert len(access.handlers) == 1
assert isinstance(access.handlers[0], RotatingFileHandler)
assert isinstance(logging.getLogger('uvicorn').handlers[0], RotatingFileHandler)
if sys.argv[1] == 'rollover':
    pad = 'x' * (3 * 1024 * 1024)
    for index in range(6):
        access.info('%s - "%s %s HTTP/%s" %d', 'private-client', 'GET', '/access-%d:%s' % (index, pad), '1.1', 200)
    assert not diagnostic.handlers
    for index in range(6):
        diagnostic.info('diagnostic-%d:%s', index, pad)
else:
    access.info('%s - "%s %s HTTP/%s" %d', 'private-client', 'GET', '/unique-access', '1.1', 200)
    diagnostic.warning('unique-diagnostic')
    logging.getLogger('lattice.policy').warning('unique-root-diagnostic')
logging.shutdown()
'''


def emit(config, mode):
    result = subprocess.run([sys.executable, '-B', '-c', LOGGING_CHILD, mode],
                            input=json.dumps(config).encode(), capture_output=True, timeout=20)
    assert result.returncode == 0, result.stderr.decode()
    assert result.stdout == result.stderr == b''


def fake_server(monkeypatch, tmp_path):
    config = LatticeConfig(data_root=tmp_path/'data', port=9010, axisvi_root=None)
    monkeypatch.setattr(cli.LatticeConfig, 'from_environment', lambda: config)
    monkeypatch.setattr(cli, '_effective_config', lambda config, **kwargs: (config, None))
    app = object()
    monkeypatch.setattr(cli, 'create_app', lambda _: app)
    calls = []
    monkeypatch.setattr(cli.uvicorn, 'run', lambda value, **kwargs: calls.append((value, kwargs)))
    return calls


def test_actual_rollover_expires_only_new_diagnostics_and_keeps_streams_independent(tmp_path):
    logs = tmp_path/'logs'
    history = logs/'history'/'20261111T000000'
    history.mkdir(parents=True)
    retained = [logs/'service.stdout.log', logs/'service.stderr.log', history/'service.stdout.log']
    for path in retained:
        path.write_bytes(b'original-history-never-in-ring\n')
    before = {path: path.read_bytes() for path in retained}
    config = cli._service_log_config(logs)
    assert all(handler['maxBytes'] == 5 * 1024 * 1024 and handler['backupCount'] == 3
               for handler in config['handlers'].values())
    emit(config, 'rollover')
    for filename, marker in [('service.access.log', b'access-'), ('service.diagnostic.log', b'diagnostic-')]:
        paths = [logs/(filename+suffix) for suffix in ['', '.1', '.2', '.3']]
        assert sorted(p.name for p in logs.glob(filename+'*')) == sorted(p.name for p in paths)
        for path, index in zip(paths, [5, 4, 3, 2]):
            raw = path.read_bytes()
            assert raw.count(marker + str(index).encode() + b':') == 1
            assert raw.count(b'\n') == 1
            assert b'\x1b[' not in raw
            assert path.stat().st_size < 5 * 1024 * 1024
            assert (b'diagnostic-' if marker == b'access-' else b'/access-') not in raw
    assert {path: path.read_bytes() for path in retained} == before


def test_records_are_not_duplicated_to_streams_or_other_ring(tmp_path):
    config = cli._service_log_config(tmp_path/'logs')
    emit(config, 'one')
    access = (tmp_path/'logs/service.access.log').read_text()
    diagnostic = (tmp_path/'logs/service.diagnostic.log').read_text()
    assert access.count('unique-access') == 1
    assert 'diagnostic' not in access
    assert diagnostic.count('unique-diagnostic') == 1
    assert diagnostic.count('unique-root-diagnostic') == 1
    assert 'unique-access' not in diagnostic


def test_cli_threads_explicit_directory_without_mutating_uvicorn_defaults(tmp_path, monkeypatch):
    calls = fake_server(monkeypatch, tmp_path)
    defaults = json.dumps(cli.uvicorn.config.LOGGING_CONFIG, sort_keys=True)
    logs = tmp_path/'private'/'logs'
    with pytest.raises(SystemExit) as result:
        cli.main(['serve', '--port', '9010', '--log-directory', str(logs), '--log-level', 'debug'])
    assert result.value.code == 0
    assert len(calls) == 1
    options = calls[0][1]
    assert options['log_level'] == 'debug' and options['workers'] == 1 and options['access_log'] is True
    assert {Path(handler['filename']).parent for handler in options['log_config']['handlers'].values()} == {logs}
    assert json.dumps(cli.uvicorn.config.LOGGING_CONFIG, sort_keys=True) == defaults


def test_cli_without_directory_keeps_console_even_with_ambient_installed_identity(tmp_path, monkeypatch):
    calls = fake_server(monkeypatch, tmp_path)
    monkeypatch.setenv('LATTICE_RUNTIME_ID', 'installed-identity-is-not-a-log-path')
    monkeypatch.setenv('WEB_CONCURRENCY', '8')
    with pytest.raises(SystemExit) as result:
        cli.main(['serve', '--port', '9010'])
    assert result.value.code == 0
    options = calls[0][1]
    assert options['log_config'] is cli.uvicorn.config.LOGGING_CONFIG
    assert options['workers'] == 1
    assert {h['stream'] for h in options['log_config']['handlers'].values()} == {'ext://sys.stdout', 'ext://sys.stderr'}
    assert not (tmp_path/'logs').exists()


@pytest.mark.parametrize('preserve_backup', [False, True])
def test_installer_publishes_private_log_root_through_actual_cli(tmp_path, monkeypatch, preserve_backup):
    logs = tmp_path/'private-logs'
    agents = tmp_path/'agents'
    for name, value in dict(LOG_ROOT=logs, LAUNCH_AGENTS=agents, CURRENT_LINK=tmp_path/'current',
                            DEFAULT_DATA_ROOT=tmp_path/'data', AXISVI_ROOT=tmp_path/'axis').items():
        monkeypatch.setattr(install, name, value)
    monkeypatch.setattr(install, 'sys', SimpleNamespace(**{**vars(sys), 'platform': 'darwin'}))
    monkeypatch.setattr(install, 'sync_file', os.fsync)
    monkeypatch.setattr(install, 'required_binary', lambda _: Path('/fixture/outport'))
    monkeypatch.setattr(install, 'runtime_path', lambda: '/usr/bin:/bin')
    monkeypatch.setattr(install, 'scheduled_components', lambda target: {'home': target/'schedule'})
    monkeypatch.setattr(install, 'verify_preserved_backup', lambda prior: None)
    reloads = []
    monkeypatch.setattr(install, 'reload_job', lambda label, path: reloads.append((label, plistlib.loads(path.read_bytes()))))
    prior = install.PublicationState(None, None, None, None, None, False, False,
        publication_mode='service-only-preserve-backup') if preserve_backup else None
    install.install_launchd(tmp_path/'candidate', preserved=prior, provider_execution_seconds='900')
    service = next(payload for label, payload in reloads if label == install.SERVICE_LABEL)
    assert service['ProgramArguments'][1:] == ['serve', '--log-directory', str(logs)]
    assert service['StandardOutPath'] == str(logs/'service.stdout.log')
    assert service['StandardErrorPath'] == str(logs/'service.stderr.log')
    assert len(reloads) == (1 if preserve_backup else 2)
    for label, payload in reloads:
        if label == install.BACKUP_LABEL:
            assert '--log-directory' not in payload['ProgramArguments']
    calls = fake_server(monkeypatch, tmp_path)
    with pytest.raises(SystemExit) as result:
        cli.main(service['ProgramArguments'][1:])
    assert result.value.code == 0
    assert {Path(h['filename']).parent for h in calls[0][1]['log_config']['handlers'].values()} == {logs}


def test_unusable_log_directory_refuses_before_server_start(tmp_path, monkeypatch, capsys):
    calls = fake_server(monkeypatch, tmp_path)
    blocked = tmp_path/'not-a-directory'
    blocked.write_bytes(b'retain-me')
    with pytest.raises(SystemExit) as result:
        cli.main(['serve', '--port', '9010', '--log-directory', str(blocked)])
    assert result.value.code == 1
    assert 'lattice:' in capsys.readouterr().err
    assert calls == [] and blocked.read_bytes() == b'retain-me'


def test_existing_isolated_restore_launch_retains_private_console_capture(tmp_path, monkeypatch):
    from ops import qualify_restore
    captured = []
    def popen(command, **kwargs):
        captured.append((command, kwargs))
        return object()
    monkeypatch.setattr(qualify_restore.subprocess, 'Popen', popen)
    qualify_restore._server(tmp_path/'installed-lattice', {'LATTICE_RUNTIME_ID': 'private'}, 9010, tmp_path)
    command, options = captured[0]
    assert '--log-directory' not in command
    assert options['stdout'].name == str(tmp_path/'restored-service.stdout')
    assert options['stderr'].name == str(tmp_path/'restored-service.stderr')
    assert options['env']['LATTICE_HOST'] == '127.0.0.1'
    calls = fake_server(monkeypatch, tmp_path)
    with pytest.raises(SystemExit) as result:
        cli.main(command[1:])
    assert result.value.code == 0
    assert calls[0][1]['log_config'] is cli.uvicorn.config.LOGGING_CONFIG


def test_installer_logging_keeps_the_interpreter_platform(tmp_path, monkeypatch):
    monkeypatch.setattr(sys, 'platform', 'linux')
    test_installer_publishes_private_log_root_through_actual_cli(tmp_path, monkeypatch, True)
    assert sys.platform == 'linux'
