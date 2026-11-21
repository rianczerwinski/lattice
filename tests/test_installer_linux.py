"""Native installer Linux controls; real files/records, a systemd transport double.

These checks do not qualify production migration or native Linux publication.
The old service must remain recoverable without a fabricated runtime manifest.
"""
from contextlib import nullcontext
import hashlib
import json
from pathlib import Path
import shutil
import sqlite3
import sys
from types import SimpleNamespace

import pytest

from ops import install as i, installer_linux as linux
from ops.systemd_service import PROPERTIES, Refused, UserService
from test_restricted_upgrade import predecessor, rows
from test_migration_permit import candidate


class Manager:
    def __init__(self, path):
        self.path, self.calls = path, []
        self.props = dict.fromkeys(PROPERTIES, '')
        self.props.update(Id=path.name, LoadState='loaded', ActiveState='active',
                          SubState='running', FragmentPath=str(path), UnitFileState='enabled',
                          NeedDaemonReload='no', MainPID='41', InvocationID='original',
                          KillMode='control-group', Transient='no', Type='simple',
                          ControlGroup='/user.slice/fixture.service')
        self.fail_start = False

    def __call__(self, args):
        self.calls.append(args)
        if args[0] == 'show':
            return '\n'.join(key + '=' + value for key, value in self.props.items())
        if args[0] == 'daemon-reload':
            self.props['NeedDaemonReload'] = 'no'
        elif args[0] == 'stop':
            # Native systemd retains a failed result after stop. Clearing it is
            # a separate per-unit operation, not implicit successful shutdown.
            active, substate = ('failed', 'failed') if self.props['ActiveState'] == 'failed' else ('inactive', 'dead')
            self.props.update(ActiveState=active, SubState=substate, MainPID='0', InvocationID='', ControlGroup='')
        elif args[0] == 'reset-failed':
            self.props.update(ActiveState='inactive', SubState='dead')
        elif args[0] == 'start':
            if self.fail_start:
                raise RuntimeError('planted start failure')
            self.props.update(ActiveState='active', SubState='running', MainPID='52',
                              InvocationID='replacement', ControlGroup='/user.slice/fixture.service')
        return ''


@pytest.fixture
def deployment(tmp_path, monkeypatch):
    root = tmp_path.resolve()
    for name, value in dict(DEFAULT_DATA_ROOT=root/'data', VERSIONS_ROOT=root/'versions',
                            CURRENT_LINK=root/'current', PREVIOUS_LINK=root/'previous',
                            SHIM=root/'shim', LOG_ROOT=root/'logs', AXISVI_ROOT=root/'axis').items():
        monkeypatch.setattr(i, name, value)
    i.DEFAULT_DATA_ROOT.mkdir()
    source = root/'source'
    (source/'lattice').mkdir(parents=True)
    (source/'lattice/__about__.py').write_bytes(b'__version__ = "0.3.1"\n')
    interpreter = source/'python'
    interpreter.write_bytes(b'synthetic interpreter; never executed')
    unit = root/'fixture.service'
    unit.write_bytes(b'[Service]\nType=simple\nExecStart=/fixture/python -m lattice.cli serve --port 9010\n')
    unit.chmod(0o640)
    config = dict(data_root=str(i.DEFAULT_DATA_ROOT), axisvi_root=str(i.AXISVI_ROOT),
                  log_root=str(i.LOG_ROOT), unit=unit.name, source_root=str(source),
                  source_python=str(interpreter), source_unit_sha256=hashlib.sha256(unit.read_bytes()).hexdigest(), port=9010)
    config_path = root/'deployment.json'
    config_path.write_text(json.dumps(config))
    monkeypatch.setattr(i, 'LINUX_DEPLOYMENT', config)
    monkeypatch.setattr(i, 'LINUX_DEPLOYMENT_PATH', config_path)
    monkeypatch.setattr(i, 'git_revision', lambda _: 'a'*40)
    monkeypatch.setattr(i, 'required_binary', lambda _: Path('/fixture/outport'))
    monkeypatch.setattr(i, 'runtime_path', lambda: '/fixture:/usr/bin:/bin')
    manager = Manager(unit)
    host = UserService(unit.name, unit_root=root, command=manager, group_empty=lambda _: True)
    monkeypatch.setattr(linux, 'service', lambda _: host)
    monkeypatch.setattr(linux, 'verify_running_source', lambda config, observed: '1200')
    prior = i.capture_publication_state(publication_mode=linux.MODE)
    target = i.VERSIONS_ROOT/'0.3.1-aaaaaaaaaaaa'
    target.mkdir(parents=True)
    return SimpleNamespace(root=root, source=source, host=host, manager=manager,
                           prior=prior, target=target, config=config, unit=unit)


def record(d, phase='stopped'):
    return i.write_maintenance_record(phase=phase, prior=d.prior, snapshot=None,
                                      target=d.target, target_version='0.3.1')


def test_source_predecessor_roundtrip_has_no_managed_manifest(deployment):
    d = deployment
    assert d.prior.current_target is None and d.prior.service_plist is None
    assert not (d.source/'runtime.json').exists()
    assert i.decode_publication_state(i.encode_publication_state(d.prior)) == d.prior
    saved = record(d)
    assert saved['contract_version'] == linux.CONTRACT
    assert saved['recovery_entrypoint']['command'][-3:] == ['--linux-deployment', str(i.LINUX_DEPLOYMENT_PATH), '--recover']
    assert i.read_maintenance_record() == saved
    assert i.publication_provider_seconds(d.prior) == '1200'


def test_native_recover_entry_uses_explicit_cloud_root_without_rebuild(deployment, monkeypatch):
    d = deployment
    saved = record(d)
    monkeypatch.setattr(i, 'sys', SimpleNamespace(**{**vars(sys), 'platform': 'linux'}))
    monkeypatch.setattr('lattice.outport.resolve_lattice_service', lambda _: SimpleNamespace(port=9010))
    monkeypatch.setattr(sys, 'argv', saved['recovery_entrypoint']['command'][2:])
    monkeypatch.setattr(i, 'install_runtime', lambda *_: pytest.fail('recovery rebuilt a runtime'))
    monkeypatch.setattr(i, 'selected_scheduled_sources', lambda *_: pytest.fail('recovery selected backup changes'))
    seen = []
    monkeypatch.setattr(i, 'verify_live_service', lambda runtime, version, **_: seen.append((runtime, version)))
    i.main()
    assert seen and all(value == ('source', '0.3.1') for value in seen)
    assert i.DEFAULT_DATA_ROOT == Path(d.config['data_root'])
    assert not i.maintenance_record_path().exists()
    assert not any(call[0] in ('start', 'stop') for call in d.manager.calls)


@pytest.mark.parametrize('wrong', ['contract', 'mixed-platform', 'unit', 'source', 'entrypoint', 'config'])
def test_corrupt_or_changed_recovery_inputs_refuse_before_host_mutation(deployment, wrong):
    d = deployment
    saved = record(d)
    if wrong == 'contract':
        saved['contract_version'] = i.SERVICE_ONLY_MAINTENANCE_CONTRACT
    elif wrong == 'mixed-platform':
        saved['prior']['current_target'] = str(d.source)
    elif wrong == 'unit':
        saved['prior']['linux']['unit_file']['content_b64'] = 'd3Jvbmc='
    elif wrong == 'source':
        (d.source/'lattice/__about__.py').write_bytes(b'__version__ = "0.3.2"\n')
    elif wrong == 'entrypoint':
        saved['recovery_entrypoint']['command'][-1] = '--not-recover'
    else:
        i.LINUX_DEPLOYMENT_PATH.write_text('{}')
    raw = json.dumps(saved).encode()
    i.maintenance_record_path().write_bytes(raw)
    before = list(d.manager.calls)
    with pytest.raises((RuntimeError, ValueError)):
        i.recover_maintenance()
    assert d.manager.calls == before
    assert i.maintenance_record_path().read_bytes() == raw


def test_stop_publish_restore_exact_controls_and_no_backup_touch(deployment, monkeypatch):
    d = deployment
    original = d.unit.read_bytes()
    monkeypatch.setattr(i, 'unload_job', lambda _: pytest.fail('launchd reached'))
    monkeypatch.setattr(i, 'install_launchd', lambda *_a, **_k: pytest.fail('launchd reached'))
    record(d)
    i.stop_publication_jobs(d.prior)
    record(d, 'launching')
    linux.publish(i, d.target, d.prior, '1200')
    candidate = d.unit.read_bytes()
    assert candidate != original
    assert b'LATTICE_RUNTIME_ID=0.3.1-aaaaaaaaaaaa' in candidate
    assert b'LATTICE_HOST=127.0.0.1' in candidate
    assert d.manager.props['ActiveState'] == 'active'
    i.CURRENT_LINK.symlink_to(d.target)
    i.SHIM.write_bytes(b'candidate shim')
    record(d, 'restored')
    i.restore_publication_state(d.prior)
    assert d.unit.read_bytes() == original and d.unit.stat().st_mode & 0o777 == 0o640
    assert d.manager.props['UnitFileState'] == 'enabled'
    assert d.manager.props['ActiveState'] == 'active'
    assert not i.CURRENT_LINK.exists() and not i.SHIM.exists()
    assert i.recapture_publication_state(d.prior) == d.prior
    assert all('backup' not in ' '.join(call) for call in d.manager.calls)


def test_interruption_after_unit_replace_before_reload_is_recoverable(deployment):
    d = deployment
    original = d.unit.read_bytes()
    record(d)
    i.stop_publication_jobs(d.prior)
    saved = record(d, 'launching')
    candidate = i.FileState(linux.render(i, d.target, d.prior, '1200'), 0o644)
    saved['linux_candidate_unit'] = i._encode_file_state(candidate)
    i.maintenance_record_path().write_text(json.dumps(saved))
    i.write_atomic(d.unit, candidate.content, mode=candidate.mode)
    d.manager.props['NeedDaemonReload'] = 'yes'
    i.restore_publication_state(i.decode_publication_state(saved['prior']))
    assert d.unit.read_bytes() == original
    assert d.manager.props['ActiveState'] == 'active'


def test_fresh_recovery_settles_owned_pending_reload_after_database_restore(deployment, monkeypatch):
    d = deployment
    original = d.unit.read_bytes()
    record(d)
    i.stop_publication_jobs(d.prior)
    saved = record(d, 'restored')
    candidate = i.FileState(linux.render(i, d.target, d.prior, '1200'), 0o644)
    saved['linux_candidate_unit'] = i._encode_file_state(candidate)
    i.maintenance_record_path().write_text(json.dumps(saved))
    i.write_atomic(d.unit, candidate.content, mode=candidate.mode)
    d.manager.props['NeedDaemonReload'] = 'yes'
    monkeypatch.setattr(i, 'upgrade_quiescence', nullcontext)
    monkeypatch.setattr(i, 'restore_upgrade_database', lambda *_: pytest.fail('restored database replayed'))
    monkeypatch.setattr(i, 'verify_live_service', lambda *_a, **_k: None)
    assert i.recover_maintenance()
    assert d.unit.read_bytes() == original
    assert d.manager.props['ActiveState'] == 'active'
    assert not i.maintenance_record_path().exists()


@pytest.mark.parametrize('drift', ['definition', 'enablement'])
def test_unowned_changes_refuse_without_reload_or_signal(deployment, drift):
    d = deployment
    record(d)
    if drift == 'definition':
        d.unit.write_bytes(b'other operator configuration')
    else:
        d.manager.props['UnitFileState'] = 'disabled'
    before = len(d.manager.calls)
    with pytest.raises(Refused, match='unowned'):
        i.stop_publication_jobs(d.prior)
    assert all(call[0] == 'show' for call in d.manager.calls[before:])


def test_failed_candidate_start_keeps_recovery_controls(deployment):
    d = deployment
    original = d.unit.read_bytes()
    record(d)
    i.stop_publication_jobs(d.prior)
    record(d, 'launching')
    d.manager.fail_start = True
    with pytest.raises(RuntimeError, match='planted'):
        linux.publish(i, d.target, d.prior, '1200')
    assert i.read_maintenance_record()['linux_candidate_unit']
    d.manager.fail_start = False
    i.restore_publication_state(d.prior)
    assert d.unit.read_bytes() == original


@pytest.mark.parametrize('active,substate', [('failed', 'failed'), ('activating', 'auto-restart')])
def test_failed_or_restarting_candidate_can_reach_recovery_boundary(deployment, active, substate):
    d = deployment
    record(d)
    d.manager.props.update(ActiveState=active, SubState=substate, MainPID='0')
    i.stop_publication_jobs(d.prior)
    assert (d.manager.props['ActiveState'], d.manager.props['MainPID']) == ('inactive', '0')
    assert any(call[0] == 'stop' for call in d.manager.calls)


def test_failed_marker_cannot_be_cleared_over_surviving_descendants(deployment):
    d = deployment
    record(d)
    d.manager.props.update(ActiveState='failed', SubState='failed', MainPID='0')
    d.host.group_empty = lambda group: not group
    with pytest.raises(Refused, match='descendants'):
        i.stop_publication_jobs(d.prior)
    assert not any(call[0] == 'reset-failed' for call in d.manager.calls)


def test_real_late_database_append_blocks_rollback_before_linux_stop(deployment, monkeypatch):
    d = deployment
    database = i.DEFAULT_DATA_ROOT/'lattice.sqlite3'
    with sqlite3.connect(database) as db:
        db.execute('CREATE TABLE events(seq INTEGER PRIMARY KEY, content TEXT)')
        db.execute('INSERT INTO events VALUES(1, "before")')
    baseline = i.append_stream_heads(database)
    record(d, 'launching')
    with sqlite3.connect(database) as db:
        db.execute('INSERT INTO events VALUES(2, "accepted after start")')
    monkeypatch.setattr(i, 'upgrade_quiescence', nullcontext)
    before = list(d.manager.calls)
    with pytest.raises(i.MaintenanceRecoveryRefused, match='admitted work'):
        i.protected_rollback(prior=d.prior, snapshot=d.root/'unused', target=d.target,
                             started=True, baseline_heads=baseline, record=True, exclude_writers=False)
    assert d.manager.calls == before
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT content FROM events ORDER BY seq').fetchall() == [('before',), ('accepted after start',)]
    assert i.read_maintenance_record()['refusal']


def test_native_publish_dispatches_linux_after_migration_and_before_health(deployment, monkeypatch):
    d = deployment
    record(d)
    i.stop_publication_jobs(d.prior)
    events = []
    monkeypatch.setattr(i, 'installed_runtime_version', lambda _: '0.3.1')
    monkeypatch.setattr(i, 'migrate_database_for_publication', lambda *_a, **_k: events.append('migrate'))
    monkeypatch.setattr(i, 'install_links', lambda _: events.append('links'))
    monkeypatch.setattr(i, 'install_launchd', lambda *_a, **_k: pytest.fail('wrong platform'))
    def health(*_a, **_k):
        assert d.manager.props['ActiveState'] == 'active'
        assert d.unit.read_bytes() != i._decode_file_state(d.prior.linux['unit_file']).content
        events.append('health')
    monkeypatch.setattr(i, 'verify_live_service', health)
    i.publish_runtime(d.target, prior=d.prior, record=True)
    assert events == ['migrate', 'links', 'health']
    assert not i.maintenance_record_path().exists()


def test_linux_publication_without_record_refuses_before_migration(deployment, monkeypatch):
    d = deployment
    monkeypatch.setattr(i, 'installed_runtime_version', lambda _: '0.3.1')
    monkeypatch.setattr(i, 'migrate_database_for_publication', lambda *_a, **_k: pytest.fail('migration before retained record'))
    before = list(d.manager.calls)
    with pytest.raises(i.MaintenanceRecoveryRefused, match='before migration'):
        i.publish_runtime(d.target, prior=d.prior, record=False)
    assert d.manager.calls == before


@pytest.mark.parametrize('value', ['/tmp/a b', '/tmp/%n', '/tmp/$USER', '/tmp/a\nEnvironment=OTHER', '"quoted"'])
def test_systemd_substitution_is_not_accepted_as_literal_configuration(value):
    with pytest.raises(ValueError, match='literal'):
        linux.literal(value)


@pytest.mark.parametrize('outcome', ['success', 'startup-refused', 'accepted-work'])
def test_restricted_native_transaction_with_real_history_and_linux_controls(deployment, predecessor, candidate, monkeypatch, outcome):
    from lattice import LatticeStore
    from lattice.contracts import ProjectCreate
    d = deployment
    root = predecessor.config.data_root
    monkeypatch.setattr(i, 'DEFAULT_DATA_ROOT', root)
    d.config['data_root'] = str(root)
    i.LINUX_DEPLOYMENT_PATH.write_text(json.dumps(d.config))
    d.prior = i.capture_publication_state(publication_mode=linux.MODE)
    shutil.copytree(i.SOURCE_ROOT/'workflow_packs', candidate/'package/workflow_packs')
    monkeypatch.setattr(i, 'installed_runtime_version', lambda _: '0.3.1')
    monkeypatch.setattr(i, 'prepare_scheduled_components', lambda *_: pytest.fail('unowned backup mutation'))
    monkeypatch.setattr(i, 'install_launchd', lambda *_a, **_k: pytest.fail('wrong platform'))
    old = rows(predecessor)
    original_unit = d.unit.read_bytes()
    started = []
    original_start = d.host.start
    def start(expected):
        result = original_start(expected)
        if b'LATTICE_RUNTIME_ID=candidate' in d.unit.read_bytes():
            started.append('candidate')
            if outcome == 'accepted-work':
                LatticeStore(predecessor.config).create_project(ProjectCreate(title='accepted on new runtime'))
        return result
    monkeypatch.setattr(d.host, 'start', start)
    def health(runtime, version, **kwargs):
        assert version == '0.3.1'
        if runtime == 'candidate' and outcome != 'success':
            raise RuntimeError('planted candidate health refusal')
        assert d.manager.props['ActiveState'] == 'active'
    monkeypatch.setattr(i, 'verify_live_service', health)
    def execute():
        return i.perform_upgrade(candidate, rollback_snapshot=None,
                                 verify_candidate=i.default_candidate_verification,
                                 before_cutover=lambda: None, publication_mode=linux.MODE)
    if outcome == 'success':
        execute()
        assert rows(predecessor)['external_operations'] == old['external_operations']
        assert i.CURRENT_LINK.resolve() == candidate
        assert not i.maintenance_record_path().exists()
    else:
        with pytest.raises(BaseException, match='planted candidate health refusal|restricted upgrade and recovery failed'):
            execute()
        if outcome == 'startup-refused':
            assert rows(predecessor) == old
            assert d.unit.read_bytes() == original_unit
            assert not i.CURRENT_LINK.exists()
            assert not i.maintenance_record_path().exists()
        else:
            with sqlite3.connect(root/'lattice.sqlite3') as db:
                assert db.execute("SELECT title FROM projects WHERE title='accepted on new runtime'").fetchone()
            assert i.read_maintenance_record()['phase'] == 'launching'
            assert b'LATTICE_RUNTIME_ID=candidate' in d.unit.read_bytes()
    assert started == ['candidate']
