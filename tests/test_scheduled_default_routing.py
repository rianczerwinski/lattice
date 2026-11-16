"""Installed selection and operator routing; no backup/native/service execution."""
import hashlib
import json
from pathlib import Path
import plistlib
from types import SimpleNamespace

import pytest

from lattice import scheduled_settings as settings


JOB = 'a' * 32


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def runtime(target, root):
    home = target / 'scheduled-backup/generation'
    home.mkdir(parents=True)
    (target / '.venv/bin').mkdir(parents=True)
    (target / '.venv/bin/python').write_bytes(b'not executable: routing identity only')
    (target / 'runtime.json').write_text(json.dumps({'runtime_id': target.name}))
    for name in ('lattice_backup.py', 'storage.py'):
        (home / name).write_text('not executable: ' + target.name + '/' + name)
    operator = dict(contract_version='BackupOperator/1.0', source=str(root),
        control_root=str(target / 'jobs'), reason=target.name,
        worker_limits={'wall_seconds': 30}, capture_limits={'deadline_seconds': 30},
        max_age_seconds=3600, volume_reservation_required=True)
    (home / 'operator.json').write_text(json.dumps(operator))
    receipt = dict(contract_version='LatticeScheduledComponents/1.0', runtime=str(target),
        data_root=str(root), generation='generation',
        runtime_manifest_sha256=digest(target / 'runtime.json'),
        interpreter_sha256=digest(target / '.venv/bin/python'),
        files={name: digest(home / name) for name in ('lattice_backup.py', 'storage.py', 'operator.json')})
    (target / 'scheduled-backup.json').write_text(json.dumps(receipt))
    return target


def plist(target, root):
    home = target / 'scheduled-backup/generation'
    return dict(Label='com.axisvi.lattice.backup',
        ProgramArguments=[str(target / '.venv/bin/python'), str(home / 'lattice_backup.py'),
                          '--data-root', str(root), '--operator-config', str(home / 'operator.json')],
        WorkingDirectory=str(target), EnvironmentVariables={'LATTICE_DATA_DIR': str(root),
            'LATTICE_RUNTIME_ID': target.name, 'PATH': '/usr/bin:/bin:/usr/sbin:/sbin'})


@pytest.fixture
def installation(tmp_path, monkeypatch):
    root = tmp_path / 'data'
    old = runtime(root / 'runtime/versions/old', root)
    new = runtime(root / 'runtime/versions/new', root)
    current = root / 'runtime/current'
    current.symlink_to(new)
    user = tmp_path / 'user'
    path = user / 'Library/LaunchAgents/com.axisvi.lattice.backup.plist'
    path.parent.mkdir(parents=True)
    path.write_bytes(plistlib.dumps(plist(old, root)))
    monkeypatch.setattr(Path, 'home', staticmethod(lambda: user))
    monkeypatch.setattr(settings.sys, 'platform', 'darwin')
    monkeypatch.setattr(settings.sys, 'prefix', str(new / '.venv'))
    monkeypatch.setattr(settings, 'user_data_root', lambda: root)
    return SimpleNamespace(root=root, old=old, new=new, current=current, path=path)


def request(selected, *, source=None):
    path = Path(selected.operator['control_root']) / JOB / 'request.json'
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({'job_id': JOB, 'source': str(source or selected.operator['source'])}))
    return path


def test_service_selection_and_paired_promotion_follow_only_backup_plist(installation):
    f = installation
    assert settings.resolve(data_root=f.root).runtime == f.old
    # A service-only rollback changes current, without changing backup authority.
    f.current.rename(f.current.with_name('new-service-selection'))
    f.current.symlink_to(f.old)
    assert settings.resolve(data_root=f.root).runtime == f.old
    f.path.write_bytes(plistlib.dumps(plist(f.new, f.root)))
    assert settings.resolve(data_root=f.root).runtime == f.new
    f.path.write_bytes(plistlib.dumps(plist(f.old, f.root)))
    assert settings.resolve(data_root=f.root).runtime == f.old


def test_explicit_runtime_bypasses_broken_installation(installation):
    f = installation
    f.path.write_bytes(b'malformed installation')
    assert settings.resolve(f.new, data_root=f.root).runtime == f.new


def test_lexical_venv_interpreter_may_resolve_outside_runtime(installation, tmp_path):
    f = installation
    interpreter = f.old / '.venv/bin/python'
    framework = tmp_path / 'framework-python'
    interpreter.rename(framework)
    interpreter.symlink_to(framework)
    assert settings.resolve(data_root=f.root).runtime == f.old


def test_nonmac_keeps_executing_receipt_selection(installation, monkeypatch):
    f = installation
    f.path.write_bytes(b'unrelated macOS installation')
    monkeypatch.setattr(settings.sys, 'platform', 'linux')
    assert settings.resolve(data_root=f.root).runtime == f.new


def test_service_marker_makes_missing_backup_an_error(installation, tmp_path, monkeypatch):
    f = installation
    f.current.rename(f.current.with_name('retained-current'))
    f.path.rename(f.path.with_suffix('.retained'))
    standalone = runtime(tmp_path / 'standalone', f.root)
    monkeypatch.setattr(settings.sys, 'prefix', str(standalone / '.venv'))
    (f.path.parent / 'com.axisvi.lattice.plist').write_bytes(b'installed service marker')
    with pytest.raises(OSError):
        settings.resolve(data_root=f.root)


@pytest.mark.parametrize('damage', ['missing', 'dangling', 'malformed', 'label', 'program',
    'arguments', 'wrapper', 'configuration', 'data-root', 'environment', 'cwd', 'current',
    'pending', 'component', 'receipt'])
def test_broken_managed_installation_never_falls_back(installation, damage):
    f = installation
    payload = plist(f.old, f.root)
    if damage in {'missing', 'dangling'}:
        f.path.rename(f.path.with_suffix('.retained'))
        if damage == 'dangling':
            f.path.symlink_to(f.path.with_suffix('.absent'))
    elif damage == 'malformed':
        f.path.write_bytes(b'<plist><dict>')
    elif damage == 'pending':
        (f.old / '.pending').write_bytes(b'not committed')
    elif damage == 'component':
        (f.old / 'scheduled-backup/generation/storage.py').write_bytes(b'changed')
    elif damage == 'receipt':
        (f.old / 'scheduled-backup.json').write_text('{}')
    else:
        if damage == 'label':
            payload['Label'] = 'unrelated'
        elif damage == 'program':
            payload['Program'] = '/unbound/python'
        elif damage == 'arguments':
            payload['ProgramArguments'].append('--unbound')
        elif damage == 'wrapper':
            payload['ProgramArguments'][1] = str(f.new / 'scheduled-backup/generation/lattice_backup.py')
        elif damage == 'configuration':
            payload['ProgramArguments'][5] = str(f.new / 'scheduled-backup/generation/operator.json')
        elif damage == 'data-root':
            payload['ProgramArguments'][3] = str(f.root / 'foreign')
        elif damage == 'environment':
            payload['EnvironmentVariables']['LATTICE_RUNTIME_ID'] = 'new'
        elif damage == 'cwd':
            payload['WorkingDirectory'] = str(f.new)
        elif damage == 'current':
            payload['ProgramArguments'][0] = str(f.current / '.venv/bin/python')
        f.path.write_bytes(plistlib.dumps(payload))
    with pytest.raises((OSError, ValueError, RuntimeError, KeyError)):
        settings.resolve(data_root=f.root)


def test_read_race_rejects_mixed_generation(installation, monkeypatch):
    f = installation
    original = settings.configuration
    reached = []
    def change(path):
        result = original(path)
        reached.append(path)
        f.path.write_bytes(plistlib.dumps(plist(f.new, f.root)))
        return result
    monkeypatch.setattr(settings, 'configuration', change)
    with pytest.raises(RuntimeError, match='selection changed'):
        settings.resolve(data_root=f.root)
    assert reached == [f.old / 'scheduled-backup/generation/operator.json']


def test_standalone_alternate_root_ignores_personal_installation(installation, tmp_path, monkeypatch):
    f = installation
    other = tmp_path / 'alternate'
    target = runtime(tmp_path / 'standalone', other)
    f.path.write_bytes(b'malformed unrelated installation')
    monkeypatch.setattr(settings.sys, 'prefix', str(target / '.venv'))
    assert settings.resolve(data_root=other).runtime == target
    with pytest.raises(RuntimeError, match='identity differs'):
        settings.resolve(data_root=f.root / 'wrong-source')


def test_alternate_managed_root_must_match_its_plist(installation, tmp_path, monkeypatch):
    other = tmp_path / 'alternate'
    target = runtime(other / 'runtime/versions/alternate', other)
    (other / 'runtime/current').symlink_to(target)
    monkeypatch.setattr(settings.sys, 'prefix', str(target / '.venv'))
    with pytest.raises(RuntimeError, match='this data root'):
        settings.resolve(data_root=other)
    installation.path.write_bytes(plistlib.dumps(plist(target, other)))
    assert settings.resolve(data_root=other).runtime == target


def test_staged_versions_alone_keep_standalone_behavior(tmp_path, monkeypatch):
    root = tmp_path / 'data'
    runtime(root / 'runtime/versions/staged', root)
    target = runtime(tmp_path / 'standalone', root)
    monkeypatch.setattr(settings.sys, 'platform', 'darwin')
    monkeypatch.setattr(settings.sys, 'prefix', str(target / '.venv'))
    monkeypatch.setattr(settings, 'user_data_root', lambda: root)
    monkeypatch.setattr(Path, 'home', staticmethod(lambda: tmp_path / 'user'))
    assert settings.resolve(data_root=root).runtime == target


@pytest.mark.parametrize('action', ['status', 'cancel', 'protection'])
def test_normal_cli_controls_execute_selected_package(installation, monkeypatch, action):
    from lattice import cli, backup_operator
    f = installation
    selected = settings.resolve(data_root=f.root)
    path = request(selected)
    monkeypatch.setattr(cli.LatticeConfig, 'from_environment', lambda: cli.LatticeConfig(data_root=f.root, axisvi_root=None))
    monkeypatch.setattr(backup_operator, 'protection', lambda *a, **k: pytest.fail('executing service verifier used'))
    calls = []
    expected = ({'status': 'protected', 'latest_verified_publication': {'source': str(f.root)}}
                if action == 'protection' else {'state': 'prepared', 'job_id': JOB, 'request': str(path)})
    def run(argv, **kwargs):
        calls.append((argv, kwargs))
        assert argv[:5] == [str(f.old / '.venv/bin/python'), '-B', '-m', 'lattice.backup_operator', action]
        assert kwargs['cwd'] == f.old
        assert kwargs['env']['LATTICE_RUNTIME_ID'] == 'old'
        assert 'PYTHONPATH' not in kwargs['env']
        return SimpleNamespace(returncode=0, stdout=json.dumps(expected), stderr='')
    monkeypatch.setattr(settings.subprocess, 'run', run)
    if action == 'protection':
        assert cli._backup_status(cli.LatticeConfig(data_root=f.root, axisvi_root=None)) == expected
    else:
        args = cli.parser().parse_args(['backup', '--action', action, '--job', JOB, '--json'])
        assert args.handler(args) == 0
    assert len(calls) == 1
    assert calls[0][0][5:7] == ['--control-root', str(f.old / 'jobs')]


@pytest.mark.parametrize('resume', [False, True])
def test_default_start_resume_launches_selected_wrapper(installation, monkeypatch, resume):
    from lattice import cli
    f = installation
    monkeypatch.setattr(cli.LatticeConfig, 'from_environment', lambda: cli.LatticeConfig(data_root=f.root, axisvi_root=None))
    class Reached(Exception):
        pass
    def launch(argv, **kwargs):
        assert argv[0] == str(f.old / '.venv/bin/python')
        assert argv[4] == str(f.old / 'scheduled-backup/generation')
        assert ('--resume-job' in argv) == resume
        if resume:
            assert argv[-2:] == ['--resume-job', JOB]
        assert kwargs['cwd'] == f.old
        raise Reached  # No wrapper, worker or publication is simulated/executed.
    monkeypatch.setattr(cli.subprocess, 'run', launch)
    args = cli.parser().parse_args(['backup', *(['--resume-job', JOB] if resume else [])])
    with pytest.raises(Reached):
        args.handler(args)


@pytest.mark.parametrize('fault', ['nonzero', 'empty', 'array', 'failed-object', 'foreign-source'])
def test_operator_failure_cannot_become_empty_success(installation, monkeypatch, fault):
    selected = settings.resolve(data_root=installation.root)
    value = {'status': 'protected', 'latest_verified_publication': {'source': str(installation.root)}}
    if fault == 'foreign-source':
        value['latest_verified_publication']['source'] = '/foreign'
    if fault == 'array':
        value = []
    if fault == 'failed-object':
        value = {'state': 'failed', 'message': 'not protection'}
    result = SimpleNamespace(returncode=1 if fault == 'nonzero' else 0,
        stdout='' if fault == 'empty' else json.dumps(value), stderr='planted operator failure')
    monkeypatch.setattr(settings.subprocess, 'run', lambda *a, **k: result)
    with pytest.raises((RuntimeError, ValueError)):
        settings.control(selected, 'protection')


def test_foreign_request_refuses_before_cancel_and_wrong_result_refuses(installation, monkeypatch):
    selected = settings.resolve(data_root=installation.root)
    path = request(selected, source='/foreign')
    monkeypatch.setattr(settings.subprocess, 'run', lambda *a, **k: pytest.fail('cancelled foreign source'))
    with pytest.raises(RuntimeError, match='source/job'):
        settings.control(selected, 'cancel', job=JOB)
    path.write_text(json.dumps({'job_id': JOB, 'source': selected.operator['source']}))
    monkeypatch.setattr(settings.subprocess, 'run', lambda *a, **k: SimpleNamespace(returncode=0,
        stdout=json.dumps({'state': 'prepared', 'job_id': 'b' * 32, 'request': str(path)}), stderr=''))
    with pytest.raises(RuntimeError, match='job/request'):
        settings.control(selected, 'status', job=JOB)


def test_restore_settings_retirement_and_installer_reuse_same_default(installation, monkeypatch):
    from lattice.backup_recovery import settings as recovery_settings
    from lattice.payload_retirement import installed_configuration
    from ops import install
    f = installation
    selected = settings.resolve(data_root=f.root)
    assert recovery_settings(data_root=f.root) == selected.operator
    assert recovery_settings(data_root=f.root, runtime=f.new)['reason'] == 'new'
    assert installed_configuration(f.root) == selected.operator
    monkeypatch.setattr(install, 'DEFAULT_DATA_ROOT', f.root)
    monkeypatch.setattr(install, 'CURRENT_LINK', f.current)
    sources = install.selected_scheduled_sources(None, None, None)
    assert sources.wrapper == selected.wrapper
    # Candidate qualification keeps its explicit target, independent of default.
    assert install.scheduled_components(f.new)['runtime'] == str(f.new)


def test_explicit_recovery_configuration_does_not_need_installed_plist(installation):
    from lattice.backup_recovery import settings as recovery_settings
    f = installation
    f.path.write_bytes(b'broken installation')
    config = f.new / 'scheduled-backup/generation/operator.json'
    assert recovery_settings(data_root=f.root, operator_config=config)['reason'] == 'new'


def test_default_cli_restore_receives_retained_backup_settings(installation, monkeypatch, tmp_path):
    from lattice import cli, backup_recovery
    f = installation
    monkeypatch.setattr(cli.LatticeConfig, 'from_environment', lambda: cli.LatticeConfig(data_root=f.root, axisvi_root=None))
    class Reached(Exception):
        pass
    def limits(operator):
        assert operator['reason'] == 'old'
        assert operator['control_root'] == str(f.old / 'jobs')
        raise Reached  # Stop before discovery, native I/O or destination creation.
    monkeypatch.setattr(backup_recovery, 'limits', limits)
    destination = tmp_path / 'detached'
    args = cli.parser().parse_args(['restore', '--to', str(destination)])
    with pytest.raises(Reached):
        args.handler(args)
    assert not destination.exists()


@pytest.mark.parametrize('kind', ['filesystem', 'native', 'native-failure'])
def test_upgrade_dispatch_and_result_share_one_backup_selection(installation, monkeypatch, kind):
    from dataclasses import replace
    import subprocess
    from ops import install
    from lattice import snapshot
    f = installation
    (f.new / '.venv/bin/lattice').touch()
    selected = settings.resolve(data_root=f.root)
    if kind.startswith('native'):
        selected = replace(selected, operator={**selected.operator, 'backend': {'kind': 'restic-online-v1'}})
    resolutions = []
    def resolve(*args, **kwargs):
        resolutions.append((args, kwargs))
        assert len(resolutions) == 1, 'producer selection must survive until interpretation'
        return selected
    monkeypatch.setattr(settings, 'resolve', resolve)
    monkeypatch.setattr(install, 'CURRENT_LINK', f.current)
    monkeypatch.setattr(install, 'DEFAULT_DATA_ROOT', f.root)
    monkeypatch.setattr(snapshot, 'create_online_snapshot', lambda *a, **k: pytest.fail('native failure downgraded to legacy capture'))
    saved = f.old / 'jobs/generations/exact-returned'
    saved.mkdir(parents=True)
    manifest = {'contract_version': 'LatticeBackup/5.0', 'generated_object': {'artifact_id': 'planted'},
                'generation_binding': {'source': str(f.root)}, 'database': {'sha256': 'db'}}
    raw = json.dumps(manifest).encode()
    (saved / 'snapshot.json').write_bytes(raw)
    proof = {'capture_verified': True, 'manifest_sha256': hashlib.sha256(raw).hexdigest(),
             'snapshot_artifact_id': 'planted', 'database_sha256': 'db'}
    response = {'state': 'complete', 'job_id': JOB, 'artifact_id': 'planted', 'snapshot': str(saved),
                'publication': {'job_id': JOB, 'artifact_id': 'planted', 'path': str(saved),
                                'source': str(f.root), 'manifest_sha256': proof['manifest_sha256'],
                                'independent_validation': {'result': proof}}}
    if kind == 'native':
        response['snapshot'] = 'restic:' + '1' * 64
        def materialize(returned, home, *, selected):
            assert returned == response and selected.runtime == f.old
            return saved
        monkeypatch.setattr(install, '_materialize_native_rollback', materialize)
    def run(argv, **kwargs):
        assert argv == [str(f.current / '.venv/bin/lattice'), 'backup', '--reason',
                        'pre-runtime-upgrade', '--json', '--runtime', str(f.old)]
        # A later promotion must not retarget result interpretation or fallback.
        f.path.write_bytes(plistlib.dumps(plist(f.new, f.root)))
        if kind == 'native-failure':
            raise RuntimeError('canonical JSON exceeds structural nodes')
        return subprocess.CompletedProcess(argv, 0, json.dumps(response).encode())
    monkeypatch.setattr(install, 'run', run)
    if kind == 'native-failure':
        with pytest.raises(RuntimeError, match='structural nodes'):
            install.backup_before_upgrade()
    else:
        assert install.backup_before_upgrade() == saved
    assert len(resolutions) == 1
