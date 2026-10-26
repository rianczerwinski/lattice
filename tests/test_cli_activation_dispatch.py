"""Actual normal CLI dispatch, bound wrapper and real inherited volume lease."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import shlex
import sys

import pytest

from lattice import cli
from lattice.scheduled_settings import resolve
from test_snapshot_active import provider


def installed(tmp_path, root, monkeypatch, *, package_root=None):
    target = tmp_path / 'runtime'
    home = target / 'scheduled-backup' / 'generation'
    home.mkdir(parents=True)
    (target / '.venv/bin').mkdir(parents=True)
    interpreter = target / '.venv/bin/python'
    interpreter.write_text('#!/bin/sh\nexec ' + shlex.quote(sys.executable) + ' "$@"\n')
    interpreter.chmod(0o755)
    (target / 'runtime.json').write_text('{}')
    (target / 'lattice').symlink_to((package_root or Path(__file__).resolve().parents[1]) / 'lattice', target_is_directory=True)
    fixture = Path(__file__).parent / 'fixtures/scheduled_storage'
    for name in ('lattice_backup.py', 'storage.py'):
        shutil.copyfile(fixture / name, home / name)
    # Isolate shared storage bookkeeping and reduce only its free-space policy.
    path = home / 'storage.py'
    path.write_text(path.read_text().replace("STATE = Path.home() / 'Library/Application Support/AXISVI/storage'", f'STATE = Path({str(tmp_path / "storage-state")!r})').replace('OPERATING_RESERVE = 10 * 1024**3', 'OPERATING_RESERVE = 0'))
    config = dict(contract_version='BackupOperator/1.0', source=str(root), control_root=str(tmp_path / 'jobs'), reason='manual', worker_limits={'wall_seconds':30,'poll_seconds':0.05,'terminate_seconds':0.1}, capture_limits={'deadline_seconds':30,'min_free_bytes':0,'checkpoint_files':1}, max_age_seconds=3600,volume_reservation_required=True)
    (home / 'operator.json').write_text(json.dumps(config))
    digest = lambda p: hashlib.sha256(p.read_bytes()).hexdigest()
    receipt = dict(contract_version='LatticeScheduledComponents/1.0',runtime=str(target),data_root=str(root),generation='generation',runtime_manifest_sha256=digest(target/'runtime.json'),interpreter_sha256=digest(target/'.venv/bin/python'),files={n:digest(home/n) for n in ('lattice_backup.py','storage.py','operator.json')})
    (target / 'scheduled-backup.json').write_text(json.dumps(receipt))
    monkeypatch.setenv('PYTHONPATH', str(Path(__file__).resolve().parents[1]))
    monkeypatch.setenv('LATTICE_DATA_DIR', str(root))
    return target, home


def test_normal_backup_actual_wrapper_active_capture(lattice_env, tmp_path, monkeypatch, capsys):
    provider(lattice_env)
    root = lattice_env['config'].data_root
    target, home = installed(tmp_path, root, monkeypatch)
    monkeypatch.setattr(cli.LatticeConfig,'from_environment',lambda:lattice_env['config'])
    def forbidden(*a, **k):
        raise AssertionError('legacy capture reached')
    monkeypatch.setattr(cli,'create_snapshot',forbidden)
    with pytest.raises(SystemExit) as stopped:
        cli.main(['backup','--runtime',str(target),'--json'])
    assert stopped.value.code == 0
    result = json.loads(capsys.readouterr().out)
    assert result['state'] == 'complete'
    assert result['artifact_id']
    assert Path(result['snapshot']).is_dir()
    assert result['publication']['independent_validation']['result']['capture_verified'] is True
    assert list((tmp_path / 'storage-state/reservations').rglob('*.json'))
    with pytest.raises(SystemExit) as stopped:
        cli.main(['backup','--runtime',str(target),'--action','status','--job',result['job_id'],'--json'])
    assert stopped.value.code == 0
    assert json.loads(capsys.readouterr().out)['state'] == 'complete'


def test_resolver_bound_and_source_absent(tmp_path, monkeypatch):
    root = tmp_path / 'absent-source'
    target, home = installed(tmp_path, root, monkeypatch)
    assert resolve(target,data_root=root).configuration == home/'operator.json'
    path = home/'operator.json'
    value=json.loads(path.read_bytes()); value['reason']='changed configuration'
    path.write_text(json.dumps(value))
    with pytest.raises(RuntimeError,match='identity differs'):
        resolve(target,data_root=root)


def test_normal_backup_refuses_legacy_resource_flags(lattice_env, monkeypatch):
    monkeypatch.setattr(cli.LatticeConfig,'from_environment',lambda:lattice_env['config'])
    args=cli.parser().parse_args(['backup','--to','/any/path'])
    with pytest.raises(ValueError, match='backup-legacy'):
        args.handler(args)


def test_explicit_restore_limits_without_original_source(lattice_env, tmp_path, monkeypatch, capsys):
    import importlib
    import lattice
    from lattice import snapshot
    from lattice.snapshot_index import SnapshotResourceRefusal
    verifier = importlib.import_module('lattice.snapshot_verification')
    # Prior operator-test teardown must leave both import paths consistent.
    assert lattice.snapshot_verification is verifier
    provider(lattice_env, empty=True)
    saved = snapshot.create_online_snapshot(lattice_env['config'].data_root, reason='limits')
    saved = saved.rename(tmp_path/'captured')
    lattice_env['config'].data_root.rename(tmp_path/'offline-original')
    assert not lattice_env['config'].data_root.exists()
    _, home = installed(tmp_path, tmp_path/'missing-original', monkeypatch)
    path=home/'operator.json'
    config=json.loads(path.read_bytes())
    config['row_limits']={'document_bytes':20*1024*1024,'row_bytes':128*1024}
    path.write_text(json.dumps(config))
    monkeypatch.setattr(cli.LatticeConfig,'from_environment',lambda:lattice_env['config'])
    seen=[]
    for name in ('verify_snapshot_v5','verify_historical_restore'):
        original=getattr(verifier,name)
        def check(*a,_original=original,**k):
            seen.append(k.get('limits', verifier.ValidationLimits()).document_bytes)
            return _original(*a,**k)
        monkeypatch.setattr(verifier,name,check)
    args=cli.parser().parse_args(['restore',str(saved),'--to',str(tmp_path/'recovered'),'--operator-config',str(path),'--json'])
    assert args.handler(args)==0
    assert seen==[20*1024*1024,20*1024*1024]
    result = json.loads(capsys.readouterr().out)
    assert result['validation']['restore_verified'] is True
    assert result['artifact_id'] == json.loads((saved/'snapshot.json').read_bytes())['generated_object']['artifact_id']
    assert (tmp_path/'recovered/acceptance/historical-restore.json').is_file()

    # A real configured refusal must precede destination publication. Successful
    # routing alone cannot establish that an explicit budget is enforced.
    config['row_limits']['document_bytes'] = 1
    path.write_text(json.dumps(config))
    args.to = str(tmp_path/'over-budget')
    with pytest.raises(SnapshotResourceRefusal, match='document exceeds byte limit'):
        args.handler(args)
    assert not (tmp_path/'over-budget').exists()
    assert seen==[20*1024*1024,20*1024*1024]


from test_snapshot_legacy_readers import legacy


def test_large_inline_legacy_uses_canonical_reader(legacy, tmp_path, monkeypatch):
    from lattice.canonical import canonical_bytes
    config,root,manifest,_,_=legacy
    manifest['padding']='x'*(2*1024*1024)
    (root/'snapshot.json').write_bytes(canonical_bytes(manifest))
    monkeypatch.setattr(cli.LatticeConfig,'from_environment',lambda:config)
    args=cli.parser().parse_args(['restore',str(root),'--to',str(tmp_path/'large-inline-restored'),'--json'])
    assert args.handler(args)==0


@pytest.mark.parametrize('reason', ['pre-upgrade', 'pre-runtime-upgrade'])
def test_installer_reason_and_overwritten_status(lattice_env, tmp_path, monkeypatch, capsys, reason):
    provider(lattice_env, empty=True)
    root = lattice_env['config'].data_root
    target, home = installed(tmp_path, root, monkeypatch)
    monkeypatch.setattr(cli.LatticeConfig, 'from_environment', lambda: lattice_env['config'])
    monkeypatch.setattr(cli, 'create_snapshot', lambda *a, **k: pytest.fail('legacy capture reached'))
    original_config = (home/'operator.json').read_bytes()
    # A competing caller writes after this main returns, before CLI consumption.
    path = home/'lattice_backup.py'
    path.write_text(path.read_text() + "\n_original_main = main\ndef main(*, result_out=None):\n    code = _original_main(result_out=result_out)\n    storage.atomic_json(storage.STATE/'lattice-backup.json', {'phase':'failed','job':{'job_id':'other-call'}})\n    return code\n")
    rebind(target, home)
    with pytest.raises(SystemExit) as stopped:
        cli.main(['backup', '--reason', reason, '--json', '--runtime', str(target)])
    assert stopped.value.code == 0
    result = json.loads(capsys.readouterr().out)
    request = json.loads((tmp_path/'jobs'/result['job_id']/'request.json').read_bytes())
    assert request['reason'] == reason
    assert json.loads((Path(result['snapshot'])/'snapshot.json').read_bytes())['reason'] == reason
    assert request['consumer']['configuration'] == json.loads(original_config)
    assert (home/'operator.json').read_bytes() == original_config
    assert request['limits']['wall_seconds'] == 30
    assert request['consumer']['configuration']['volume_reservation_required'] is True
    assert result['request_sha256'] == hashlib.sha256((tmp_path/'jobs'/result['job_id']/'request.json').read_bytes()).hexdigest()
    assert json.loads((tmp_path/'storage-state/lattice-backup.json').read_bytes())['job']['job_id'] == 'other-call'


def rebind(target, home):
    path = target/'scheduled-backup.json'
    receipt = json.loads(path.read_bytes())
    receipt['files'] = {name:hashlib.sha256((home/name).read_bytes()).hexdigest() for name in receipt['files']}
    path.write_text(json.dumps(receipt))


def test_deferral_cannot_borrow_global_success(lattice_env, tmp_path, monkeypatch):
    provider(lattice_env, empty=True)
    target, home = installed(tmp_path, lattice_env['config'].data_root, monkeypatch)
    monkeypatch.setattr(cli.LatticeConfig, 'from_environment', lambda: lattice_env['config'])
    path = home/'storage.py'
    path.write_text(path.read_text().replace('OPERATING_RESERVE = 0', 'OPERATING_RESERVE = 10**30'))
    prior = {'phase':'complete','protection':{'status':'protected'},'job':{'job_id':'prior-call','state':'complete','publication':{'path':'/prior','artifact_id':'prior','independent_validation':{'result':{'capture_verified':True}}}}}
    path = home/'lattice_backup.py'
    path.write_text(path.read_text() + "\n_original_main = main\ndef main(*, result_out=None):\n    storage.atomic_json(storage.STATE/'lattice-backup.json', " + repr(prior) + ")\n    code = _original_main(result_out=result_out)\n    storage.atomic_json(storage.STATE/'lattice-backup.json', " + repr(prior) + ")\n    return code\n")
    rebind(target, home)
    args = cli.parser().parse_args(['backup','--runtime',str(target),'--json'])
    with pytest.raises(RuntimeError, match='did not publish.*deferred-space'):
        args.handler(args)
    assert json.loads((tmp_path/'storage-state/lattice-backup.json').read_bytes()) == prior
