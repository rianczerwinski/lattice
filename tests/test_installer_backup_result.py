"""Installer consumes its native result, never a latest-directory observation."""
import hashlib
import json
from pathlib import Path
import shlex
import subprocess
import sys

import pytest

from ops import install
from test_cli_activation_dispatch import installed, rebind
from test_migration_permit import candidate, setup


@pytest.fixture
def worker_result(tmp_path, monkeypatch):
    root = tmp_path / 'data'
    root.mkdir()
    target, home = installed(tmp_path, root, monkeypatch)
    monkeypatch.setattr(sys, 'prefix', str(target / '.venv'))
    cli = target / '.venv/bin/lattice'
    cli.touch()
    monkeypatch.setattr(install, 'CURRENT_LINK', target)
    monkeypatch.setattr(install, 'DEFAULT_DATA_ROOT', root)
    # Exercise configured placement rather than a hard-coded production path.
    config = json.loads((home / 'operator.json').read_bytes())
    config['control_root'] = str(root / 'backup-control/production')
    (home / 'operator.json').write_text(json.dumps(config))
    rebind(target, home)
    saved = Path(config['control_root']) / 'generations/exact-returned'
    saved.mkdir(parents=True)
    manifest = {'contract_version': 'LatticeBackup/5.0',
                'generated_object': {'artifact_id': 'planted-artifact'},
                'generation_binding': {'source': str(root)},
                'database': {'sha256': 'planted-database'}}
    raw = json.dumps(manifest).encode()
    (saved / 'snapshot.json').write_bytes(raw)
    digest = hashlib.sha256(raw).hexdigest()
    publication = {'path': str(saved), 'artifact_id': 'planted-artifact',
                   'manifest_sha256': digest, 'source': str(root), 'job_id': 'a' * 32,
                   'independent_validation': {'result': {'capture_verified': True,
                       'manifest_sha256': digest, 'snapshot_artifact_id': 'planted-artifact',
                       'database_sha256': 'planted-database'}}}
    result = {'snapshot': str(saved), 'artifact_id': 'planted-artifact', 'job_id': 'a' * 32,
              'state': 'complete', 'publication': publication}
    calls = []
    def native(argv, **kwargs):
        calls.append((argv, kwargs))
        return subprocess.CompletedProcess(argv, 0, json.dumps(result).encode())
    monkeypatch.setattr(install, 'run', native)
    return root, target, home, saved, result, calls


def test_installer_uses_exact_completed_worker_result(worker_result):
    root, target, _home, saved, _result, calls = worker_result
    # A competing newer generation and shared status never select our result.
    other = saved.parent / 'zz-newer-unrelated'
    other.mkdir()
    (other / 'snapshot.json').write_text('{}')
    (saved.parent.parent / 'active.json').write_text('{"job_id":"other"}')
    assert install.backup_before_upgrade() == saved
    assert calls == [([str(target / '.venv/bin/lattice'), 'backup', '--reason',
                      'pre-runtime-upgrade', '--json', '--runtime', str(target)], {'capture': True})]
    assert not (root / 'backups').exists()


@pytest.mark.parametrize('fault', [
    'incomplete', 'failed', 'no-publication', 'no-validation', 'false-validation',
    'wrong-source', 'wrong-job', 'wrong-path', 'outside-root', 'hidden', 'redirected',
    'wrong-artifact', 'manifest-changed', 'proof-manifest', 'proof-artifact',
    'proof-database', 'missing-manifest', 'missing-snapshot', 'legacy-downgrade',
    'resolver-binding',
])
def test_installer_rejects_invalid_worker_result(worker_result, fault):
    root, _target, home, saved, result, _calls = worker_result
    publication = result['publication']
    if fault in {'incomplete', 'failed'}:
        result['state'] = 'running' if fault == 'incomplete' else 'failed'
    elif fault == 'no-publication':
        result.pop('publication')
    elif fault == 'no-validation':
        publication.pop('independent_validation')
    elif fault == 'false-validation':
        publication['independent_validation']['result']['capture_verified'] = False
    elif fault == 'wrong-source':
        publication['source'] = str(root / 'other')
    elif fault == 'wrong-job':
        publication['job_id'] = 'b' * 32
    elif fault == 'wrong-path':
        other = saved.parent / 'other'
        other.mkdir()
        publication['path'] = str(other)
    elif fault in {'outside-root', 'hidden', 'redirected'}:
        other = (root / 'backups/legacy-looking' if fault == 'outside-root'
                 else saved.parent / ('.unfinished' if fault == 'hidden' else 'alias'))
        if fault == 'redirected':
            other.symlink_to(saved, target_is_directory=True)
        else:
            other.mkdir(parents=True)
            (other / 'snapshot.json').write_bytes((saved / 'snapshot.json').read_bytes())
        result['snapshot'] = publication['path'] = str(other)
    elif fault == 'wrong-artifact':
        result['artifact_id'] = 'another-artifact'
    elif fault == 'manifest-changed':
        (saved / 'snapshot.json').write_text('{}')
    elif fault.startswith('proof-'):
        key = {'proof-manifest': 'manifest_sha256', 'proof-artifact': 'snapshot_artifact_id',
               'proof-database': 'database_sha256'}[fault]
        publication['independent_validation']['result'][key] = 'different'
    elif fault == 'missing-manifest':
        # Point at an existing incomplete directory; retain all fixture evidence.
        incomplete = saved.parent / 'incomplete'
        incomplete.mkdir()
        result['snapshot'] = publication['path'] = str(incomplete)
    elif fault == 'missing-snapshot':
        result['snapshot'] = str(saved.parent / 'absent')
    elif fault == 'legacy-downgrade':
        result.clear()
        result['snapshot'] = str(saved)
    elif fault == 'resolver-binding':
        (home / 'operator.json').write_text('{}')
    with pytest.raises((RuntimeError, OSError, ValueError), match='backup|snapshot|scheduled'):
        install.backup_before_upgrade()


def test_installer_accepts_legacy_result_only_in_legacy_root(tmp_path, monkeypatch):
    root = tmp_path / 'data'
    target = tmp_path / 'prior'
    (target / '.venv/bin').mkdir(parents=True)
    (target / '.venv/bin/lattice').touch()
    saved = root / 'backups/legacy'
    saved.mkdir(parents=True)
    monkeypatch.setattr(install, 'DEFAULT_DATA_ROOT', root)
    monkeypatch.setattr(install, 'CURRENT_LINK', target)
    result = {'snapshot': str(saved), 'artifact_id': 'legacy-artifact', 'state_digest': 'legacy-state'}
    monkeypatch.setattr(install, 'run', lambda argv, **kwargs:
                        subprocess.CompletedProcess(argv, 0, json.dumps(result).encode()))
    assert install.backup_before_upgrade() == saved
    result['snapshot'] = str(target)
    with pytest.raises(RuntimeError, match='canonical backup root'):
        install.backup_before_upgrade()


def native_runtime(tmp_path, root, monkeypatch):
    target, _home = installed(tmp_path, root, monkeypatch)
    monkeypatch.setattr(sys, 'prefix', str(target / '.venv'))
    command = target / '.venv/bin/lattice'
    command.write_text('#!/bin/sh\nexec ' + shlex.quote(sys.executable)
                       + ' -B -m lattice.cli "$@"\n')
    command.chmod(0o755)
    monkeypatch.setattr(install, 'CURRENT_LINK', target)
    monkeypatch.setattr(install, 'DEFAULT_DATA_ROOT', root)
    return target


def test_installer_native_wrapper_result_reaches_later_currentness_gate(lattice_env, tmp_path, monkeypatch):
    """Real CLI, resolver, wrapper, worker and independent publication verifier."""
    root = lattice_env['config'].data_root
    native_runtime(tmp_path, root, monkeypatch)
    saved = install.backup_before_upgrade()
    assert saved.parent == tmp_path / 'jobs/generations'
    manifest = json.loads((saved / 'snapshot.json').read_bytes())
    assert manifest['reason'] == 'pre-runtime-upgrade'
    assert manifest['generation_binding']['source'] == str(root)
    # This is a current toy-schema capture, not real predecessor qualification.
    install.verify_rollback_snapshot_current(saved)
    from lattice.contracts import ProjectCreate
    lattice_env['store'].create_project(ProjectCreate(title='after the returned recovery point'))
    with pytest.raises(install.RollbackSnapshotStale, match='stale|differ'):
        install.verify_rollback_snapshot_current(saved)


def test_normal_upgrade_without_explicit_snapshot_uses_native_worker(setup, tmp_path, monkeypatch):
    from test_installer_publication import Endpoint, publication_seams, run_upgrade
    env, target = setup
    root = env['config'].data_root
    native_runtime(tmp_path, root, monkeypatch)
    _prior, actions = publication_seams(monkeypatch, target)
    client = Endpoint(env['store'], target)
    monkeypatch.setattr(install, 'installer_maintenance_client', lambda: client)
    observed = []
    real_verify = install.verify_candidate_backup
    def verify(candidate, saved):
        assert saved.parent == tmp_path / 'jobs/generations'
        assert client.maintenance_status()['phase'] == 'frozen'
        assert not actions
        real_verify(candidate, saved)
        observed.append(saved)
    run_upgrade(target, verify)
    assert len(observed) == 1
    assert [v['action'] for v in client.requests] == ['drain', 'freeze', 'release']
    assert client.maintenance_status()['phase'] == 'serving'
    assert not install.maintenance_record_path().exists()
    assert any(action[0] == 'start' for action in actions)


@pytest.mark.parametrize('failure', ['wrapper failed', 'canonical JSON exceeds structural nodes'])
def test_only_supported_predecessor_node_limit_uses_source_fallback(tmp_path, monkeypatch, failure):
    root, target = tmp_path / 'data', tmp_path / 'prior'
    root.mkdir()
    (root / 'lattice.sqlite3').touch()
    (target / '.venv/bin').mkdir(parents=True)
    (target / '.venv/bin/lattice').touch()
    monkeypatch.setattr(install, 'DEFAULT_DATA_ROOT', root)
    monkeypatch.setattr(install, 'CURRENT_LINK', target)
    def fail(*_args, **_kwargs):
        raise RuntimeError(failure)
    monkeypatch.setattr(install, 'run', fail)
    from lattice import snapshot, snapshot_verification
    saved = root / 'backups/fallback'
    calls = []
    monkeypatch.setattr(snapshot, 'create_online_snapshot', lambda source, **kwargs:
                        calls.append(('capture', source, kwargs)) or saved)
    monkeypatch.setattr(snapshot_verification, 'verify_snapshot_v5', lambda path, **kwargs:
                        calls.append(('verify', path)))
    if failure == 'wrapper failed':
        with pytest.raises(RuntimeError, match='wrapper failed'):
            install.backup_before_upgrade()
        assert calls == []
    else:
        assert install.backup_before_upgrade() == saved
        assert calls == [('capture', root, {'reason': 'pre-runtime-upgrade'}), ('verify', saved)]
