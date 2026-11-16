"""Recovery selection traverses the real CLI and independent verifier."""
import json
from pathlib import Path

import pytest

from lattice import cli, snapshot
from lattice.backup_recovery import discover
from lattice.scheduled_settings import resolve
from test_cli_activation_dispatch import installed
from test_snapshot_active import provider


def call(argv, capsys):
    with pytest.raises(SystemExit) as stopped:
        cli.main(argv)
    output = capsys.readouterr()
    assert stopped.value.code == 0, output.err
    return json.loads(output.out)


def test_worker_default_restore_source_absent_and_replaced(lattice_env, tmp_path, monkeypatch, capsys):
    provider(lattice_env, empty=True)
    root = lattice_env['config'].data_root
    target, home = installed(tmp_path, root, monkeypatch)
    monkeypatch.setattr(cli.LatticeConfig, 'from_environment', lambda: lattice_env['config'])
    monkeypatch.setattr(cli, 'create_snapshot', lambda *a, **k: pytest.fail('legacy capture reached'))
    first = call(['backup','--runtime',str(target),'--json'], capsys)
    second = call(['backup','--runtime',str(target),'--json'], capsys)
    from lattice import scheduled_settings
    resolver = scheduled_settings.resolve
    monkeypatch.setattr(scheduled_settings, 'resolve', lambda runtime=None, **kw: resolver(target, **kw))
    assert cli._backup_status(lattice_env['config'])['status'] == 'protected'
    # Reverse lexical order deliberately; only verified seal epochs may rank.
    older = Path(first['snapshot']); older.rename(older.with_name('zzzz-old'))
    newer = Path(second['snapshot']); newer.rename(newer.with_name('aaaa-new'))
    held = root.with_name('original-held'); root.rename(held)
    for replaced in (False, True):
        if replaced:
            root.mkdir()
            (root/'lattice.sqlite3').write_bytes(b'replacement is not source authority')
        value = call(['restore','--runtime',str(target),'--to',str(tmp_path/('restored-'+str(replaced))),'--json'], capsys)
        assert value['artifact_id'] == second['artifact_id']
        assert value['validation']['restore_verified'] is True
        assert value['recovery_boundary']['sealed_epoch'] > 0
        with pytest.raises(RuntimeError, match='unprotected'):
            cli._backup_status(lattice_env['config'])
    assert not lattice_env['config'].backups.exists()


def test_mixed_unknown_boundary_requires_explicit_path(lattice_env, tmp_path, monkeypatch, capsys):
    root = lattice_env['config'].data_root
    legacy = snapshot.create_snapshot(root, reason='legacy', source_revision=None, schema_version=None, state_digest=None)
    target, home = installed(tmp_path, root, monkeypatch)
    online = snapshot.create_online_snapshot(root, backup_root=tmp_path/'jobs/generations', reason='new')
    monkeypatch.setattr(cli.LatticeConfig, 'from_environment', lambda: lattice_env['config'])
    args = cli.parser().parse_args(['restore','--runtime',str(target),'--to',str(tmp_path/'ambiguous')])
    with pytest.raises(RuntimeError, match='ambiguous.*unknown clock'):
        args.handler(args)
    assert not (tmp_path/'ambiguous').exists()
    result = call(['restore',str(online),'--to',str(tmp_path/'explicit'),'--json'], capsys)
    assert result['validation']['restore_verified']
    assert legacy.is_dir()


def test_discovery_corrupt_or_wrong_source_never_falls_back(lattice_env, tmp_path, monkeypatch):
    root = lattice_env['config'].data_root
    target, home = installed(tmp_path, root, monkeypatch)
    saved = snapshot.create_online_snapshot(root, backup_root=tmp_path/'jobs/generations', reason='good')
    operator = resolve(target, data_root=root).operator
    with pytest.raises(ValueError, match='source differs'):
        discover(source=tmp_path/'another-source', backups=tmp_path/'none', operator=operator)
    (saved/'snapshot.json').write_bytes(b'corrupt admitted manifest')
    with pytest.raises((OSError, ValueError)):
        discover(source=root, backups=root/'backups', operator=operator)


def test_missing_settings_is_visible_without_legacy_fallback(lattice_env, tmp_path, monkeypatch):
    monkeypatch.setattr(cli.LatticeConfig, 'from_environment', lambda: lattice_env['config'])
    args = cli.parser().parse_args(['restore','--runtime',str(tmp_path),'--to',str(tmp_path/'missing')])
    with pytest.raises((OSError, ValueError)):
        args.handler(args)
    assert not (tmp_path/'missing').exists()


def test_status_service_health_independent_of_unavailable_backup(lattice_env, monkeypatch, capsys):
    monkeypatch.setattr(cli.LatticeConfig, 'from_environment', lambda: lattice_env['config'])
    monkeypatch.setattr(cli, '_service', lambda _: None)
    monkeypatch.setattr(cli, '_health', lambda _: {'status':'ok'})
    def unavailable(_, **kwargs):
        raise RuntimeError('deferred-configuration; clock unknown')
    monkeypatch.setattr(cli, '_backup_status', unavailable)
    value = call(['status','--port','12345','--json'], capsys)
    assert value['running'] is True
    assert value['backup_protection']['status'] == 'unavailable'
    assert value['backup_protection']['recovery_boundary_age_seconds'] is None


def test_protection_uses_bound_operator_not_legacy_tree(lattice_env, tmp_path, monkeypatch):
    from lattice import scheduled_settings
    target, home = installed(tmp_path, lattice_env['config'].data_root, monkeypatch)
    original = scheduled_settings.resolve
    monkeypatch.setattr(scheduled_settings, 'resolve', lambda runtime=None, **kw: original(target, **kw))
    seen = []
    def protection(selected, action):
        assert selected.runtime == target and action == 'protection'
        seen.append((Path(selected.operator['control_root']), selected.operator['max_age_seconds']))
        return {'status':'time-unknown','recovery_boundary_age_seconds':None,'latest_verified_publication':None}
    monkeypatch.setattr(scheduled_settings, 'control', protection)
    with pytest.raises(RuntimeError, match='time-unknown'):
        cli._backup_status(lattice_env['config'])
    result = cli._backup_status(lattice_env['config'], require_protected=False)
    assert result['status'] == 'time-unknown'
    assert result['recovery_boundary_age_seconds'] is None
    assert seen == [(tmp_path/'jobs',3600)] * 2
