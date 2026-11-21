"""Normal restore accepts timed diagnostics, never corrupted admitted evidence."""
import hashlib
import json

import pytest

from lattice import cli, snapshot
from lattice.snapshot_verification import SnapshotValidationError
from test_snapshot_active import provider


def invoke(snapshot_path, destination):
    args = cli.parser().parse_args(['restore', str(snapshot_path), '--to', str(destination), '--json'])
    return args.handler(args)


def test_cli_v5_restore_accepts_diagnostic_tail(lattice_env, tmp_path, monkeypatch, capsys):
    _, journal, expected, _ = provider(lattice_env)
    (journal / 'progress.jsonl').write_bytes(b'{"unfinished":')
    saved = snapshot.create_online_snapshot(lattice_env['config'].data_root, reason='cli-active-tail')
    destination = tmp_path / 'restored'
    monkeypatch.setattr(cli.LatticeConfig, 'from_environment', lambda: lattice_env['config'])
    def legacy(*args, **kwargs):
        raise AssertionError('legacy whole-journal assessment reached Backup/5')
    monkeypatch.setattr(cli, 'assess_data_root', legacy)
    with pytest.raises(SystemExit) as stopped:
        cli.main(['restore', str(saved), '--to', str(destination), '--json'])
    assert stopped.value.code == 0
    result = json.loads(capsys.readouterr().out)
    assert result['validation']['restore_verified'] is True
    assert result['validation']['capture_verified'] is False
    assert result['artifact_id'] == json.loads((saved / 'snapshot.json').read_bytes())['generated_object']['artifact_id']
    assert (destination / journal.relative_to(lattice_env['config'].data_root) / 'progress.jsonl').read_bytes() == b'{"unfinished":'
    assert (destination / journal.relative_to(lattice_env['config'].data_root) / 'stdout.log').read_bytes() != expected['stdout']


def test_cli_v5_corrupt_admitted_bytes_refuse_before_destination(lattice_env, tmp_path, monkeypatch):
    _, _, expected, _ = provider(lattice_env)
    saved = snapshot.create_online_snapshot(lattice_env['config'].data_root, reason='cli-corrupt-admitted')
    digest = hashlib.sha256(expected['stdout']).hexdigest()
    (saved / 'blobs' / digest[:2] / digest).write_bytes(b'corrupt admitted evidence')
    monkeypatch.setattr(cli.LatticeConfig, 'from_environment', lambda: lattice_env['config'])
    destination = tmp_path / 'must-not-publish'
    with pytest.raises((OSError, SnapshotValidationError)):
        invoke(saved, destination)
    assert not destination.exists()


def test_cli_v5_checks_actual_detached_destination(lattice_env, tmp_path, monkeypatch):
    provider(lattice_env, empty=True)
    saved = snapshot.create_online_snapshot(lattice_env['config'].data_root, reason='cli-destination-check')
    monkeypatch.setattr(cli.LatticeConfig, 'from_environment', lambda: lattice_env['config'])
    restore = cli.restore_snapshot
    def corrupt(*args, **kwargs):
        manifest = restore(*args, **kwargs)
        # Mutate a destination CAS receipt after producer publication. Its
        # separately pinned historical validator must observe this corruption.
        pointer = json.loads((args[1] / 'acceptance/historical-restore.json').read_bytes())
        digest = pointer['content_ref'].removeprefix('lattice:blob/')
        (args[1] / 'blobs' / digest[:2] / digest).write_bytes(b'corrupt receipt')
        return manifest
    monkeypatch.setattr(cli, 'restore_snapshot', corrupt)
    with pytest.raises(SnapshotValidationError):
        invoke(saved, tmp_path / 'corrupt-destination')


def test_cli_legacy_restore_preserves_assessment(lattice_env, tmp_path, monkeypatch, capsys):
    saved = snapshot.create_snapshot(lattice_env['config'].data_root, reason='cli-legacy', source_revision=None, schema_version=None, state_digest=None)
    monkeypatch.setattr(cli.LatticeConfig, 'from_environment', lambda: lattice_env['config'])
    original = cli.assess_data_root
    calls = []
    def assess(path, *, limits):
        calls.append((path, limits))
        return original(path, limits=limits)
    monkeypatch.setattr(cli, 'assess_data_root', assess)
    destination = tmp_path / 'legacy-restored'
    assert invoke(saved, destination) == 0
    from lattice.backup_recovery import limits as recovery_limits
    assert calls == [(destination, recovery_limits(None)[0])]
    assert json.loads(capsys.readouterr().out)['state_digest']
