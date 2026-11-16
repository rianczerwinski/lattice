"""Root49 consequences: immutable restore source and admitted historical truth."""
import hashlib
import json
import re
from pathlib import Path

import pytest

from lattice import cli, snapshot, LatticeConfig, LatticeStore
from lattice.contracts import ProjectCreate
from lattice.execution import bind_request, create_run_journal
from test_cli_activation_dispatch import installed
from test_cli_activation_discovery import call
from test_snapshot_active import provider


def census(root):
    return {str(p.relative_to(root)): ('directory' if p.is_dir() else hashlib.sha256(p.read_bytes()).hexdigest())
            for p in root.rglob('*')}


@pytest.mark.parametrize('selection', ['configured-explicit', 'default'])
@pytest.mark.parametrize('location', ['self', 'descendant', 'symlink'])
def test_restore_containment_refuses_before_any_source_write(lattice_env, tmp_path, monkeypatch, selection, location):
    root = lattice_env['config'].data_root
    target, _ = installed(tmp_path, root, monkeypatch)
    saved = snapshot.create_online_snapshot(root, backup_root=tmp_path/'jobs/generations', reason='immutable-source')
    alias = tmp_path/'alias'
    alias.symlink_to(saved, target_is_directory=True)
    destination = {'self': saved, 'descendant': saved/'nested'/'restore', 'symlink': alias/'restored'}[location]
    before = census(saved)
    monkeypatch.setattr(cli.LatticeConfig, 'from_environment', lambda: lattice_env['config'])
    argv = ['restore', '--runtime', str(target), '--to', str(destination), '--json']
    if selection == 'configured-explicit':
        argv.insert(1, str(saved))
    args = cli.parser().parse_args(argv)
    refusal = 'restore destination cannot live inside its immutable snapshot'
    if selection == 'default' and location == 'symlink':
        # Retained native work is checked before default snapshot discovery.
        refusal += '|redirected restore operation'
    if selection == 'configured-explicit' and location == 'symlink':
        refusal += '|' + re.escape('redirected historical custody path: ' + str(destination))
    with pytest.raises(OSError, match=f'^(?:{refusal})$'):
        args.handler(args)
    assert census(saved) == before
    assert not list(saved.parent.glob('.*.restore-*.work')), 'containment created sibling work before refusal'


def test_default_restore_missing_newer_manifest_refuses_without_fallback(lattice_env, tmp_path, monkeypatch, capsys):
    root = lattice_env['config'].data_root
    target, _ = installed(tmp_path, root, monkeypatch)
    monkeypatch.setattr(cli.LatticeConfig, 'from_environment', lambda: lattice_env['config'])
    first = call(['backup', '--runtime', str(target), '--json'], capsys)
    second = call(['backup', '--runtime', str(target), '--json'], capsys)
    older, newer = Path(first['snapshot']), Path(second['snapshot'])
    assert second['publication']['sealed_epoch'] > first['publication']['sealed_epoch']
    (newer/'snapshot.json').rename(tmp_path/'missing-manifest-retained.json')
    # Unfinished hidden work must remain excluded even with invalid manifests.
    hidden = newer.parent/'.lattice-online-unfinished'
    hidden.mkdir()
    (hidden/'snapshot.json').write_bytes(b'not published')
    destination = tmp_path/'must-not-restore-older'
    args = cli.parser().parse_args(['restore', '--runtime', str(target), '--to', str(destination), '--json'])
    with pytest.raises((OSError, ValueError)):
        args.handler(args)
    assert not destination.exists()
    result = call(['restore', str(older), '--runtime', str(target), '--to', str(tmp_path/'explicit-older'), '--json'], capsys)
    assert result['artifact_id'] == first['artifact_id'] and result['validation']['restore_verified']


def test_doctor_historical_tails_later_work_and_admitted_corruption(lattice_env, tmp_path, monkeypatch, capsys):
    _, journal, expected, _ = provider(lattice_env)
    (journal/'start.json').write_text(json.dumps({'event':'start', 'invocation_id':journal.name}))
    (journal/'progress.jsonl').write_bytes(b'{"unfinished":')
    saved = snapshot.create_online_snapshot(lattice_env['config'].data_root, reason='doctor-historical-tail')
    destination = tmp_path/'restored'
    monkeypatch.setattr(cli.LatticeConfig, 'from_environment', lambda: lattice_env['config'])
    call(['restore', str(saved), '--to', str(destination), '--json'], capsys)
    config = LatticeConfig(data_root=destination, axisvi_root=None)
    before = cli._database_status(config)
    assert before['model_runs']['historical_diagnostic_count'] == 1
    # Real Store work extends history; doctor must not require exact publication.
    store = LatticeStore(config)
    store.create_project(ProjectCreate(title='Legitimate later work', purpose='after historical restore'))
    new_journal = create_run_journal('fake', subject='later-diagnostic', model='fake-model', effort='high', timeout=5, runs_dir=config.runs)
    bind_request(new_journal, prompt='later exact prompt', response_format='markdown', resume_strategy='portable')
    after = cli._database_status(config)
    assert after['state_digest'] != before['state_digest']
    assert after['model_runs']['run_count'] == 2
    assert after['model_runs']['historical_diagnostic_count'] == 1
    new_journal.prompt.write_text('tampered subsequent journal')
    with pytest.raises(OSError, match='checkpoint binding failed'):
        cli._database_status(config)
    new_journal.prompt.write_text('later exact prompt')
    assert cli._database_status(config)['state_digest'] == after['state_digest']
    # Admitted CAS corruption must fail even though raw tails are diagnostic.
    digest = hashlib.sha256(expected['stdout']).hexdigest()
    (destination/'blobs'/digest[:2]/digest).write_bytes(b'corrupt historical admitted bytes')
    with pytest.raises(OSError):
        cli._database_status(config)


def test_doctor_historical_receipt_damage_refuses_with_intact_journals(lattice_env, tmp_path, monkeypatch, capsys):
    saved = snapshot.create_online_snapshot(lattice_env['config'].data_root, reason='doctor-no-journal-receipt')
    destination = tmp_path/'restored'
    monkeypatch.setattr(cli.LatticeConfig, 'from_environment', lambda: lattice_env['config'])
    call(['restore', str(saved), '--to', str(destination), '--json'], capsys)
    config = LatticeConfig(data_root=destination, axisvi_root=None)
    cli._database_status(config)
    (destination/'acceptance/historical-restore.json').rename(tmp_path/'pointer-retained.json')
    with pytest.raises(OSError, match='pointer'):
        cli._database_status(config)
