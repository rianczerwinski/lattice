"""Ordinary loose-snapshot CLI preserves the bounded native reader contract."""
import json
import os
import subprocess
import sys

import pytest

from lattice import cli, snapshot
from lattice.snapshot_index import InventoryLimits


@pytest.mark.contract
@pytest.mark.parametrize('claim', ['descriptor', 'restore-limits', 'diagnostic-limits'])
def test_loose_restore_keeps_descriptor_and_selected_limits(lattice_env, tmp_path, monkeypatch, capsys, claim):
    from lattice import backup_recovery
    root = lattice_env['config'].data_root
    saved = snapshot.create_snapshot(root, reason='CLI reader contract', source_revision=None,
                                     schema_version=None, state_digest=None)
    original = json.loads((saved / 'snapshot.json').read_bytes())
    assert isinstance(original['inventory'], dict), 'fixture must exercise Backup/4 descriptor'
    selected = InventoryLimits(row_bytes=48 * 1024, document_bytes=8 * 1024 * 1024)
    default_limits = backup_recovery.limits
    monkeypatch.setattr(backup_recovery, 'limits', lambda operator: (selected, default_limits(operator)[1]))
    monkeypatch.setenv('LATTICE_DATA_DIR', str(root))
    observed = {}
    restore = cli.restore_snapshot
    assess = cli.assess_data_root

    def restore_and_observe(*args, **kwargs):
        observed['restore_limits'] = kwargs.get('limits')
        result = restore(*args, **kwargs)
        observed['inventory'] = result['inventory']
        return result

    def assess_and_observe(*args, **kwargs):
        observed['diagnostic_limits'] = kwargs.get('limits')
        return assess(*args, **kwargs)

    monkeypatch.setattr(cli, 'restore_snapshot', restore_and_observe)
    monkeypatch.setattr(cli, 'assess_data_root', assess_and_observe)
    destination = tmp_path / 'independent'
    with pytest.raises(SystemExit) as exited:
        cli.main(['restore', str(saved), '--to', str(destination), '--json'])
    assert exited.value.code == 0
    result = json.loads(capsys.readouterr().out)
    assert result['state_digest'] == original['state_digest']
    assert result['artifact_id'] == original['generated_object']['artifact_id']
    if claim == 'descriptor':
        assert observed['inventory'] == original['inventory'], 'CLI expanded the original descriptor into a population list'
    elif claim == 'restore-limits':
        assert observed['restore_limits'] is selected, 'CLI discarded selected restore limits'
    else:
        assert observed['diagnostic_limits'] is selected, 'CLI discarded selected application diagnostic limits'


@pytest.mark.parametrize('fault', [None, 'header', 'member'])
def test_loose_restore_checks_payload_once_and_refuses_source_drift(lattice_env, tmp_path, fault):
    root = lattice_env['config'].data_root
    probe = root / 'acceptance' / 'restore-probe.txt'
    probe.parent.mkdir(exist_ok=True)
    probe.write_bytes(b'original bytes')
    saved = snapshot.create_snapshot(root, reason='single-pass CLI restore', source_revision=None,
                                     schema_version=None, state_digest=None)
    destination = tmp_path / 'independent'
    child = """
import json
from pathlib import Path
import sys

from lattice import cli, snapshot
from lattice.canonical import canonical_bytes

source, destination, fault = sys.argv[1:]
header = Path(source) / 'snapshot.json'
member = Path(source) / 'acceptance' / 'restore-probe.txt'
verified = 0
changed = False

def observe(frame, event, method):
    global verified, changed
    if event != 'call':
        return
    if frame.f_code == snapshot.verify_snapshot.__code__:
        verified += 1
        if fault == 'header' and not changed:
            manifest = json.loads(header.read_bytes())
            manifest['reason'] = 'a different canonical header'
            header.write_bytes(canonical_bytes(manifest))
            changed = True
    if (frame.f_code == snapshot._copy_regular.__code__ and fault == 'member'
            and frame.f_locals['source'] == member and not changed):
        member.write_bytes(b'replaced bytes')
        changed = True

sys.setprofile(observe)
try:
    cli.main(['restore', source, '--to', destination, '--json'])
finally:
    sys.setprofile(None)
    print(json.dumps({'verifications': verified, 'changed': changed}), file=sys.stderr)
"""
    result = subprocess.run([sys.executable, '-B', '-c', child, str(saved), str(destination), fault or ''],
                            env={**os.environ, 'LATTICE_DATA_DIR': str(root)}, capture_output=True,
                            text=True, timeout=30)
    *diagnostics, observation = result.stderr.splitlines()
    assert json.loads(observation) == {'verifications': 1, 'changed': fault is not None}, result.stderr
    if fault is None:
        assert result.returncode == 0, result.stderr
        original = json.loads((saved / 'snapshot.json').read_bytes())
        restored = json.loads(result.stdout)
        assert restored['artifact_id'] == original['generated_object']['artifact_id']
        assert restored['state_digest'] == original['state_digest']
        assert (destination / probe.relative_to(root)).read_bytes() == b'original bytes'
    else:
        expected = {'header': 'snapshot header changed after restore selection',
                    'member': 'snapshot file disagrees with its inventory'}[fault]
        assert result.returncode == 1 and expected in '\n'.join(diagnostics), result.stderr
        assert not destination.exists()
