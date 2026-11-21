"""Ordinary loose-snapshot CLI preserves the bounded native reader contract."""
import json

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
