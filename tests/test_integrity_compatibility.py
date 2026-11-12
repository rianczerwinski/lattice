"""Adoption accepts unrelated changes without relaxing scrub dependencies."""
import copy
from pathlib import Path

import pytest

from lattice import backup_integrity as integrity
from lattice.snapshot_repository import document
from test_integrity_recovery import fixture
from test_integrity_adoption import accepted, adopt, assert_original, cli, corrected


def changed_code(monkeypatch, name, *, remove=False):
    old = integrity.worker._code()
    key = next(k for k in old if Path(k).name == name)
    new = {k:v for k,v in old.items() if k != key} if remove else {**old, key:'b'*64}
    monkeypatch.setattr(integrity.worker, '_code', lambda: new)
    return key, new


@pytest.mark.parametrize('name', ['server.py', 'conversation_api.py', 'supervisor.py', 'codex.py'])
def test_unrelated_code_adoption_keeps_provenance_and_completed_work(fixture, monkeypatch, name):
    case = accepted(fixture, monkeypatch, completed=True)
    receipts = copy.deepcopy(case.state['resolved'])
    key, inventory = changed_code(monkeypatch, name)
    corrected(case)
    assert adopt(case)['state'] == 'complete'
    record = document(next(case.home.glob('execution-*.json')))
    assert record['execution_binding']['code'] == inventory
    assert record['execution_binding']['code'][key] == 'b'*64
    assert case.state['resolved'] == receipts and case.calls == []
    assert_original(case)


@pytest.mark.parametrize('field,value', [
    ('worker_limits', {'wall_seconds':30, 'poll_seconds':0.05, 'terminate_seconds':0.1}),
    ('max_age_seconds', 7200), ('reason', 'unrelated capture reason'),
    ('source_revision', 'capture-source-revision'),
    ('capture_limits', {'deadline_seconds':30, 'min_free_bytes':0, 'checkpoint_files':2}),
    ('row_limits', {'document_bytes':2*1024*1024}),
    ('control_root', '/unused-capture-control'),
])
def test_unused_config_adoption_through_cli(fixture, monkeypatch, capsys, field, value):
    case = accepted(fixture, monkeypatch, completed=True)
    receipts = copy.deepcopy(case.state['resolved'])
    case.config[field] = value
    corrected(case)
    assert cli(case) == 0
    record = document(next(case.home.glob('execution-*.json')))
    assert record['execution_binding']['configuration'][field] == value
    assert case.state['resolved'] == receipts and case.calls == []
    assert_original(case)


# This list is a test criterion derived from inspected calls, independent of the
# implementation's selector. Omitting a helper must not weaken these controls.
@pytest.mark.parametrize('name', [
    'repository_verification.py', 'repository_listing.py', 'snapshot_repository.py',
    'repository_checkpoint.py', 'backup_repository.py', 'canonical.py',
    'durability.py', 'snapshot_index.py', 'repository_operation.py',
    'payload_scratch.py', 'snapshot_capture.py', 'backup_attribution.py',
])
def test_used_scrub_dependency_change_refuses_before_recovery(fixture, monkeypatch, name):
    case = accepted(fixture, monkeypatch)
    corrected(case)
    changed_code(monkeypatch, name)
    with pytest.raises(OSError, match='checker/dependencies'):
        adopt(case)
    assert case.calls == [] and not list(case.home.glob('execution-*.json'))
    assert_original(case)


def test_missing_helper_inventory_is_unavailable_not_compatible(fixture, monkeypatch):
    case = accepted(fixture, monkeypatch)
    corrected(case)
    changed_code(monkeypatch, 'payload_scratch.py', remove=True)
    with pytest.raises(OSError, match='checker/dependencies'):
        adopt(case)
    assert case.calls == [] and not list(case.home.glob('execution-*.json'))
    assert_original(case)


def test_source_exclusion_binding_stays_exact(fixture, monkeypatch):
    case = accepted(fixture, monkeypatch)
    corrected(case)
    case.config['source'] = str(case.home.parent.parent/'other-source')
    with pytest.raises(OSError, match='semantic binding'):
        adopt(case)
    assert case.calls == [] and not list(case.home.glob('execution-*.json'))
    assert_original(case)


@pytest.mark.parametrize('damage', ['integrity-budget', 'repository-budget', 'capture-floor', 'reservation'])
def test_operational_selections_still_validate(fixture, monkeypatch, damage):
    case = accepted(fixture, monkeypatch)
    corrected(case)
    if damage == 'integrity-budget':
        case.config['integrity']['max_bytes'] = 0
    elif damage == 'repository-budget':
        case.config['backend']['limits']['command_seconds'] = 0
    elif damage == 'capture-floor':
        case.config['capture_limits']['min_free_bytes'] = -1
    else:
        case.config['volume_reservation_required'] = False
    with pytest.raises(ValueError):
        adopt(case)
    assert case.calls == [] and not list(case.home.glob('execution-*.json'))
    assert_original(case)
