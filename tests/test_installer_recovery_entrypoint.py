"""Native /2 records carry a usable command without a development packet."""
from contextlib import nullcontext
import copy
import json
from pathlib import Path
import sys
import pytest
from ops import install


@pytest.fixture
def retained(tmp_path, monkeypatch):
    root = tmp_path.resolve()
    monkeypatch.setattr(install, 'DEFAULT_DATA_ROOT', root)
    monkeypatch.setattr(install, 'git_revision', lambda _: 'a'*40)
    prior = install.PublicationState(Path('/runtime/prior'), None, None, None, None, True, False,
                                    'service-only-preserve-backup', {'fixture': 'exact'})
    monkeypatch.setattr(install, 'verify_preserved_backup', lambda _: None)
    return root, prior


def test_native_entrypoint_is_retained_across_all_phases_without_parent(retained, monkeypatch):
    _, prior = retained
    original = None
    for phase in ('admission', 'local-preparing', 'stopped', 'migrating', 'launching', 'restoring', 'restored'):
        record = install.write_maintenance_record(phase=phase, prior=prior, snapshot=None,
                   target=Path('/runtime/candidate'), target_version='0.3.1')
        entry = record['recovery_entrypoint']
        assert record['contract_version'] == 'LatticeMaintenanceRecord/2.0'
        assert entry['command'] == [str(install.source_python()), '-B', str(Path(install.__file__).resolve()), '--recover']
        assert entry['source_revision'] == 'a'*40 and len(entry['installer_files']) == 4
        assert 'plan_sha256' not in entry
        if original is None:
            original = copy.deepcopy(entry)
            monkeypatch.setattr(install, 'service_only_recovery_entrypoint', lambda: pytest.fail('entrypoint regenerated'))
        assert entry == original
    assert install.read_maintenance_record()['recovery_entrypoint'] == original


@pytest.mark.parametrize('field', ['contract', 'command', 'digest', 'missing-module', 'mode'])
def test_invalid_native_binding_refuses_before_recovery_mutation(retained, monkeypatch, field):
    _, prior = retained
    record = install.write_maintenance_record(phase='launching', prior=prior, snapshot=None,
                 target=Path('/runtime/candidate'), target_version='0.3.1')
    entry = record['recovery_entrypoint']
    if field == 'contract':
        record['contract_version'] = 'LatticeMaintenanceRecord/1.0'
    elif field == 'command':
        entry['command'] = ['/wrong/install.py', '--recover']
    elif field == 'digest':
        entry['installer_files'][str(Path(install.__file__).resolve())] = '0'*64
    elif field == 'missing-module':
        entry['installer_files'].pop(next(iter(entry['installer_files'])))
    else:
        record['publication_mode'] = 'paired'
    raw = json.dumps(record).encode()
    install.maintenance_record_path().write_bytes(raw)
    monkeypatch.setattr(install, '_recover_maintenance', lambda **_: pytest.fail('mutation reached'))
    with pytest.raises(install.MaintenanceRecoveryRefused):
        install.recover_maintenance()
    assert install.maintenance_record_path().read_bytes() == raw


@pytest.mark.parametrize('ready,requested,published', [
    (True, '/runtime/candidate', True),
    (True, '/runtime/other', False),
    (False, '/runtime/candidate', False),
    (False, None, True),
])
def test_recovery_result_distinguishes_named_publication_from_rollback(retained, monkeypatch, ready, requested, published):
    _, prior = retained
    candidate = Path('/runtime/candidate')
    install.write_maintenance_record(phase='launching', prior=prior, snapshot=None,
                                     target=candidate, target_version='0.3.1')
    events = []

    def health(runtime_id, version):
        assert (runtime_id, version) == (candidate.name, '0.3.1')
        events.append('checked')
        if not ready:
            raise RuntimeError('candidate did not start')

    def rollback(**expected):
        assert expected['target'] == candidate and expected['prior'] == prior
        events.append('rolled back')
        install.clear_maintenance_record()

    monkeypatch.setattr(install, 'verify_live_service', health)
    monkeypatch.setattr(install, 'protected_rollback', rollback)
    assert install.recover_maintenance(published_target=Path(requested) if requested else None) is published
    assert events == (['checked'] if ready else ['checked', 'rolled back'])
    assert not install.maintenance_record_path().exists()


def test_replacement_operator_uses_native_main_recover(retained, monkeypatch):
    _, prior = retained
    record = install.write_maintenance_record(phase='admission', prior=prior, snapshot=None,
                 target=Path('/runtime/candidate'), target_version='0.3.1')
    monkeypatch.setattr(install, 'maintenance_lock', nullcontext)
    monkeypatch.setattr(install, 'cancellation_scope', nullcontext)
    monkeypatch.setattr(install, 'recapture_publication_state', lambda _: prior)
    events = []
    class Handover:
        def __init__(self, client, saved):
            assert saved == record
        def transition(self, action):
            assert action == 'release'
            events.append('owned-release')
    monkeypatch.setattr(install, 'AdmissionHandover', Handover)
    monkeypatch.setattr(install, 'installer_maintenance_client', lambda: object())
    monkeypatch.setattr(install, 'install_runtime', lambda *_: pytest.fail('rebuild reached'))
    monkeypatch.setattr(sys, 'argv', record['recovery_entrypoint']['command'][2:])
    install.main()
    assert events == ['owned-release']
    assert install.read_maintenance_record() is None


def test_legacy_packet_entrypoint_keeps_its_original_command(retained):
    _, prior = retained
    record = install.write_maintenance_record(phase='launching', prior=prior, snapshot=None,
                 target=Path('/runtime/candidate'), target_version='0.3.1')
    legacy = dict(command=['/retained/parent80.py', 'recover'], plan_sha256='f'*64,
                  installer_files={'/retained/install.py': 'e'*64})
    record['recovery_entrypoint'] = legacy
    install.maintenance_record_path().write_text(json.dumps(record))
    assert install.read_maintenance_record()['recovery_entrypoint'] == legacy


def test_legacy_paired_record_remains_supported(retained):
    _, prior = retained
    paired = install.PublicationState(prior.current_target, None, None, None, None, True, False)
    record = install.write_maintenance_record(phase='stopped', prior=paired, snapshot=None,
                 target=Path('/runtime/candidate'), target_version='0.3.1')
    assert record['contract_version'] == 'LatticeMaintenanceRecord/1.0'
    record.pop('publication_mode')
    record['prior'].pop('publication_mode')
    record['prior'].pop('preserved_backup')
    install.maintenance_record_path().write_text(json.dumps(record))
    assert install.read_maintenance_record() == record
