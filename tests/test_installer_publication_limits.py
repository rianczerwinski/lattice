"""Selected recovery identity outlives preparation's resource ownership."""
from contextlib import ExitStack

import pytest

from lattice.migration_permit import PreparationLimits, current_preparation_limits, preparation_scope
from lattice.snapshot_index import current_resources
from ops import install
from test_migration_permit import candidate
from test_restricted_upgrade import predecessor
from test_same_schema_publication import current, isolated
from test_installer_publication import Endpoint, publication_seams


def test_publication_retains_identity_after_resource_scope_closes(tmp_path, monkeypatch):
    monkeypatch.setattr(install, 'DEFAULT_DATA_ROOT', tmp_path)
    monkeypatch.setattr(install, 'installed_runtime_version', lambda _: '0.3.1')
    monkeypatch.setattr(install, 'migrate_database_for_publication', lambda *_: None)
    selected = PreparationLimits(files=900000, seconds=1200)
    target = tmp_path/'candidate'
    prior = install.PublicationState(None, None, None, None, None, False, False)
    observed = []
    with ExitStack() as scope:
        scope.enter_context(preparation_scope(selected))
        job = current_resources()
        def links(_):
            assert current_resources() is None
            assert current_preparation_limits() == PreparationLimits()
            observed.append(install.read_maintenance_record())
            job.deadline = 0  # Publication must not inherit this closed budget.
        monkeypatch.setattr(install, 'install_links', links)
        monkeypatch.setattr(install, 'install_launchd', lambda _, **_settings: None)
        monkeypatch.setattr(install, 'verify_live_service', lambda *_: None)
        install.publish_runtime(target, prior=prior, record=True, finish_preparation=scope.close)
    assert observed[0]['phase'] == 'launching'
    assert observed[0]['preparation'] == selected.identity()
    assert install.read_maintenance_record() is None


def test_explicit_publication_limits_still_refuse_changed_identity(tmp_path, monkeypatch):
    monkeypatch.setattr(install, 'DEFAULT_DATA_ROOT', tmp_path)
    prior = install.PublicationState(None, None, None, None, None, False, False)
    arguments = dict(prior=prior, snapshot=None, target=tmp_path/'candidate', target_version='0.3.1')
    selected = PreparationLimits(files=900000)
    with preparation_scope(selected):
        original = install.write_maintenance_record(phase='migrating', **arguments)
    with pytest.raises(install.MaintenanceRecoveryRefused, match='limits differ'):
        install.write_maintenance_record(phase='launching', preparation_limits=PreparationLimits(), **arguments)
    assert install.read_maintenance_record() == original
    assert install.write_maintenance_record(phase='launching', preparation_limits=selected, **arguments)['preparation'] == selected.identity()


def test_same_schema_entry_publishes_with_selected_identity(isolated, monkeypatch):
    store, target = isolated
    _, actions = publication_seams(monkeypatch, target)
    client = Endpoint(store, target)
    monkeypatch.setattr(install, 'installer_maintenance_client', lambda: client)
    selected = PreparationLimits(files=900000, seconds=1200)
    start = install.install_launchd
    def startup(path, **settings):
        assert current_resources() is None
        assert install.read_maintenance_record()['preparation'] == selected.identity()
        start(path, **settings)
    monkeypatch.setattr(install, 'install_launchd', startup)
    for name in ('backup_before_upgrade', 'qualify_candidate_migration', 'verify_candidate_backup'):
        monkeypatch.setattr(install, name, lambda *a: pytest.fail('archive work in same-schema hold'))
    install.perform_upgrade(target, rollback_snapshot=None,
        verify_candidate=install.default_candidate_verification, before_cutover=lambda: None,
        preparation_limits=selected)
    assert [v['action'] for v in client.requests] == ['drain', 'freeze', 'release']
    assert any(a[0] == 'start' for a in actions)
    assert install.read_maintenance_record() is None
