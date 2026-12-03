"""Copy refusal must reopen the untouched predecessor, under real row gates.

Only launchd and health transport use publication seams. Native entry, unsealed
SQLite backup, budgets, sentinel, locks, history checks and admission run here.
"""
from contextlib import closing
import fcntl
import json
import os
from pathlib import Path
import sqlite3

import pytest

from lattice import snapshot_capture
from lattice.contracts import ProjectCreate
from lattice.maintenance import MaintenanceDeferred, gate
from lattice.migration_permit import PreparationDeferred, PreparationLimits, preparation_scope
from lattice.snapshot_index import current_resources, SnapshotResourceRefusal
from ops import install
from ops import installer_local_rollback as local
from test_installer_local_rollback import isolated
from test_installer_publication import publication_seams, Endpoint
from test_migration_permit import candidate
from test_restricted_upgrade import predecessor, rows


def held_copy(isolated, monkeypatch, *, budget='deadline', capture_method='sqlite-backup'):
    store, target = isolated
    prior, actions = publication_seams(monkeypatch, target, loaded=True)
    client = Endpoint(store, target)
    monkeypatch.setattr(install, 'installer_maintenance_client', lambda: client)
    original_status = local.status
    observations = []
    native_clone = snapshot_capture._try_clone_extent

    def clone(source_fd, destination):
        if capture_method == 'sqlite-backup':
            return False
        if not native_clone(source_fd, destination):
            pytest.skip('test volume cannot clone')
        return True

    monkeypatch.setattr(snapshot_capture, '_try_clone_extent', clone)

    def status(i, home, phase, **extra):
        original_status(i, home, phase, **extra)
        copying_pages = phase == 'copying-local-database' and 'pages_complete' in extra
        cloned_image = phase == 'checking-local-image-integrity' and extra.get('capture_method') == 'filesystem-clone'
        at_copy_boundary = copying_pages if capture_method == 'sqlite-backup' else cloned_image
        if at_copy_boundary and not observations:
            assert client.maintenance_status()['phase'] == 'frozen'
            with store._connect() as db, pytest.raises(MaintenanceDeferred):
                gate(db, store=store)
            with closing(sqlite3.connect(store.config.database, timeout=0)) as db:
                with pytest.raises(sqlite3.OperationalError, match='locked'):
                    db.execute('BEGIN IMMEDIATE')
            job = current_resources()
            observations.append((job, home, rows(store)))
            if budget == 'deadline':
                job.deadline = 0
            else:
                job.retained_work_bytes = job.max_spool_bytes + 1
            job.poll(force=True)

    monkeypatch.setattr(local, 'status', status)
    return store, target, prior, actions, client, observations


def execute(target):
    return install.perform_upgrade(target, rollback_snapshot=None,
        verify_candidate=install.default_candidate_verification, before_cutover=lambda: None)


@pytest.mark.parametrize('budget', ['deadline', 'spool'])
@pytest.mark.parametrize('hashed_loader', [False, True])
def test_copy_exhaustion_reopens_prior_gate_without_restore_or_dispatch(isolated, monkeypatch, budget, hashed_loader):
    store, target, prior, actions, client, seen = held_copy(isolated, monkeypatch, budget=budget)
    if hashed_loader:
        # Service-only recovery entries hash their retained executable files.
        # Paired fixtures normally omit that I/O, hiding an expired-scope read.
        entry = store.config.data_root / 'recovery-entry-specimen.py'
        entry.write_text('retained executable bytes')
        read = install.read_maintenance_record
        def bound_record():
            record = read()
            if record is not None:
                install.exact_sha256(entry)
            return record
        monkeypatch.setattr(install, 'read_maintenance_record', bound_record)
    def healthy(*args, **kwargs):
        assert client.maintenance_status()['phase'] == 'serving'
        assert args == (prior.current_target.name, '0.3.1')
        assert current_resources() is not seen[0][0]
        assert current_resources().max_spool_bytes == seen[0][0].max_spool_bytes
        actions.append(('healthy-prior', args[0]))
    monkeypatch.setattr(install, 'verify_live_service', healthy)
    with install.maintenance_lock(), pytest.raises((SnapshotResourceRefusal, PreparationDeferred), match=budget):
        execute(target)
    failed_job, home, original = seen[0]
    assert failed_job.refused >= 1
    assert install.read_maintenance_record() is None
    assert install.capture_publication_state() == prior
    assert actions == [('healthy-prior', prior.current_target.name)]
    assert client.maintenance_status()['phase'] == 'serving'
    assert not any((home/name).exists() for name in ('canonical-command.json', 'authorized.json', 'restore.json', 'snapshot.json'))
    assert list((home/'capture-candidates').glob('*/lattice.sqlite3'))
    after = rows(store)
    for table, values in original.items():
        if table in ('events', 'ledger_changes', 'append_integrity'):
            assert after[table][:len(values)] == values
        elif table != 'sqlite_sequence':
            assert after[table] == values
    assert after['schema_migrations'][-1][0] == 16
    # Actual write gate, not absence of a maintenance file, proves availability.
    store.create_project(ProjectCreate(title='accepted after automatic recovery'))
    with store._connect() as db:
        store._validate_integrity(db)
    assert current_resources() is None


def test_recovery_initial_record_hash_does_not_inherit_expired_parent(tmp_path, monkeypatch):
    entry = tmp_path / 'retained-recovery-entry.py'
    entry.write_text('exact retained installer bytes')
    limits = PreparationLimits(seconds=30)
    loaded, recovered = [], []

    def read():
        install.exact_sha256(entry)
        loaded.append(current_resources())
        return {'preparation': limits.identity()}

    def recover(*, local_preparation_identity=None, published_target=None):
        recovered.append(current_resources())
        return True

    monkeypatch.setattr(install, 'read_maintenance_record', read)
    monkeypatch.setattr(install, '_recover_maintenance', recover)
    with pytest.raises(PreparationDeferred, match='deadline'):
        with preparation_scope(limits):
            parent = current_resources()
            parent.deadline = 0
            assert install.recover_maintenance()
            assert current_resources() is parent
            assert parent.deadline == 0
    assert len(loaded) == len(recovered) == 1
    assert loaded[0] is not parent and recovered[0] is not parent
    assert current_resources() is None


@pytest.mark.parametrize('fault', ['drift', 'corrupt-row', 'dispatch', 'recovery-deadline', 'writer'])
def test_copy_recovery_keeps_ambiguous_or_invalid_source_held(isolated, monkeypatch, fault):
    store, target, prior, actions, client, seen = held_copy(isolated, monkeypatch)
    original_recover = install.recover_maintenance
    original_body = install._recover_maintenance

    if fault == 'corrupt-row':
        # Corrupt before the live sentinel is made: only the independent row
        # oracle can catch this, not data_version or schema/head comparison.
        original_admission = install.prepare_upgrade_admission
        def admission(*args):
            control = original_admission(*args)
            with store._connect() as db:
                db.create_function('lattice_replaying', 0, lambda: 1)
                db.execute("UPDATE projects SET title='unlogged corruption'")
                db.commit()
            return control
        monkeypatch.setattr(install, 'prepare_upgrade_admission', admission)

    def recover(**kwargs):
        home = Path(install.read_maintenance_record()['local_rollback'])
        if fault == 'drift':
            with store.transaction(_maintenance_control=True) as db:
                db.execute("UPDATE projects SET title='accepted late write'")
        elif fault == 'dispatch':
            (home/'canonical-command.json').write_text('{}')
        elif fault == 'writer':
            # A separate open description exercises the same kernel lease as
            # the live-child inherited descriptor (also tested separately).
            descriptor = os.open(store.config.data_root/install.MAINTENANCE_WRITER_LOCK, os.O_RDWR | os.O_CREAT, 0o600)
            try:
                fcntl.flock(descriptor, fcntl.LOCK_SH)
                monkeypatch.setattr(install, 'MAINTENANCE_WRITER_WAIT_SECONDS', 0)
                return original_recover(**kwargs)
            finally:
                os.close(descriptor)
        return original_recover(**kwargs)
    monkeypatch.setattr(install, 'recover_maintenance', recover)

    def recovery_body(**kwargs):
        if fault == 'recovery-deadline':
            assert current_resources() is not seen[0][0]
            current_resources().deadline = 0
        return original_body(**kwargs)
    monkeypatch.setattr(install, '_recover_maintenance', recovery_body)
    with install.maintenance_lock(), pytest.raises(BaseExceptionGroup) as refused:
        execute(target)
    assert len(refused.value.exceptions) == 2
    assert isinstance(refused.value.exceptions[0], SnapshotResourceRefusal)
    expected = {'drift': 'database changed', 'corrupt-row': 'current view diverges',
                'dispatch': 'may have dispatched', 'recovery-deadline': 'deadline',
                'writer': 'candidate migration process still holds'}[fault]
    assert expected in str(refused.value.exceptions[1])
    record = install.read_maintenance_record()
    assert record['phase'] == 'local-preparing'
    assert client.maintenance_status()['phase'] == 'frozen'
    with pytest.raises(MaintenanceDeferred):
        store.create_project(ProjectCreate(title='held after refusal'))
    assert actions == []
    assert not (Path(record['local_rollback'])/'restore.json').exists()
    with closing(sqlite3.connect(store.config.database)) as db:
        assert db.execute('SELECT max(version) FROM schema_migrations').fetchone()[0] == 16
        if fault in ('drift', 'corrupt-row'):
            assert db.execute('SELECT title FROM projects').fetchone()[0] == ('accepted late write' if fault == 'drift' else 'unlogged corruption')


def test_exhausted_recovery_can_resume_through_ordinary_entry_with_retained_copy(isolated, monkeypatch):
    store, target, prior, actions, client, seen = held_copy(isolated, monkeypatch)
    body = install._recover_maintenance
    def exhausted(**kwargs):
        current_resources().deadline = 0
        return body(**kwargs)
    monkeypatch.setattr(install, '_recover_maintenance', exhausted)
    with install.maintenance_lock(), pytest.raises(BaseExceptionGroup):
        execute(target)
    home = seen[0][1]
    interrupted = next((home/'capture-candidates').glob('*/lattice.sqlite3'))
    retained_bytes = interrupted.read_bytes()
    retained_record = install.maintenance_record_path().read_bytes()
    monkeypatch.setattr(install, '_recover_maintenance', body)
    # A new ordinary recovery invocation has no sentinel. It must retain rather
    # than infer permission from a partial image or repeat migration.
    with install.maintenance_lock():
        assert install.recover_maintenance()
        assert install.maintenance_record_path().read_bytes() == retained_record
        assert client.maintenance_status()['phase'] == 'frozen'
        execute(target)
    assert interrupted.read_bytes() == retained_bytes
    assert len(list((home/'capture-candidates').iterdir())) == 2
    assert len(json.loads((home/'canonical-command.json').read_bytes())['command']) > 0
    assert rows(store)['schema_migrations'][-1][0] == 17
    assert client.maintenance_status()['phase'] == 'serving'
    assert not install.maintenance_record_path().exists()


def test_recovery_scope_is_fresh_bounded_and_restores_parent_resources(monkeypatch):
    limits = PreparationLimits(seconds=3, spool_bytes=4096)
    from contextlib import contextmanager
    from lattice.snapshot_index import JobResources
    # Scope ownership is the subject here. Native descriptor accounting has
    # separate tests; pytest's anonymous capture files are not this workload.
    monkeypatch.setattr(JobResources, 'sample', lambda job: job.retained_work_bytes)
    observed = []
    @contextmanager
    def parent():
        with preparation_scope(limits):
            job = current_resources()
            job.deadline = 0
            job.retained_work_bytes = limits.spool_bytes + 1
            yield job
            raise RuntimeError('exit the exhausted parent without claiming completion')
    with pytest.raises(RuntimeError, match='exit the exhausted parent'):
        with parent() as outer:
            with pytest.raises(PreparationDeferred, match='deadline'):
                with preparation_scope(limits):
                    pytest.fail('nested preparation inherited no deadline')
            with preparation_scope(limits, independent=True):
                recovery = current_resources()
                assert recovery is not outer
                assert recovery.max_spool_bytes == limits.spool_bytes
                assert recovery.deadline > 0
                observed.append(recovery)
                with pytest.raises(SnapshotResourceRefusal, match='spool'):
                    recovery.retained_work_bytes = limits.spool_bytes + 1
                    recovery.poll(force=True)
                recovery.retained_work_bytes = 0
            assert current_resources() is outer
    assert len(observed) == 1
    assert current_resources() is None
