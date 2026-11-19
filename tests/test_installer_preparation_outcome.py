"""Preparation expiry cannot turn a healthy publication into a failed upgrade.

Real entry, SQLite migration/permit and recovery run; only OS publication and
health transport are substituted. Expiring the active job is deterministic and
exercises the same real JobResources.poll refusal as elapsed wall-clock time.
"""
from contextlib import closing
import json
from pathlib import Path
import shutil
import sqlite3

import pytest

from lattice.migration_permit import PreparationDeferred
from lattice.snapshot_index import SnapshotCancelled, SnapshotResourceRefusal, current_resources
from ops import install
from ops import installer_local_rollback as local
from test_installer_local_rollback import isolated
from test_installer_publication import publication_seams
from test_migration_permit import candidate, setup, snapshot
from test_restricted_upgrade import predecessor, rows


def test_hash_watch_preserves_general_preparation_deadline(request, monkeypatch):
    # Exercise Linux's real hash-based watch on either development platform.
    # Native Mac kqueue remains covered by the ordinary cases below.
    monkeypatch.delattr(install.select, 'kqueue', raising=False)
    test_preparation_deadline_ownership(request, monkeypatch, route='general', boundary='preparation')


@pytest.mark.parametrize('error_type', [SnapshotCancelled, SnapshotResourceRefusal])
def test_hash_watch_keeps_native_refusal_identity(tmp_path, monkeypatch, error_type):
    monkeypatch.delattr(install.select, 'kqueue', raising=False)
    path = tmp_path/'control.json'
    path.write_bytes(b'exact control')
    control = install.WatchedControl(path)
    error = error_type('planted native refusal')
    def refuse(_path):
        raise error
    monkeypatch.setattr(install, 'exact_sha256', refuse)
    try:
        with pytest.raises(error_type) as observed:
            control.verify()
        assert observed.value is error
        assert not control.invalid
    finally:
        control.close()


@pytest.mark.parametrize('route', ['restricted', 'general'])
@pytest.mark.parametrize('boundary', ['preparation', 'outcome', 'healthy', 'startup-failure'])
def test_preparation_deadline_ownership(request, monkeypatch, route, boundary):
    if route == 'restricted':
        store, target = request.getfixturevalue('isolated')
        verify = install.default_candidate_verification
        assert local.selected(install)
    else:
        env, target = request.getfixturevalue('setup')
        store = env['store']
        shutil.copytree(install.SOURCE_ROOT/'workflow_packs', target/'package/workflow_packs')
        monkeypatch.setattr(install, 'backup_before_upgrade', lambda: snapshot(store.config.data_root))
        # A caller verifier preserves the ordinary general-route selection.
        def verify(runtime, saved):
            install.default_candidate_verification(runtime, saved)
    before_rows = rows(store)
    _prior, actions = publication_seams(monkeypatch, target, loaded=False)
    jobs = []
    outcomes = []
    startup_jobs = []
    original_publish = install.publish_runtime

    def publish(path, **kwargs):
        permit = kwargs['migration_permit']
        original_outcome = permit.verify_outcome
        def outcome():
            original_outcome()
            outcomes.append('verified')
            assert current_resources() is jobs[0]
            if boundary == 'outcome':
                jobs[0].deadline = 0
        monkeypatch.setattr(permit, 'verify_outcome', outcome)
        return original_publish(path, **kwargs)
    monkeypatch.setattr(install, 'publish_runtime', publish)

    def before_cutover():
        job = current_resources()
        assert job is not None
        if not jobs:
            jobs.append(job)
        assert job is jobs[0]
        if boundary == 'preparation':
            job.deadline = 0

    def start(path, **_settings):
        actions.append(('start', path))
        startup_jobs.append(current_resources())
        # Expiry occurs after every migration/outcome check, at real startup.
        jobs[0].deadline = 0
        if boundary == 'startup-failure':
            raise RuntimeError('planted startup failure after preparation')

    def healthy(*args, **kwargs):
        if boundary == 'startup-failure':
            raise RuntimeError('planted startup failure after preparation')
        actions.append(('healthy', args[0]))

    monkeypatch.setattr(install, 'install_launchd', start)
    monkeypatch.setattr(install, 'verify_live_service', healthy)
    if boundary in ('preparation', 'outcome'):
        if route == 'restricted' and boundary == 'preparation':
            # Capture expiry reopens the unchanged predecessor with a fresh,
            # bounded recovery allowance, then reports the original refusal.
            with pytest.raises((SnapshotResourceRefusal, PreparationDeferred), match='deadline'):
                install.perform_upgrade(target, rollback_snapshot=None, verify_candidate=verify,
                                        before_cutover=before_cutover)
            assert install.read_maintenance_record() is None
            home = next((store.config.data_root/'acceptance/local-upgrades').iterdir())
            assert not (home/'canonical-command.json').exists()
            assert rows(store) == before_rows
            with closing(sqlite3.connect(store.config.database)) as db:
                assert db.execute('SELECT max(version) FROM schema_migrations').fetchone()[0] == 16
        else:
            with pytest.raises(PreparationDeferred, match='deadline'):
                install.perform_upgrade(target, rollback_snapshot=None, verify_candidate=verify,
                                        before_cutover=before_cutover)
        assert not any(action[0] in ('links', 'start', 'healthy') for action in actions)
        if boundary == 'preparation':
            assert not outcomes
        else:
            assert outcomes == ['verified']
    elif boundary == 'startup-failure':
        with pytest.raises(RuntimeError, match='planted startup failure after preparation'):
            install.perform_upgrade(target, rollback_snapshot=None, verify_candidate=verify,
                                    before_cutover=before_cutover)
        assert outcomes == ['verified']
        assert not any(action[0] == 'healthy' for action in actions)
    else:
        install.perform_upgrade(target, rollback_snapshot=None, verify_candidate=verify,
                                before_cutover=before_cutover)
        assert outcomes == ['verified']
        assert [a[0] for a in actions][-3:] == ['links', 'start', 'healthy']
        with closing(sqlite3.connect(store.config.database)) as db:
            assert db.execute('SELECT max(version) FROM schema_migrations').fetchone()[0] == 17
        assert not install.maintenance_record_path().exists()
        if route == 'restricted':
            home = next((store.config.data_root/'acceptance/local-upgrades').iterdir())
            assert json.loads((home/'status.json').read_bytes())['phase'] == 'published'
    assert current_resources() is None
    if boundary in ('healthy', 'startup-failure'):
        assert startup_jobs == [None]
    if route == 'restricted' and boundary in ('outcome', 'startup-failure'):
        home = next((store.config.data_root/'acceptance/local-upgrades').iterdir())
        assert install.exact_sha256(store.config.database) == json.loads((home/'snapshot.json').read_bytes())['image_sha256']
        assert json.loads((home/'restore.json').read_bytes())['phase'] == 'complete'
        assert not install.maintenance_record_path().exists()
