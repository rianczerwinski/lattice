"""Planted original rows, real SQLite snapshots and local process handovers.

OS service calls are replaced. Actual Store opens and migration subprocesses,
source drift detectors, snapshot verification and preservation comparisons run.
No launchd, private state, providers or outbound requests are exercised.
"""
from contextlib import closing, contextmanager
import copy
import fcntl
import json
import os
from pathlib import Path
import shutil
import socket
import sqlite3
import subprocess
import sys
import threading
import venv

import pytest

from lattice.canonical import canonical_bytes
from lattice.contracts import ProjectCreate
from lattice.migration_permit import MigrationPermit, Preservation, PreparationLimits, PreparationDeferred
from lattice.snapshot import create_snapshot, pre_migration_snapshot_if_needed
from lattice.runtime_attestation import tree_inventory
from ops import install
from test_installer_handover import LocalClient


@pytest.fixture
def candidate(tmp_path):
    source = Path(install.SOURCE_ROOT)/'lattice'
    target = tmp_path/'candidate'
    package = target/'package/lattice'
    shutil.copytree(source,package,ignore=shutil.ignore_patterns('__pycache__','*.pyc'))
    # A real venv exercises -I without relying on cwd/PYTHONPATH. Reuse only
    # installed dependencies; the candidate package remains its own copy.
    venv.EnvBuilder(with_pip=False, symlinks=True).create(target/'.venv')
    site = next((target/'.venv/lib').glob('python*/site-packages'))
    dependencies = [p for p in sys.path if p.endswith('site-packages')]
    (site/'fixture.pth').write_text(str(target/'package')+'\n'+'\n'.join(dependencies)+'\n')
    manifest = dict(module_locations={'lattice':str(package/'__init__.py')}, source_trees={'lattice':tree_inventory(package)})
    (target/'runtime.json').write_bytes(canonical_bytes(manifest))
    return target


@pytest.fixture
def setup(lattice_env, candidate, monkeypatch, tmp_path):
    root = lattice_env['config'].data_root
    monkeypatch.setattr(install,'DEFAULT_DATA_ROOT',root)
    monkeypatch.setattr(install,'installed_runtime_version',lambda _:'0.3.1')
    monkeypatch.setattr(install,'AXISVI_ROOT',tmp_path/'axis')
    from scheduled_fixture import prepare_schedule
    prepare_schedule(candidate, root, tmp_path / "scheduler")
    return lattice_env,candidate


def snapshot(root):
    digest,version = install.live_database_generation()
    return create_snapshot(root,reason='permit-fixture',source_revision=digest,schema_version=version,state_digest=digest)


def permit_for(env,target,tmp_path):
    snap = snapshot(env['config'].data_root)
    inputs = install.QualifiedInputs(limits=PreparationLimits())
    inputs.tree(snap)
    inputs.tree(target/'package/lattice')
    inputs.file(target/'runtime.json')
    identity = install.CutoverIdentity(env['config'].database)
    install.verify_rollback_snapshot_current(snap)
    identity.bind_snapshot(snap)
    identity.qualified = True
    permit = install.PublicationPermit(target,snap,identity,inputs,tmp_path/'evidence',install.candidate_provider_profile_catalog(target),limits=PreparationLimits())
    return permit


def test_streamed_baseline_preserves_originals_and_rejects_new_project(setup,tmp_path):
    env,_target = setup
    before = Preservation(tmp_path/'proof/originals.sqlite3').capture(env['config'].data_root)
    before.verify(env['config'].data_root,catalog={})
    assert before.counts()['projects']==1
    assert before.path.stat().st_mode & 0o777 == 0o600
    env['store'].create_project(ProjectCreate(title='must reject'))
    with pytest.raises(OSError,match='changed source-schema rows in projects'):
        before.verify(env['config'].data_root,catalog={})


def test_exact_candidate_profiles_are_only_permitted_additions(setup,tmp_path):
    env,target = setup
    baseline = Preservation(tmp_path/'proof/originals.sqlite3').capture(env['config'].data_root)
    catalog = install.candidate_provider_profile_catalog(target)
    with closing(baseline.open()) as spool:
        row = spool.execute("SELECT ordinal FROM originals WHERE name='provider_profiles' ORDER BY ordinal LIMIT 1").fetchone()
        spool.execute("DELETE FROM originals WHERE name='provider_profiles' AND ordinal=?",row)
        spool.commit()
    baseline.verify(env['config'].data_root,catalog=catalog)
    with pytest.raises(OSError,match='provider_profiles'):
        baseline.verify(env['config'].data_root,catalog={})


@pytest.mark.parametrize('kind',['row','history','file'])
def test_original_mutation_rejected_by_independent_spool(setup,tmp_path,kind):
    env,_target = setup
    baseline = Preservation(tmp_path/'proof/originals.sqlite3').capture(env['config'].data_root)
    if kind=='file':
        env['store'].blobs.put(b'unapproved new immutable bytes')
    else:
        with env['store']._connect() as db:
            db.execute('PRAGMA foreign_keys=OFF')
            db.execute('SELECT 1')
            db.create_function('lattice_replaying',0,lambda:1)
            if kind=='history':
                db.execute('DROP TRIGGER events_no_update')
                db.execute("UPDATE events SET occurred_at='rewritten' WHERE seq=(SELECT min(seq) FROM events)")
            else:
                db.execute("UPDATE projects SET title='rewritten'")
            db.commit()
    with pytest.raises(OSError,match='changed|rewrote'):
        baseline.verify(env['config'].data_root,catalog={})


def test_preparation_budgets_defer_without_permit(setup,tmp_path):
    env,_target = setup
    baseline = Preservation(tmp_path/'proof/originals.sqlite3',limits=PreparationLimits(row_bytes=1))
    with pytest.raises(PreparationDeferred,match='row budget'):
        baseline.capture(env['config'].data_root)
    assert json.loads(baseline.status_path.read_bytes())['phase']=='failed'


@pytest.mark.parametrize('drift',['source','candidate','snapshot','lease-lost','lease-replaced','root','wrong-schema','wrong-module','replay'])
def test_permit_refuses_false_conditions_before_ddl(setup,tmp_path,drift):
    env,target = setup
    permit = permit_for(env,target,tmp_path)
    try:
        with install.snapshot_maintenance_exclusion() as lease:
            permit.bind_lease(lease)
            from lattice.store import SCHEMA_VERSION
            request = dict(contract='LatticeMigrationReuse/1.0',root=str(env['config'].data_root.resolve()),
                current_schema=SCHEMA_VERSION,target_schema=SCHEMA_VERSION,module=str(target/'package/lattice/store.py'),pid=os.getpid())
            if drift=='source':
                env['store'].create_project(ProjectCreate(title='late write'))
            elif drift=='candidate':
                (target/'package/lattice/store.py').write_text('# replaced')
            elif drift=='snapshot':
                # Alter payload, preserving its declared manifest: outer receipt
                # identity alone must never authorize drifted recovery bytes.
                payload=next(p for p in permit.snapshot.iterdir() if p.name.startswith('lattice.sqlite3'))
                with payload.open('ab') as stream: stream.write(b'changed')
            elif drift=='lease-lost':
                fcntl.flock(lease,fcntl.LOCK_UN)
            elif drift=='lease-replaced':
                path=env['config'].data_root/install.SNAPSHOT_MAINTENANCE_LOCK
                path.rename(path.with_suffix('.old'))
                path.touch()
            elif drift=='root': request['root']=str(tmp_path/'other')
            elif drift=='wrong-schema': request['target_schema']+=1
            elif drift=='wrong-module': request['module']=str(Path(install.SOURCE_ROOT)/'lattice/store.py')
            else: permit.used=True
            with pytest.raises((install.RollbackSnapshotStale,OSError)):
                permit.authorize(request)
            assert permit.identity.connection is not None
    finally:
        permit.identity.close();permit.inputs.close()


def test_foreign_saved_descriptor_cannot_authorize_lease(setup,tmp_path):
    env,target=setup
    permit=permit_for(env,target,tmp_path)
    try:
        with install.snapshot_maintenance_exclusion() as lease:
            with pytest.raises(install.RollbackSnapshotStale,match='caller-owned'):
                permit.bind_lease(int(lease))
    finally:
        permit.identity.close();permit.inputs.close()


def test_real_candidate_consumes_one_use_permit_and_outcome_is_checked(setup,tmp_path):
    env,target=setup
    permit=permit_for(env,target,tmp_path)
    try:
        with install.snapshot_maintenance_exclusion() as lease:
            permit.bind_lease(lease)
            install.migrate_database_for_publication(target,permit.snapshot,migration_permit=permit)
            assert permit.used
            permit.verify_outcome()
            result=json.loads((permit.home/'outcome.json').read_bytes())
            assert result['preserved']['projects']==1
            assert result['schema_version']==17
    finally:
        permit.identity.close();permit.inputs.close()


def test_parent_death_before_handover_refuses_capture_skip(setup):
    env,_target=setup
    parent,child=socket.socketpair()
    permit=MigrationPermit(child.fileno())
    parent.close();child.close()
    with pytest.raises(OSError):
        pre_migration_snapshot_if_needed(env['config'].data_root,target_schema_version=17,migration_permit=permit)


def test_client_permit_cannot_be_replayed(setup):
    env,_target=setup
    parent,child=socket.socketpair()
    permit=MigrationPermit(child.fileno())
    permit.used=True
    try:
        with env['store']._connect() as connection:
            connection.execute('BEGIN IMMEDIATE')
            with pytest.raises(OSError,match='already consumed'):
                pre_migration_snapshot_if_needed(env['config'].data_root,target_schema_version=17,
                    migration_permit=permit,migration_connection=connection)
    finally:
        parent.close();child.close();permit.socket.close()


def test_foreign_lock_holder_cannot_substitute_for_lost_caller_lease(setup,tmp_path):
    env,target = setup
    permit = permit_for(env,target,tmp_path)
    try:
        with install.snapshot_maintenance_exclusion() as lease:
            permit.bind_lease(lease)
            fcntl.flock(lease,fcntl.LOCK_UN)
            child = subprocess.Popen([sys.executable,'-B','-c',
                'import fcntl,sys;f=open(sys.argv[1],"r+");fcntl.flock(f,fcntl.LOCK_EX);print("held",flush=True);sys.stdin.readline()',
                str(env['config'].data_root/install.SNAPSHOT_MAINTENANCE_LOCK)],
                stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True)
            try:
                assert child.stdout.readline() == 'held\n'
                with pytest.raises(install.RollbackSnapshotStale,match='another description'):
                    permit.verify_lease()
            finally:
                child.communicate('release\n',timeout=10)
    finally:
        permit.identity.close();permit.inputs.close()
