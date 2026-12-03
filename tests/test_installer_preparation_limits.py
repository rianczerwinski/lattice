"""Explicit limits reach actual installer work; recovery rejects changed inputs."""
import json
from pathlib import Path
import subprocess
import sys
import pytest
from lattice.migration_permit import PreparationLimits, PreparationDeferred, current_preparation_limits, preparation_scope
from ops import install
from test_migration_permit import setup, candidate, snapshot
from test_installer_publication import publication_seams, Endpoint
from test_snapshot_legacy_readers import rollback_wal

@pytest.mark.parametrize('value', [True, False, -1, 0, float('nan'), float('inf'), '600', None, 10**20])
def test_invalid_seconds(value):
    with pytest.raises(ValueError):
        PreparationLimits.from_mapping({'seconds':value})

@pytest.mark.parametrize('field', ['spool_bytes','row_bytes','files','watch_files','qualified_entries'])
@pytest.mark.parametrize('value', [True,-1,0,1.5,float('inf'),2**63])
def test_invalid_integer(field,value):
    with pytest.raises(ValueError):
        PreparationLimits.from_mapping({field:value})

def test_unknown_fields_and_scope():
    with pytest.raises(ValueError):
        PreparationLimits.from_mapping({'filez':700000})
    before=current_preparation_limits()
    limits=PreparationLimits.from_mapping({'files':900000,'seconds':1200,'spool_bytes':2**31})
    with preparation_scope(limits):
        assert current_preparation_limits() is limits
    assert current_preparation_limits() is before


@pytest.mark.parametrize('route', ['general', 'restricted'])
def test_actual_installer_limits_fail_before_admission(setup,monkeypatch,route):
    env,target=setup
    _prior,actions=publication_seams(monkeypatch,target)
    if route == 'general':
        from ops import installer_local_rollback
        monkeypatch.setattr(installer_local_rollback, 'selected', lambda _installer: False)
    admission=[]
    def forbidden_admission(*args):
        admission.append(args)
        pytest.fail('configured limit discarded: admission reached')
    monkeypatch.setattr(install,'prepare_upgrade_admission',forbidden_admission)
    with pytest.raises(PreparationDeferred):
        install.perform_upgrade(target,rollback_snapshot=None,verify_candidate=install.default_candidate_verification,
            before_cutover=lambda:None,preparation_limits=PreparationLimits(qualified_entries=1))
    assert not admission and not actions
    if route == 'general':
        retained=list((env['config'].data_root/'acceptance/qualified-inputs').glob('*/preparation.json'))
    else:
        retained=list((env['config'].data_root/'backups/local-upgrades').glob('*/inputs-*/preparation.json'))
    assert len(retained) == 1
    assert json.loads(retained[0].read_bytes())==PreparationLimits(qualified_entries=1).identity()


def test_actual_rehearsal_uses_selected_file_limit(setup,monkeypatch):
    env,target=setup
    env['store'].blobs.put(b'one extra immutable file')
    saved=snapshot(env['config'].data_root)
    with preparation_scope(PreparationLimits(files=1)):
        with pytest.raises(PreparationDeferred,match='file'):
            install.qualify_candidate_migration(target,saved)


def test_retained_limits_recover_exactly_and_refuse_change(tmp_path,monkeypatch):
    record={'preparation':PreparationLimits(files=900000).identity()}
    monkeypatch.setattr(install,'read_maintenance_record',lambda:record)
    observed=[]
    monkeypatch.setattr(install,'_recover_maintenance',lambda *,local_preparation_identity=None,published_target=None:observed.append(current_preparation_limits()) or True)
    assert install.recover_maintenance()
    assert observed==[PreparationLimits(files=900000)]
    with pytest.raises(install.MaintenanceRecoveryRefused,match='differ'):
        install.recover_maintenance(preparation_limits=PreparationLimits())
    assert len(observed)==1
    record['preparation']['limits']['files']=900001
    with pytest.raises(install.MaintenanceRecoveryRefused,match='identity'):
        install.recover_maintenance()
    assert len(observed)==1


def test_independent_verifier_receives_explicit_limits(tmp_path):
    # The real preparation guard charges open unlinked files. Pytest capture
    # can own megabytes of those; none belong to this fresh installer process.
    probe = """
import json, sys
from pathlib import Path
from unittest.mock import patch
from lattice.migration_permit import PreparationLimits, preparation_scope
from ops import install

target = Path(sys.argv[1])
with preparation_scope(PreparationLimits(seconds=30, row_bytes=1024, spool_bytes=400000)):
    with patch.object(install, 'run') as dispatch:
        install.verify_candidate_backup(target, target / 'saved')
dispatch.assert_called_once()
argv, kw = dispatch.call_args
print(json.dumps([json.loads(argv[0][-2]), float(argv[0][-1]), kw['timeout']]))
"""
    result = subprocess.run(
        [sys.executable, '-B', '-c', probe, str(tmp_path)],
        cwd=Path(install.__file__).resolve().parents[1], stdin=subprocess.DEVNULL,
        capture_output=True, text=True, timeout=45,
    )
    assert result.returncode == 0, result.stderr
    limits, child_seconds, timeout = json.loads(result.stdout)
    assert 0 < timeout <= 30 and child_seconds == timeout
    assert limits == {'document_bytes': 1024, 'spool_bytes': 400000}


def test_actual_publication_retains_selected_limits(lattice_env,candidate,monkeypatch,tmp_path):
    env,target=lattice_env,candidate
    monkeypatch.setattr(install,"DEFAULT_DATA_ROOT",env["config"].data_root)
    monkeypatch.setattr(install,"AXISVI_ROOT",tmp_path/"axis")
    monkeypatch.setattr(install,"installed_runtime_version",lambda _:"0.3.1")
    _prior,actions=publication_seams(monkeypatch,target)
    client=Endpoint(env['store'],target)
    monkeypatch.setattr(install,'installer_maintenance_client',lambda:client)
    monkeypatch.setattr(install,'backup_before_upgrade',lambda:snapshot(env['config'].data_root))
    from test_rehearsal_authority import add_candidate_profile
    add_candidate_profile(target)
    from scheduled_fixture import scheduled_sources
    sources=scheduled_sources(env['config'].data_root,tmp_path/'selected-scheduler')
    selected=PreparationLimits(files=900000,seconds=1200,qualified_entries=1200000)
    records=[]
    original=install.write_maintenance_record
    def write(**kwargs):
        result=original(**kwargs)
        records.append(result.copy())
        return result
    monkeypatch.setattr(install,'write_maintenance_record',write)
    def verify(runtime,saved):
        assert current_preparation_limits() is selected
        install.default_candidate_verification(runtime,saved)
    install.perform_upgrade(target,rollback_snapshot=None,verify_candidate=verify,before_cutover=lambda:None,preparation_limits=selected,scheduled_sources=sources)
    assert records and all(r['preparation']==selected.identity() for r in records)
    assert [r['action'] for r in client.requests]==['drain','freeze','release']
    evidence=list((env['config'].data_root/'acceptance/canonical-migrations').glob('*/preparation.json'))
    assert json.loads(evidence[0].read_bytes())['limits']==vars(selected)


@pytest.mark.parametrize('argv', [ ['--preparation-limits','invalid'], ['--scheduled-wrapper','only-one'] ])
def test_main_invalid_inputs_before_any_side_effect(tmp_path, monkeypatch, argv):
    import sys
    config=tmp_path/'invalid.json'
    config.write_text('{"seconds":true}')
    argv=[str(config) if x=='invalid' else x for x in argv]
    monkeypatch.setattr(sys,'argv',['install.py',*argv])
    def forbidden(*args,**kwargs):
        pytest.fail('invalid inputs reached side effects')
    for name in ('maintenance_lock','recover_maintenance','verify_source','install_runtime'):
        monkeypatch.setattr(install,name,forbidden)
    with pytest.raises(SystemExit) as exit:
        install.main()
    assert exit.value.code==2


def test_scheduled_reuse_uses_exact_shared_receipt(setup, monkeypatch):
    env,target=setup
    import sys
    monkeypatch.setattr(sys, 'prefix', str(target / '.venv'))
    monkeypatch.setattr(install,'CURRENT_LINK',target)
    reused=install.selected_scheduled_sources(None,None,None)
    from lattice.scheduled_settings import resolve
    bound=resolve(target,data_root=env['config'].data_root)
    assert (reused.wrapper,reused.storage,reused.configuration)==(bound.wrapper,bound.storage,bound.configuration)
    assert install.selected_scheduled_sources(*vars(reused).values())==reused
    with pytest.raises(ValueError,match='all three'):
        install.selected_scheduled_sources(reused.wrapper,None,None)
    (target/'runtime.json').write_text('{}')
    with pytest.raises(ValueError,match='first setup'):
        install.selected_scheduled_sources(None,None,None)


def test_actual_independent_hash_loop_deadline(tmp_path):
    import sys,subprocess,time
    started=time.monotonic()
    with pytest.raises(subprocess.TimeoutExpired):
        install.run([sys.executable,'-c','import hashlib; exec("while True: hashlib.sha256(b"+repr(b"x".decode())+").digest()")'],cwd=tmp_path,capture=True,timeout=0.1)
    assert time.monotonic()-started<5


def test_restore_parser_observes_selected_limit(setup):
    env,target=setup
    saved=snapshot(env['config'].data_root)
    from lattice.snapshot import temporary_restored_snapshot
    from lattice.snapshot_index import InventoryLimits
    with pytest.raises(OSError):
        with temporary_restored_snapshot(saved,limits=InventoryLimits(document_bytes=1)):
            pytest.fail('restore discarded document limit')


@pytest.mark.parametrize('caller', ['restore', 'reuse', 'legacy', 'independent'])
def test_nested_actual_callers_share_selected_resources(setup, monkeypatch, caller):
    from lattice.snapshot import temporary_restored_snapshot
    from lattice.diagnostics import assess_backup
    from lattice.snapshot_index import current_resources
    env,target=setup
    saved=snapshot(env['config'].data_root)
    def work():
        if caller=='restore':
            with temporary_restored_snapshot(saved,limits=install.preparation_inventory_limits()) as restored:
                assert (restored/'lattice.sqlite3').is_file()
        elif caller=='reuse':
            assert install.reuse_rollback_snapshot(saved)==saved
        elif caller=='legacy':
            assert assess_backup(saved,limits=install.preparation_inventory_limits())['schema_version']
        else:
            assert install.independent_database_report(env['config'].data_root)['schema_version']
    with preparation_scope(PreparationLimits(spool_bytes=64*1024*1024,seconds=30)):
        work()
    with pytest.raises(PreparationDeferred,match='budget|spool|disk'):
        with preparation_scope(PreparationLimits(spool_bytes=1,seconds=30)):
            work()
    with pytest.raises(PreparationDeferred,match='deadline'):
        with preparation_scope(PreparationLimits(seconds=30)):
            current_resources().deadline=0
            work()


def test_parent_hash_loops_observe_shared_deadline(tmp_path,monkeypatch):
    from lattice.snapshot_index import current_resources
    from lattice import snapshot_verification,diagnostics,migration_permit
    path=tmp_path/'payload'; path.write_bytes(b'x'*2000000)
    for hash_call in (lambda:install.exact_sha256(path),lambda:snapshot_verification.file_identity(path),
                      lambda:diagnostics._verify_blob(path,__import__('hashlib').sha256(path.read_bytes()).hexdigest()),
                      lambda:migration_permit.file_digest(path)):
        with pytest.raises(PreparationDeferred,match='deadline'):
            with preparation_scope(PreparationLimits(seconds=30)):
                current_resources().deadline=0
                hash_call()


def test_actual_independent_legacy_verifier_spool_budget(setup, monkeypatch):
    from lattice import migration_permit

    env,target=setup
    saved=snapshot(env['config'].data_root)
    with preparation_scope(PreparationLimits(spool_bytes=64*1024*1024,seconds=30)):
        install.verify_candidate_backup(target,saved)
        # Keep the parent able to dispatch: pytest's anonymous capture files
        # belong to its process. The one-byte limit must reach the actual child
        # verifier rather than refuse this test before the child is launched.
        monkeypatch.setattr(migration_permit, 'current_preparation_limits',
            lambda: PreparationLimits(spool_bytes=1,seconds=30))
        with pytest.raises(RuntimeError,match='budget|spool|disk'):
            install.verify_candidate_backup(target,saved)


def test_first_import_uses_bounded_selected_work(lattice_env, tmp_path, monkeypatch):
    import hashlib
    from lattice import snapshot as snapshots, diagnostics
    root = lattice_env['config'].data_root
    destination = tmp_path/'canonical'
    for number in range(80):
        lattice_env['store'].blobs.put(f'extra retained blob {number}'.encode())
    token = (root/'operator-token').read_bytes() if (root/'operator-token').exists() else None
    monkeypatch.setattr(install, 'DEFAULT_DATA_ROOT', destination)
    monkeypatch.setattr(install, 'AXISVI_ROOT', tmp_path/'axis')
    def unbounded(*args, **kwargs):
        pytest.fail('first import reached an unbounded compatibility collection')
    for module, name in ((install,'capture_migration_baseline'), (install,'_filesystem_invariants'),
                         (snapshots,'_inventory'), (diagnostics,'_referenced_blobs')):
        monkeypatch.setattr(module, name, unbounded, raising=module is diagnostics)
    selected = PreparationLimits(files=900000, spool_bytes=64*1024*1024, row_bytes=1024*1024, seconds=60)
    from lattice.snapshot_index import current_resources
    native_copy = snapshots._CaptureProgress.copy
    copied = []
    def bounded_copy(progress, source, target, **kwargs):
        native_copy(progress,source,target,**kwargs)
        assert progress.work is not None, 'capture lost its bounded disk work state'
        assert not progress.source_hashes, 'source hashes accumulated in Python'
        database = progress.work.execute('PRAGMA database_list').fetchone()[2]
        assert any(path.resolve()==Path(database).resolve() for path in current_resources().paths)
        copied.append(source.name)
    monkeypatch.setattr(snapshots._CaptureProgress,'copy',bounded_copy)
    observed = []
    native = snapshots.restore_snapshot
    def restore(saved, staged, **kwargs):
        observed.append(kwargs)
        assert kwargs['limits'].document_bytes == selected.row_bytes
        assert kwargs['materialize_inventory'] is False
        return native(saved, staged, **kwargs)
    monkeypatch.setattr(snapshots,'restore_snapshot',restore)
    # Retain the import's evidence wrappers; cleanup is outside this proof.
    monkeypatch.setattr(install.shutil,'rmtree',lambda *args,**kwargs:None)
    with preparation_scope(selected):
        install.migrate_legacy_data(root)
    assert observed and len(copied) >= 80
    assert install.independent_database_report(destination)['schema_version'] == 17
    assert (destination/'blobs').is_dir()
    for number in range(80):
        data = f'extra retained blob {number}'.encode()
        digest = hashlib.sha256(data).hexdigest()
        assert (destination/'blobs'/digest[:2]/digest).read_bytes() == data
    if token is not None:
        assert (destination/'operator-token').read_bytes() == token


def test_first_import_schema16_and_resource_refusals(tmp_path, monkeypatch):
    import subprocess, sys
    from lattice import snapshot as snapshots
    from lattice.diagnostics import assess_data_root
    from lattice.snapshot_index import InventoryLimits
    root = tmp_path/'legacy16'
    script = '''import sys,hashlib
from pathlib import Path
from lattice import store, LatticeConfig
from lattice.contracts import ProjectCreate
sys.path.insert(0,'tests/fixtures')
from schema16_seed import SCHEMA16_DDL_SHA256
ddl=store.DDL.replace("'reserved','sealed','dispatched','terminal','withdrawn'", "'reserved','sealed','dispatched','terminal'")
assert hashlib.sha256(ddl.encode()).hexdigest()==SCHEMA16_DDL_SHA256
store.DDL=ddl
store.SCHEMA_VERSION=16
store.LatticeStore._migrate_external_withdrawal=lambda *_:None
root=Path(sys.argv[1])
source=store.LatticeStore(LatticeConfig(data_root=root,axisvi_root=None))
source.create_project(ProjectCreate(title='First import schema16'))
source.blobs.put(b'first retained blob')
source.blobs.put(b'second retained blob')
'''
    command=[sys.executable,'-B','-c',script,str(root)]
    result=subprocess.run(command,cwd=install.SOURCE_ROOT,capture_output=True,timeout=30)
    (tmp_path/'schema16-command.json').write_text(json.dumps(command))
    (tmp_path/'schema16.log').write_bytes(result.stdout+result.stderr)
    assert result.returncode==0,result.stderr.decode()
    monkeypatch.setattr(install,'AXISVI_ROOT',tmp_path/'axis')
    monkeypatch.setattr(install.shutil,'rmtree',lambda *args,**kwargs:None)
    before = assess_data_root(root)['state_digest']
    for label, selected in (
        ('spool',PreparationLimits(spool_bytes=1)),
        ('files',PreparationLimits(files=1)),
        ('document',PreparationLimits(row_bytes=1)),
    ):
        destination=tmp_path/label
        monkeypatch.setattr(install,'DEFAULT_DATA_ROOT',destination)
        with pytest.raises(PreparationDeferred, match='budget|spool|limit|disk'):
            with preparation_scope(selected):
                install.migrate_legacy_data(root)
        assert not destination.exists()
    destination=tmp_path/'canonical16'
    monkeypatch.setattr(install,'DEFAULT_DATA_ROOT',destination)
    with preparation_scope(PreparationLimits(files=900000,spool_bytes=64*1024*1024,seconds=60)):
        install.migrate_legacy_data(root)
    assert assess_data_root(root)['state_digest']==before
    assert assess_data_root(destination)['schema_version']==17
    # The same public restore entry used by import must actually enforce the
    # selected parser budget, rather than only carrying an unused argument.
    saved=next(tmp_path.glob('.lattice-legacy-snapshot-*/*/snapshot.json')).parent
    with pytest.raises(PreparationDeferred,match='document|limit'):
        with preparation_scope(PreparationLimits()):
            snapshots.restore_snapshot(saved,tmp_path/'refused-restore',limits=InventoryLimits(document_bytes=1),materialize_inventory=False)
    assert not (tmp_path/'refused-restore').exists()


@pytest.mark.parametrize('last_chunk', [False, True])
def test_hash_deadline_expires_during_consumption(tmp_path,monkeypatch,last_chunk):
    import hashlib
    from lattice import diagnostics, snapshot_verification, migration_permit, snapshot as snapshots
    from lattice.snapshot_index import current_resources
    path=tmp_path/'payload'
    path.write_bytes(b'x'*(3*1024*1024 if not last_chunk else 64))
    expected=hashlib.sha256(path.read_bytes()).hexdigest()
    native=hashlib.sha256
    calls=[]
    class ExpiringDigest:
        def __init__(self,*args,**kwargs):
            self.inner=native(*args,**kwargs)
        def update(self,chunk):
            calls.append(len(chunk))
            self.inner.update(chunk)
            current_resources().deadline=0
        def hexdigest(self):
            return self.inner.hexdigest()
    hashes=(lambda:install.exact_sha256(path), lambda:migration_permit.file_digest(path),
            lambda:diagnostics._verify_blob(path,expected), lambda:snapshot_verification.file_identity(path),
            lambda:snapshots._sha256_file(path))
    monkeypatch.setattr(hashlib,'sha256',ExpiringDigest)
    for hash_call in hashes:
        calls.clear()
        with pytest.raises(PreparationDeferred,match='deadline'):
            with preparation_scope(PreparationLimits(seconds=30)):
                hash_call()
                pytest.fail('expired hash returned successful evidence')
        assert len(calls)==1


def _require_rollback_descriptors(monkeypatch):
    from lattice import snapshot as snapshots
    native = snapshots.verify_snapshot
    observed = []
    def verify(saved, **kwargs):
        assert kwargs.get('materialize_inventory') is False, 'rollback requested inventory list materialization'
        result = native(saved, **kwargs)
        if result['contract_version'] == 'LatticeBackup/4.0':
            assert isinstance(result['inventory'], dict), 'Backup/4 rollback lost its inventory descriptor'
        observed.append(result['contract_version'])
        return result
    monkeypatch.setattr(snapshots, 'verify_snapshot', verify)
    return observed


def test_backup4_rollback_uses_inventory_descriptor(setup, monkeypatch):
    from contextlib import closing
    import sqlite3
    from lattice.contracts import ProjectCreate
    env, _target = setup
    root = env['config'].data_root
    saved = snapshot(root)
    expected = json.loads((saved/'snapshot.json').read_bytes())['state_digest']
    failed = env['store'].create_project(ProjectCreate(title='failed candidate retained by Backup/4 rollback'))
    observed = _require_rollback_descriptors(monkeypatch)
    with preparation_scope(PreparationLimits()):
        install.restore_upgrade_database(saved)
    assert observed == ['LatticeBackup/4.0']
    from lattice.diagnostics import assess_data_root
    assert assess_data_root(root)['state_digest'] == expected
    with closing(sqlite3.connect(root/'lattice.sqlite3')) as db:
        assert db.execute('SELECT count(*) FROM projects WHERE project_id=?', (failed['project_id'],)).fetchone() == (0,)
    archives = list((root/'acceptance/failed-upgrades').glob('*/lattice.sqlite3'))
    assert len(archives) == 1
    with closing(sqlite3.connect(archives[0])) as db:
        assert db.execute('SELECT title FROM projects WHERE project_id=?', (failed['project_id'],)).fetchone() == (failed['title'],)


@pytest.mark.parametrize('fault', ['none', 'corrupt', 'wrong-logical-state', 'wrong-schema', 'wrong-migrations'])
def test_rollback_descriptors_preserve_wal_and_pre_displacement_validation(rollback_wal, tmp_path, monkeypatch, fault):
    # Extend the established WAL/state/schema/migration oracle, retaining all of
    # its archive, prior-restart and active-byte assertions at the real caller.
    from test_snapshot_legacy_readers import (
        test_rollback_restores_declared_wal_before_prior_restart,
        test_rollback_rejects_bad_stage_before_replacing_active,
    )
    observed = _require_rollback_descriptors(monkeypatch)
    with preparation_scope(PreparationLimits()):
        if fault == 'none':
            test_rollback_restores_declared_wal_before_prior_restart(rollback_wal, tmp_path, monkeypatch)
        else:
            test_rollback_rejects_bad_stage_before_replacing_active(rollback_wal, monkeypatch, fault)
    assert observed, 'actual rollback verifier was not reached'


@pytest.mark.parametrize('site', ['reuse', 'rehearsal-before', 'rehearsal-after', 'rollback-staged', 'rollback-final'])
@pytest.mark.parametrize('direction', ['above-default', 'below-default'])
def test_legacy_callers_honor_selected_document_limit(setup, monkeypatch, site, direction):
    from lattice import diagnostics
    from lattice.snapshot_index import DEFAULT_LIMITS, SnapshotResourceRefusal
    env, target = setup
    root = env['config'].data_root
    saved = snapshot(root)
    default = DEFAULT_LIMITS.document_bytes
    selected = PreparationLimits(row_bytes=default*2 if direction == 'above-default' else 64*1024)
    document_size = default+1024 if direction == 'above-default' else selected.row_bytes+1024
    native = diagnostics.assess_data_root
    calls = []
    reached = []
    class AssessmentReached(Exception):
        """End a planted post-baseline assessment before preservation resumes."""

    def assess(data_root, **kwargs):
        # Preceding snapshot verification remains real and clean. Plant the
        # document only when the named caller reaches its own assessment, so a
        # different selected-limit boundary cannot mask the omitted argument.
        if Path(data_root).resolve() != saved.resolve():
            calls.append(kwargs.get('database_path'))
            # Retained rehearsal also checks the restored baseline immediately
            # before migration; the post-migration assessment is its third read.
            index = 3 if site == 'rehearsal-after' else 2 if site == 'rollback-final' else 1
            if len(calls) == index:
                journal = Path(data_root)/'model-runs'/'selected-document-fixture'
                journal.mkdir(parents=True)
                start = {'event':'start', 'invocation_id':journal.name, 'padding':'x'*document_size}
                (journal/'start.json').write_text(json.dumps(start))
                for name in ('stdout.log', 'stderr.log', 'progress.jsonl'):
                    (journal/name).write_bytes(b'')
                (journal/'terminal.json').write_text(json.dumps({'event':'finish', 'invocation_id':journal.name, 'stdout_bytes':0, 'stderr_bytes':0}))
                actual_size = (journal/'start.json').stat().st_size
                assert min(default, selected.row_bytes) < actual_size < max(default, selected.row_bytes)
                # The default oracle establishes the input is valid below its
                # ceiling, and that a raised selection must cross that ceiling.
                original_kwargs = {k:v for k,v in kwargs.items() if k != 'limits'}
                if direction == 'above-default':
                    with pytest.raises(SnapshotResourceRefusal, match='document exceeds byte limit'):
                        native(data_root, **original_kwargs)
                else:
                    assert native(data_root, **original_kwargs)['model_runs']['terminal_count'] == 1
                reached.append((site, actual_size))
                if site == 'rehearsal-after' and direction == 'above-default':
                    result = native(data_root, **kwargs)
                    assert result['model_runs']['terminal_count'] == 1
                    # These files were deliberately added after the baseline.
                    # Limit propagation is proven here; they cannot qualify as
                    # preserved migration output, so stop at this exact seam.
                    raise AssessmentReached
        return native(data_root, **kwargs)
    monkeypatch.setattr(diagnostics, 'assess_data_root', assess)
    def work():
        if site == 'reuse':
            assert install.reuse_rollback_snapshot(saved) == saved
        elif site.startswith('rehearsal-'):
            install.qualify_candidate_migration(target, saved)
        else:
            install.restore_upgrade_database(saved)
    with preparation_scope(selected):
        if direction == 'below-default':
            with pytest.raises(SnapshotResourceRefusal, match='document exceeds byte limit'):
                work()
        elif site == 'rehearsal-after':
            with pytest.raises(AssessmentReached):
                work()
        else:
            work()
    assert len(reached) == 1, 'named actual legacy assessment was not reached'
    if site == 'rollback-staged':
        assert calls[0] is not None
    elif site == 'rollback-final':
        assert calls[0] is not None and calls[1] is None


