"""Retained installer rehearsal stages; receipts never grant migration authority.

The published restore and preservation spool are independent checkpoints. An
interrupted migration is revalidated, never dispatched again. A kernel lock is
inherited by the native migration child so parent death cannot admit a racer.
"""
from __future__ import annotations

import fcntl
import hashlib
import json
import os
from pathlib import Path
import resource
import shutil
import time
import uuid

from lattice.canonical import canonical_bytes, generated_object, strict_json_loads
from lattice.migration_permit import Preservation, current_preparation_limits, destination_identity
from lattice.snapshot import restore_snapshot, verify_snapshot
from lattice.runtime_attestation import tree_inventory
from lattice.snapshot_index import read_bounded_document


IMPORT_PROBE = '''import json
from pathlib import Path
import lattice
from lattice import store,config,migration_permit,snapshot
print(json.dumps(dict(modules={name:str(Path(module.__file__).resolve()) for name,module in
    [('lattice',lattice),('store',store),('config',config),('migration_permit',migration_permit),('snapshot',snapshot)]},
    schema_version=store.SCHEMA_VERSION)))
'''
STAGES = ('restore', 'baseline', 'migration', 'verification')


def _read(installer, path):
    return strict_json_loads(read_bounded_document(path, installer.preparation_inventory_limits()))


def _verify_restored_payload(installer, snapshot, root):
    """Revalidate a published restore whose stage acknowledgement was lost."""
    from lattice.snapshot import iter_snapshot_inventory, iter_inventory
    from lattice.snapshot_index import SnapshotIndex
    limits = installer.preparation_inventory_limits()
    manifest = _read(installer, snapshot/'snapshot.json')
    if manifest['contract_version'] == 'LatticeBackup/5.0':
        from lattice.historical_restore import check_boundary, _prove_restored_payload
        boundary = check_boundary(root, limits=limits)
        if boundary is None:
            raise installer.RollbackSnapshotStale('retained restore has no historical boundary')
        body = boundary['body']
        source = body['sources']['manifest']['content_ref'].removeprefix('lattice:blob/')
        if source != installer.exact_sha256(snapshot/'snapshot.json'):
            raise installer.RollbackSnapshotStale('retained restore references a different snapshot')
        _prove_restored_payload(snapshot, root, manifest, boundary['reference'], body['sources'], limits)
        return
    # Legacy restore does not transform the database or publish a receipt.
    # Reconstruct the expected uncompressed inventory from its sealed manifest.
    with SnapshotIndex(limits=limits) as index:
        for item in iter_snapshot_inventory(snapshot, manifest, limits=limits):
            if item['path'] == 'lattice.sqlite3.gz':
                item = {**item, 'path': 'lattice.sqlite3',
                        'sha256': manifest['database']['sha256'],
                        'byte_count': manifest['database']['byte_count']}
            index.add('declared', item)
        for item in iter_inventory(root, limits=limits):
            index.add('actual', item)
        index.prove_membership()


def _binding(installer, target, snapshot):
    """Content identities, not clocks, cover the implementation/input closure."""
    manifest = _read(installer, target/'runtime.json')
    package = Path(manifest['module_locations']['lattice']).resolve(strict=True).parent
    actual = tree_inventory(package)
    if manifest['source_trees'] != {'lattice': actual}:
        raise installer.RollbackSnapshotStale('candidate package bytes differ from manifest before rehearsal')
    implementation = {}
    # The source functions do restore, independent ledger checking, preservation
    # and permit authorization. Bind their whole package, not just this wrapper.
    import lattice
    implementation['lattice'] = hashlib.sha256(canonical_bytes(tree_inventory(Path(lattice.__file__).resolve().parent))).hexdigest()
    for path in (Path(installer.__file__).resolve(), Path(__file__).resolve()):
        implementation[str(path)] = installer.exact_sha256(path)
    interpreter = target/'.venv/bin/python'
    config = target/'.venv/pyvenv.cfg'
    return dict(contract_version='LatticeInstallerRehearsal/1.0',
        target=str(target), snapshot=str(snapshot),
        snapshot_manifest_sha256=installer.exact_sha256(snapshot/'snapshot.json'),
        candidate_manifest_sha256=installer.exact_sha256(target/'runtime.json'),
        candidate_tree_sha256=hashlib.sha256(canonical_bytes(actual)).hexdigest(),
        interpreter=dict(path=str(interpreter), resolved=str(interpreter.resolve(strict=True)),
                         sha256=installer.exact_sha256(interpreter),
                         configuration_sha256=installer.exact_sha256(config)),
        implementation=implementation, preparation=current_preparation_limits().identity(),
        store_configuration=dict(axisvi_root=None, workflow_pack_roots_extra=[]))


def qualify(installer, target, snapshot, *, evidence=None):
    target, snapshot = Path(target).resolve(strict=True), Path(snapshot).resolve(strict=True)
    binding = _binding(installer, target, snapshot)
    key = hashlib.sha256(canonical_bytes(binding)).hexdigest()
    home = (Path(evidence) if evidence is not None else
            installer.DEFAULT_DATA_ROOT/'runtime/migration-rehearsals'/key).resolve()
    # Neither an explicit evidence directory nor its restored payload may be a
    # source/candidate ancestor or descendant. Never restore over an input.
    for protected in (snapshot, target):
        if home == protected or home.is_relative_to(protected) or protected.is_relative_to(home):
            raise installer.RollbackSnapshotStale('rehearsal evidence overlaps an immutable input')
    if home == installer.DEFAULT_DATA_ROOT.resolve() or (installer.DEFAULT_DATA_ROOT.resolve()).is_relative_to(home):
        raise installer.RollbackSnapshotStale('rehearsal evidence overlaps canonical state')
    home.mkdir(mode=0o700, parents=True, exist_ok=True)
    descriptor = os.open(home/'rehearsal.lock', os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise BlockingIOError(f'rehearsal or surviving migration still owns {home}') from error
        return _qualify(installer, target, snapshot, home, binding, descriptor)
    finally:
        os.close(descriptor)


def _qualify(installer, target, snapshot, home, binding, descriptor):
    started = time.monotonic()
    root, plan_path, checkpoint_path = home/'data', home/'binding.json', home/'checkpoint.json'
    def write(path, value):
        installer.write_atomic(path, canonical_bytes(value), mode=0o600)
    if plan_path.exists():
        if _read(installer, plan_path) != binding:
            raise installer.RollbackSnapshotStale(f'rehearsal snapshot/candidate/source/config binding changed: {plan_path}')
    else:
        # Existing work with no bound plan is not eligible for adoption.
        if root.exists() or checkpoint_path.exists():
            raise installer.RollbackSnapshotStale('unbound rehearsal payload or checkpoint')
        write(plan_path, binding)
    resuming = checkpoint_path.exists()
    checkpoint = _read(installer, checkpoint_path) if resuming else dict(completed={}, active=None)
    completed = checkpoint['completed']
    if (checkpoint['active'] not in (*STAGES, None) or set(completed) - set(STAGES)
            or any(stage in completed and any(previous not in completed for previous in STAGES[:i])
                   for i, stage in enumerate(STAGES))):
        raise installer.RollbackSnapshotStale('rehearsal checkpoint stage order differs')
    # Checkpoint hashes protect the separately retained stage receipts.
    for stage, digest in completed.items():
        if installer.exact_sha256(home/(stage+'.json')) != digest:
            raise installer.RollbackSnapshotStale('rehearsal stage receipt binding changed: '+stage)
    elapsed_before = checkpoint.get('elapsed_seconds', 0)
    def status(phase, *, error=None):
        elapsed = time.monotonic()-started
        usage = resource.getrusage(resource.RUSAGE_SELF)
        detail = dict(phase=phase, completed=[s for s in STAGES if s in completed], active=checkpoint['active'],
            remaining=[s for s in STAGES if s not in completed], failed=error,
            latest_checkpoint=next((s for s in reversed(STAGES) if s in completed), None),
            latest_result=str(home/'verification.json') if 'verification' in completed else None,
            elapsed_seconds=elapsed_before+elapsed, elapsed_seconds_this_process=elapsed,
            eta_seconds=None, eta_qualification='stage durations not calibrated',
            cpu_seconds=usage.ru_utime+usage.ru_stime, max_rss_platform_units=usage.ru_maxrss,
            free_bytes=shutil.disk_usage(home).free,
            progress_files=checkpoint.get('progress_files', []),
            throughput='per-stage counters in native restore/preservation status', retained_data=str(root))
        write(home/'status.json', detail)
    def active(stage):
        checkpoint['active'] = stage
        checkpoint['elapsed_seconds'] = elapsed_before+time.monotonic()-started
        write(checkpoint_path, checkpoint)
        status(stage)
    def admit(stage, result):
        write(home/(stage+'.json'), result)
        completed[stage] = installer.exact_sha256(home/(stage+'.json'))
        checkpoint['active'] = None
        checkpoint['elapsed_seconds'] = elapsed_before+time.monotonic()-started
        write(checkpoint_path, checkpoint)
        status(stage+'-complete')

    def report():
        from lattice.diagnostics import assess_data_root
        if _read(installer, snapshot/'snapshot.json').get('contract_version') == 'LatticeBackup/5.0':
            return installer.independent_database_report(root)
        return assess_data_root(root, limits=installer.preparation_inventory_limits())

    try:
        active_before = checkpoint['active']
        status('checking-imports')
        observed = installer.preflight_candidate_imports(target)
        write(home/'import-preflight.json', observed)
        # Reuse requires revalidation of source bytes, not trust in copy flags.
        # Initial restore already performs this; do not duplicate its full scan.
        if completed or active_before is not None:
            status('revalidating-snapshot')
            verify_snapshot(snapshot, materialize_inventory=False, limits=installer.preparation_inventory_limits())
        if 'restore' not in completed:
            active('restore')
            print(f'Restoring retained migration rehearsal copy: {root}', flush=True)
            if not root.exists():
                checkpoint['progress_files'] = [str(home/('.data.restore-'+binding['snapshot_manifest_sha256']+'.work')/'status.json')]
                active('restore')
                restore_snapshot(snapshot, root, limits=installer.preparation_inventory_limits(), materialize_inventory=False)
            else:
                _verify_restored_payload(installer, snapshot, root)
            captured = report()
            admit('restore', dict(destination_identity=destination_identity(root), captured=captured))
        restored = _read(installer, home/'restore.json')
        if destination_identity(root) != restored['destination_identity']:
            raise installer.RollbackSnapshotStale('retained rehearsal destination identity changed')
        if 'baseline' not in completed:
            if resuming:
                _verify_restored_payload(installer, snapshot, root)
            active('baseline')
            # An incomplete spool remains diagnostic evidence. Do not overwrite
            # it; a new attempt has a distinct path, then is admitted by receipt.
            attempt = home/'baselines'/uuid.uuid4().hex/'originals.sqlite3'
            checkpoint['progress_files'] = [str(attempt.with_suffix('.status.json'))]
            active('baseline')
            before = Preservation(attempt, limits=current_preparation_limits()).capture(root)
            digest = installer.exact_sha256(before.path)
            admit('baseline', dict(path=str(before.path), sha256=digest, rows=before.counts(),
                                   files=before.file_count, hashed_bytes=before.bytes))
        baseline = _read(installer, home/'baseline.json')
        baseline_path = Path(baseline['path'])
        if not baseline_path.resolve(strict=True).is_relative_to(home/'baselines'):
            raise installer.RollbackSnapshotStale('rehearsal baseline path is outside retained home')
        if installer.exact_sha256(baseline_path) != baseline['sha256']:
            raise installer.RollbackSnapshotStale('rehearsal preservation spool changed')
        before = Preservation(baseline_path, limits=current_preparation_limits())
        before.file_count, before.bytes = baseline['files'], baseline['hashed_bytes']
        if before.counts() != baseline['rows']:
            raise installer.RollbackSnapshotStale('rehearsal preservation counts changed')
        catalog = installer.candidate_provider_profile_catalog(target)
        checked = None
        if 'migration' not in completed:
            uncertain = active_before == 'migration'
            if not uncertain:
                # Restored schema and rows are independently checked against the
                # admitted baseline immediately before creating a new permit.
                before.verify(root, catalog={})
                current = report()
                if (current['state_digest'], current['schema_version']) != (restored['captured']['state_digest'], restored['captured']['schema_version']):
                    raise installer.RollbackSnapshotStale('retained restored baseline changed before migration')
                active('migration')
                command = installer.rehearse_candidate_initialization(target, snapshot, root, home,
                                                                       recovery_descriptor=descriptor)
            else:
                # Lock acquisition proves no inherited migration is still alive.
                # Only a native successful return after its exact grant can be
                # reconciled; a partial/failed attempt is never run a second time.
                command = _read(installer, home/'initialization-command.json')['command'] if (home/'initialization-command.json').exists() else None
            completion = home/'initialization-complete.json'
            grant = home/'initialization-grant.json'
            if not completion.exists() or not grant.exists():
                raise installer.RollbackSnapshotStale('uncertain migration has no complete native return; retained for inspection, never redispatched')
            expected_completion = dict(root=str(root.resolve()), module=observed['modules']['store'],
                grant_sha256=installer.exact_sha256(grant),
                command_sha256=installer.exact_sha256(home/'initialization-command.json'))
            if _read(installer, completion) != expected_completion:
                raise installer.RollbackSnapshotStale('retained native completion binding differs')
            request = _read(installer, grant)
            expected_grant = dict(contract='LatticeMigrationRehearsal/1.0', root=str(root.resolve()),
                current_schema=restored['captured']['schema_version'], target_schema=observed['schema_version'],
                module=observed['modules']['store'], pid=request.get('pid'), destination_identity=restored['destination_identity'])
            if request != expected_grant or type(request.get('pid')) is not int:
                raise installer.RollbackSnapshotStale('retained migration grant binding differs')
            # Even a zero exit/return is only candidate evidence. Validate actual
            # preserved rows/files and the independent ledger before admission.
            before.verify(root, catalog=catalog)
            migrated = report()
            if migrated['schema_version'] != migrated['expected_schema_version']:
                raise installer.RollbackSnapshotStale('candidate migration did not reach the supported schema')
            admit('migration', dict(command=command, report=migrated,
                completion_sha256=installer.exact_sha256(completion), grant_sha256=installer.exact_sha256(grant),
                command_sha256=installer.exact_sha256(home/'initialization-command.json')))
            checked = migrated
        migrated = _read(installer, home/'migration.json')
        for name, digest in (('initialization-complete.json', migrated['completion_sha256']),
                             ('initialization-grant.json', migrated['grant_sha256']),
                             ('initialization-command.json', migrated['command_sha256'])):
            if installer.exact_sha256(home/name) != digest:
                raise installer.RollbackSnapshotStale('retained migration native receipt changed')
        active('verification')
        # This comparison is required on every resume, including a previously
        # qualified run. A stale receipt can never accept a corrupted payload.
        if checked is None:
            before.verify(root, catalog=catalog)
            checked = report()
        if checked != migrated['report']:
            raise installer.RollbackSnapshotStale('retained migrated state changed after admission')
        if _binding(installer, target, snapshot) != binding:
            raise installer.RollbackSnapshotStale('rehearsal inputs changed during qualification')
        receipt = dict(generated_object=generated_object(kind='lattice-candidate-migration',
            schema_name='lattice-candidate-migration', subject=f'lattice:upgrade:{target.name}', role='snapshot',
            sources=[dict(ref='file:'+str(plan_path), revision=None, sha256=installer.exact_sha256(plan_path)),
                     dict(ref='file:'+str(home/'migration.json'), revision=None, sha256=completed['migration'])],
            producer_name='lattice-installer', producer_version='4.2.0'),
            contract_version='LatticeCandidateMigration/1.0', runtime_id=target.name, command=migrated['command'],
            before=restored['captured'], after=checked, preserved_rows=baseline['rows'],
            candidate_provider_profile_catalog=catalog, preparation=binding['preparation'],
            preservation_spool=str(baseline_path), preserved_file_count=baseline['files'],
            copy_retention='retained: independent restored rehearsal, diagnosis and resumption',
            restored_root=str(root), binding_sha256=installer.exact_sha256(plan_path))
        # An existing immutable receipt is reused after independent revalidation.
        if 'verification' not in completed:
            admit('verification', receipt)
        checkpoint['active'] = None
        write(checkpoint_path, checkpoint)
        status('complete')
        print(f'Candidate retained-store migration qualified: {home / "verification.json"}', flush=True)
        return home/'verification.json'
    except BaseException as error:
        # Never turn an exception into a successful empty result, nor erase a
        # checkpoint. Status is operational; the bound stage receipts govern reuse.
        try:
            status('failed', error=dict(type=type(error).__name__, message=str(error)))
        except Exception as status_error:
            error.add_note(f'rehearsal status could not be retained: {status_error}')
        raise


def main():
    import argparse
    from ops import install
    from lattice.migration_permit import PreparationLimits, preparation_scope
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--candidate', type=Path, required=True)
    parser.add_argument('--snapshot', type=Path, required=True)
    parser.add_argument('--evidence', type=Path, required=True)
    parser.add_argument('--preparation-limits', type=Path, required=True)
    args = parser.parse_args()
    limits = PreparationLimits.from_mapping(json.loads(args.preparation_limits.read_bytes()))
    with preparation_scope(limits):
        qualify(install, args.candidate, args.snapshot, evidence=args.evidence)


if __name__ == '__main__':
    main()
