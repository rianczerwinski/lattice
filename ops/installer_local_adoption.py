"""Verified local rollback identity adoption; no database restore or migration.

The existing exact logical comparator runs while our native BEGIN IMMEDIATE
already owns the writer and has made no writes. Its separate read connection
therefore sees the same committed database through completion of the append.
"""
from contextlib import closing
import copy
import hashlib
import json
from pathlib import Path
import sqlite3
import threading
import time
import uuid
import urllib.error

CONTRACT = 'LatticeLocalRollbackAdoption/1.0'


def sha(path):
    h = hashlib.sha256()
    with Path(path).open('rb') as stream:
        for part in iter(lambda: stream.read(1024 * 1024), b''):
            h.update(part)
    return h.hexdigest()


def read(path):
    return json.loads(Path(path).read_bytes())


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def save(i, path, value):
    i.write_atomic(path, json.dumps(value, sort_keys=True, indent=2).encode(), mode=0o600)


def store_access(root):
    from lattice import LatticeConfig, LatticeStore
    from lattice.blob_store import BlobStore
    store = object.__new__(LatticeStore)
    store.config = LatticeConfig(data_root=root, axisvi_root=None)
    store.blobs = BlobStore(root / 'blobs')
    store._write_lock = threading.RLock()
    return store


def record_base(record):
    value = copy.deepcopy(record)
    value.pop('admission', None)
    value.pop('local_rollback_adoption', None)
    return value


def heads(db):
    return {table: list(db.execute(f'SELECT count(*),coalesce(max(seq),0) FROM {table}').fetchone())
            for table in ('events', 'append_integrity', 'ledger_changes')}


def adopt(i, original, operation, *, compare, fault=lambda point: None):
    """Caller owns installer and candidate-writer locks; this owns SQL writer."""
    from lattice import maintenance
    from lattice.canonical import canonical_bytes, sha256_bytes, stamp
    from ops import installer_local_rollback as local
    current_record = i.read_maintenance_record()
    require(current_record is not None and current_record['phase'] == 'restored', 'only a retained restored operation is eligible')
    require(record_base(current_record) == record_base(original), 'installer recovery binding changed')
    require(original.get('publication_mode', 'paired') in ('paired', 'service-only-preserve-backup'), 'unsupported local recovery mode')
    home = Path(original['local_rollback'])
    require(home == Path(original['snapshot']) == Path(original['migration_evidence']), 'rollback homes differ')
    manifest = local.verify(i, home)
    restored = read(home / 'restore.json')
    binding = read(home / 'binding.json')
    require(restored.get('phase') == 'complete' and restored.get('image_sha256') == manifest['image_sha256'], 'local restore is incomplete or differs')
    require(binding['candidate'] == manifest['candidate_manifest_sha256']
            and binding.get('preserved_backup') == original['prior'].get('preserved_backup')
            and binding.get('publication_mode', 'paired') == original.get('publication_mode', 'paired'), 'local restore binding differs')
    for path, digest in binding['source'].items():
        require(sha(path) == digest, 'bound recovery source changed: ' + path)
    prior = i.decode_publication_state(original['prior'])
    i.verify_preserved_backup(prior)
    require(i.recapture_publication_state(prior) == prior, 'prior publication controls changed')
    with closing(sqlite3.connect((home/'lattice.sqlite3').as_uri()+'?mode=ro&immutable=1', uri=True)) as sealed:
        sealed.row_factory = sqlite3.Row
        source_hold = maintenance.state(sealed)
        source_heads = heads(sealed)
        source_schema = [tuple(row) for row in sealed.execute('SELECT type,name,tbl_name,sql FROM sqlite_schema ORDER BY name')]
        source_sequences = dict(sealed.execute('SELECT name,seq FROM sqlite_sequence'))
    control = original['admission']
    require(source_hold['phase'] == 'frozen' and source_hold['event_id'] == control['event_id']
            and source_hold['identity'] == control['identity']
            and source_hold['maintenance_id'] == control['maintenance_id']
            and source_hold['owner'] == control['owner'] and control['pending_request'] is None,
            'sealed source hold differs from installer admission')
    proof = dict(contract_version=CONTRACT, kind='verified-local-upgrade-rollback',
                 operation=str(operation.resolve()), image_sha256=manifest['image_sha256'],
                 snapshot_sha256=sha(home/'snapshot.json'), restore_sha256=sha(home/'restore.json'),
                 binding_sha256=sha(home/'binding.json'), source_event_id=source_hold['event_id'],
                 source_identity=source_hold['identity'])
    access = store_access(i.DEFAULT_DATA_ROOT)
    intent_path = operation / 'intent.json'
    with access.transaction(_maintenance_control=True) as db:
        current = maintenance.state(db)
        actual = maintenance.identity(access, db)
        require(all(actual[k] == source_hold['identity'][k] for k in
                    ('root','root_device','root_inode','schema_origin')), 'restored root or schema origin differs')
        if intent_path.exists():
            intent = read(intent_path)
            require(intent['proof'] == proof and intent['target_identity'] == actual
                    and intent['original_record'] == original, 'retained adoption intent differs')
        else:
            require(current == source_hold and current_record['admission'] == control, 'unrecognized successor before adoption')
            intent = dict(operation_id=uuid.uuid4().hex, proof=proof, target_identity=actual,
                          source_hold=source_hold, source_heads=source_heads, original_record=original)
            save(i, intent_path, intent)
        adoption = {**proof, 'operation_id': intent['operation_id'], 'intent_sha256': sha(intent_path),
                    'target_identity': actual}
        if current['phase'] == 'frozen':
            active = maintenance.blockers(db)
            require(not active['items'] and not active['truncated'], 'active work prevents local adoption')
        if current == source_hold:
            # There are no writes before compare. BEGIN IMMEDIATE prevents any
            # competing commit while the independent read oracle runs.
            compare(i, home, migrated=False)
            require(maintenance.state(db) == source_hold and maintenance.identity(access, db) == actual,
                    'source hold or database changed during comparison')
            i.verify_preserved_backup(prior)
            require(i.recapture_publication_state(prior) == prior, 'publication controls changed during comparison')
            save(i, operation/'proof-before-commit.json', dict(intent_sha256=sha(intent_path),
                 compared='native exact logical rows, schema, sequences and integrity', writer_reserved=True))
            payload = {k:v for k,v in source_hold.items() if k != 'event_id'}
            payload.update(identity=actual, previous_event_id=source_hold['event_id'],
                           request_sha256=sha256_bytes(canonical_bytes(intent)), changed_at=stamp(),
                           restore_adoption=adoption)
            event_id = access._event(db, project_id=None, event_type=maintenance.EVENT,
                                    subject_type='maintenance', subject_id=maintenance.SUBJECT, payload=payload)
            result = {**payload, 'event_id': event_id}
            fault('before_commit')
        else:
            require(current.get('restore_adoption') == adoption and current['identity'] == actual
                    and current['maintenance_id'] == control['maintenance_id'] and current['owner'] == control['owner'],
                    'current hold is not this exact adoption')
            if current['phase'] == 'frozen':
                require(current.get('previous_event_id') == source_hold['event_id'], 'foreign frozen successor')
                expected = {k:list(v) for k,v in source_heads.items()}
                for table in ('events','append_integrity'):
                    expected[table] = [x+1 for x in expected[table]]
                require(heads(db) == expected, 'foreign writes after adoption')
                require([tuple(row) for row in db.execute('SELECT type,name,tbl_name,sql FROM sqlite_schema ORDER BY name')] == source_schema, 'foreign schema after adoption')
                sequences = dict(source_sequences)
                for table in ('events', 'append_integrity'):
                    sequences[table] = sequences.get(table, 0)+1
                require(dict(db.execute('SELECT name,seq FROM sqlite_sequence')) == sequences, 'foreign sequence after adoption')
                access._validate_integrity(db)
                result = current
            else:
                # A release request is persisted by AdmissionHandover before
                # dispatch. It alone authorizes recovering/serving successors.
                pending = current_record['admission'].get('pending_request')
                from lattice.contracts import MaintenanceTransitionV1
                if pending:
                    wire = MaintenanceTransitionV1.model_validate(pending).model_dump(mode='json', exclude={'restore_receipt','source_identity'})
                    require(pending['action']=='release' and pending['identity']==actual
                            and pending['maintenance_id']==control['maintenance_id'] and pending['owner']==control['owner']
                            and current.get('request_sha256')==sha256_bytes(canonical_bytes(wire)), 'release request binding differs')
                else:
                    require(current_record['admission']['phase']=='serving'
                            and current_record['admission']['event_id']==current['event_id'], 'serving acknowledgment differs')
                require(current['phase'] in ('recovering','serving'), 'unrecorded release successor')
                result = current
    fault('after_commit')
    updated = copy.deepcopy(current_record)
    if result['phase'] == 'frozen':
        updated['admission'].update(identity=actual, event_id=result['event_id'], phase='frozen', pending_request=None)
    # Preserve native pending release bytes if a response was lost.
    updated['local_rollback_adoption'] = adoption
    save(i, i.maintenance_record_path(), updated)
    save(i, operation/'adoption.json', dict(event_id=result['event_id'], adoption=adoption))
    fault('after_reconcile')
    return updated, prior


def exact_endpoint(i, client, target, version, *, seconds=300, clock=time.monotonic, sleep=time.sleep):
    from lattice.client import LatticeClientError
    from lattice.outport import resolve_lattice_service
    port = resolve_lattice_service(i.AXISVI_ROOT).port
    deadline = clock()+seconds
    while True:
        try:
            health = client._request('GET', '/api/health', timeout=2)
        except LatticeClientError as error:
            if isinstance(error.__cause__, urllib.error.HTTPError) or clock() >= deadline:
                raise
            sleep(min(.25, max(0, deadline-clock())))
            continue
        require(health.get('runtime_id') == target.name and health.get('version') == version
                and health.get('port') == port
                and Path(health.get('data_root','')).resolve() == i.DEFAULT_DATA_ROOT.resolve(), 'endpoint identity differs')
        recovery = health.get('startup_recovery', {})
        require(not health.get('startup_recovery_failures') and not recovery.get('error')
                and recovery.get('state') in ('held','ready','running'), 'endpoint startup failed or unrecognized')
        if recovery['state'] in ('held','ready'):
            return health
        require(clock() < deadline, 'endpoint recovery exceeded startup allowance')
        sleep(min(.25, max(0, deadline-clock())))


def reconcile(i):
    """Adopt only an actually restored local image, from its retained intent.

    Caller owns installer maintenance. The exact independent comparator runs
    before the first adoption append while native SQL writer ownership is held.
    Reconciliation never restores the database or repeats an admitted release.
    """
    from ops import installer_local_rollback as local
    record = i.read_maintenance_record()
    home = Path(record['local_rollback'])
    operation = home/'identity-adoption'
    operation.mkdir(mode=0o700, exist_ok=True)
    i.sync_directory(home)
    intent = operation/'intent.json'
    original = read(intent)['original_record'] if intent.exists() else copy.deepcopy(record)
    with i.candidate_writer_exclusion():
        updated, _ = adopt(i, original, operation, compare=local.compare)
    return updated
