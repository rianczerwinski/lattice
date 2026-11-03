"""Cheap identity falsifiers; no native commands, credentials or live state."""
import json
from pathlib import Path

import pytest

from lattice import backup_repository as bridge
from lattice.snapshot_repository import atomic, identity


def fixture_backend(tmp_path, monkeypatch):
    monkeypatch.setattr(bridge, 'require_resource_inheritance', lambda: None)
    for name in ('source', 'repo', 'kit', 'control'):
        (tmp_path/name).mkdir()
    (tmp_path/'kit/restic').write_bytes(b'not executable; identity fixture only')
    atomic(tmp_path/'kit/recovery.json', {'repository_id': 'a'*64,
        'binary_sha256': identity(tmp_path/'kit/restic')[0]})
    atomic(tmp_path/'control/selected.json', {'snapshot': 'b'*64})
    return {'kind': bridge.KIND, 'repository': str(tmp_path/'repo'),
        'kit': str(tmp_path/'kit'), 'control': str(tmp_path/'control')}


def test_resume_keeps_baseline_and_rejects_repository_rebinding(tmp_path, monkeypatch):
    config = fixture_backend(tmp_path, monkeypatch)
    source = tmp_path/'source'
    bound = bridge.bind(config, source)
    atomic(tmp_path/'control/selected.json', {'snapshot': 'c'*64})
    assert bridge.bind(config, source, retained=bound) == bound
    assert bound['baseline'] == 'b'*64
    settings = tmp_path/'kit/recovery.json'
    wrong = json.loads(settings.read_bytes())
    wrong['repository_id'] = 'd'*64
    atomic(settings, wrong)
    with pytest.raises(OSError, match='backend binding changed'):
        bridge.bind(config, source, retained=bound)


@pytest.mark.parametrize('mutation', ['binary', 'control', 'limits'])
def test_resume_rejects_changed_execution_inputs(tmp_path, monkeypatch, mutation):
    config = fixture_backend(tmp_path, monkeypatch)
    bound = bridge.bind(config, tmp_path/'source')
    if mutation == 'binary':
        (tmp_path/'kit/restic').write_bytes(b'changed executable identity')
    elif mutation == 'control':
        (tmp_path/'control').rename(tmp_path/'retained-control')
        (tmp_path/'control').mkdir()
    else:
        config['limits'] = {'batch_files': 1}
    with pytest.raises(OSError, match='changed'):
        bridge.bind(config, tmp_path/'source', retained=bound)


def test_legacy_backend_remains_explicit_and_unknown_kind_refuses(tmp_path):
    assert bridge.bind(None, tmp_path) == {'kind': 'backup-v5'}
    with pytest.raises(ValueError, match='unsupported'):
        bridge.bind({'kind': 'unknown'}, tmp_path)


def test_status_uses_committed_checkpoint_over_stale_metrics(tmp_path, monkeypatch):
    import sqlite3
    from lattice.canonical import canonical_bytes
    staging = tmp_path/'.lattice-online-fixture'
    staging.mkdir()
    work = staging.with_name(staging.name+'.work')
    work.mkdir()
    with sqlite3.connect(work/'state.sqlite3') as db:
        db.execute('CREATE TABLE meta(key TEXT PRIMARY KEY,value BLOB)')
        db.executemany('INSERT INTO meta VALUES(?,?)', [(key,canonical_bytes(value)) for key,value in
            {'checkpoint': {'path':'planted'}, 'repository_ready':'a'*64, 'copy_completed_at':'20261104T000000'}.items()])
    request = {'job_id':'fixture', 'backend':{'control':str(tmp_path)}}
    real_connect = sqlite3.connect
    retained = []
    def connect(*args, **kwargs):
        connection = real_connect(*args, **kwargs)
        retained.append(connection)
        return connection
    monkeypatch.setattr(bridge.sqlite3, 'connect', connect)
    # Retain the connections so garbage collection cannot hide a leaked fd.
    for _ in range(20):
        observed = bridge.progress(request, staging, {'latest_durable_checkpoint':None, 'phase':'copying-finite-extents'})
        with pytest.raises(sqlite3.ProgrammingError, match='closed'):
            retained[-1].execute('SELECT 1')
    assert observed['latest_durable_checkpoint']['prepared_manifest_sha256'] == 'a'*64
    assert observed['latest_durable_checkpoint']['file_checkpoint'] == {'path':'planted'}
    assert observed['phase'] == 'repository-publication'


def test_native_receipt_refuses_incomplete_publication(tmp_path):
    request = {'job_id':'fixture', 'backend':{'control':str(tmp_path)}}
    home = tmp_path/'checkpoint-fixture'
    home.mkdir()
    result = {'snapshot':'a'*64, 'checkpoint_sha256':'b'*64,
        'repository_verified':True, 'lattice_semantics_verified':True}
    atomic(home/'result.json', result)
    receipt = {'backend':request['backend'], 'repository_snapshot':'a'*64,
        'path':'restic:'+'a'*64, 'checkpoint_sha256':'b'*64}
    bridge.verify_receipt(request, receipt)
    atomic(home/'result.json', dict(result, lattice_semantics_verified=False))
    with pytest.raises(OSError, match='receipt mismatch'):
        bridge.verify_receipt(request, receipt)


def test_source_and_volume_holds_release_after_owned_capture_exit(tmp_path, monkeypatch):
    import fcntl
    import sqlite3
    from lattice import backup_worker as worker
    from lattice.snapshot_capture import CaptureLimits
    from test_backup_worker import source, wait_for, fault_supervisor, settled
    from test_backup_repository_worker import exclusive_available
    root = source(tmp_path)
    controller = worker.BackupWorker(tmp_path/'jobs')
    handles = []
    fault_supervisor(monkeypatch, 'checkpoint-stall', handles)
    volume = tmp_path/'volume.lock'
    with volume.open('a+b') as lease:
        fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        job = controller.submit(root, limits=worker.WorkerLimits(wall_seconds=15, poll_seconds=.05, terminate_seconds=.15),
            capture_limits=CaptureLimits(deadline_seconds=30, min_free_bytes=0, checkpoint_files=1),
            reason='source resource hold qualification', inherited_fds=(lease.fileno(),))
    try:
        wait_for(lambda: (controller.home(job)/'fault-reached').exists())
        assert not exclusive_available(root/'maintenance-writer.lock')
        assert not exclusive_available(volume)
        with sqlite3.connect(root/'lattice.sqlite3', timeout=.1) as db:
            db.execute("INSERT INTO example VALUES('foreground while source held')")
        generation = controller.status(job)['generation']
        handles[0].terminate()
        handles[0].wait(timeout=5)
        wait_for(lambda: not worker._held(controller.root/'worker.lock'))
        assert controller.status(job)['state'] == 'interrupted'
        assert exclusive_available(root/'maintenance-writer.lock')
        assert exclusive_available(volume)
        monkeypatch.undo()
        controller.resume(job)
        final = settled(controller, job)
        assert final['state'] == 'complete' and final['generation'] == generation
    finally:
        controller.cancel(job)
        wait_for(lambda: not worker._held(controller.root/'worker.lock'))

