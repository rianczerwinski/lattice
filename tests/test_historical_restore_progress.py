"""Persisted progress at the checkpoint before the full restore inventory sweep."""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import threading

import pytest

from lattice import durability, historical_restore, snapshot


@pytest.mark.oracle
def test_final_partial_copy_status_precedes_inventory_sweep(lattice_env, tmp_path, monkeypatch):
    # Cross the 64-file checkpoint and leave a final partial batch.
    for number in range(70):
        lattice_env['store'].blobs.put(f'progress fixture {number}\n'.encode())
    saved = snapshot.create_online_snapshot(lattice_env['config'].data_root, reason='restore-progress')
    manifest = snapshot.verify_snapshot(saved, materialize_inventory=False)
    inventory = list(snapshot.iter_snapshot_inventory(saved, manifest))
    count = len(inventory)
    assert count > 64 and count % 64 != 0, 'fixture must exercise a final partial batch'
    expected_bytes = sum(item['byte_count'] for item in inventory)
    destination = tmp_path / 'restored'
    entered, release = threading.Event(), threading.Event()
    synchronized = []
    walk = historical_restore.SnapshotIndex.walk
    checkpoint = durability.sync_checkpoint

    def record_checkpoint(root, files, directories):
        checkpoint(root, files, directories)
        if Path(root).name == 'payload':
            synchronized.append(len(files))

    def blocked_walk(index, root, **kwargs):
        if Path(root).name == 'payload':
            entered.set()
            if not release.wait(20):
                raise TimeoutError('test did not release inventory sweep')
        yield from walk(index, root, **kwargs)

    monkeypatch.setattr(durability, 'sync_checkpoint', record_checkpoint)
    monkeypatch.setattr(historical_restore.SnapshotIndex, 'walk', blocked_walk)
    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(snapshot.restore_snapshot, saved, destination, materialize_inventory=False)
        try:
            assert entered.wait(20), 'restore did not reach its stage inventory sweep'
            work, = tmp_path.glob('.restored.restore-*.work')
            current = json.loads((work / 'status.json').read_bytes())
            fields = ('phase', 'complete_files', 'total_files', 'complete_bytes',
                      'new_files_this_process', 'revalidated_files_this_process')
            observed = {name: current.get(name) for name in fields}
            print(json.dumps({'at_blocked_inventory_sweep': observed, 'checkpoint_batches': synchronized}))
            assert synchronized == [64] * (count // 64) + [count % 64]
            assert observed == {'phase': 'verifying-inventory', 'complete_files': count,
                                'total_files': count, 'complete_bytes': expected_bytes,
                                'new_files_this_process': count, 'revalidated_files_this_process': 0}
            assert not (work / 'copied.json').exists(), 'inventory verification must still gate the copy marker'
            assert not destination.exists(), 'the status transition must not publish the destination'
        finally:
            release.set()
            future.result(timeout=30)
    assert json.loads((work / 'status.json').read_bytes())['phase'] == 'complete'
    assert historical_restore.check_boundary(destination) is not None
