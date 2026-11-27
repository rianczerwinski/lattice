"""Reader compatibility at the real manifest/hash boundary; no native commands."""
from pathlib import Path
from types import SimpleNamespace
import json

import pytest

from lattice.canonical import canonical_bytes
from lattice.repository_checkpoint import Checkpoints
from lattice.repository_verification import Scrubber
from lattice.snapshot_repository import Repository, RepositoryLimits, RepositoryIntegrityError, sha
from lattice.snapshot_index import SnapshotResourceRefusal


def reader(tmp_path, count, *, limits=None, defect=None, nodes=False):
    # Native transport is outside this claim. The actual reader validates the
    # planted manifest, complete restored membership, lengths and hashes.
    raw = {('n_' + sha(str(i).encode()) if nodes else 'o_' + sha(str(i).encode())):
           str(i).encode() for i in range(count)}
    repo = object.__new__(Repository)
    repo.repository_id = 'a' * 64
    repo.control = tmp_path
    repo.limits = limits or RepositoryLimits()
    repo._operation = None
    repo.metrics = {'readback_bytes': 0}
    repo.check = lambda: None
    manifest = {'contract_version': 'LatticeRepositoryBatch/1.0', 'repository_id': repo.repository_id,
                'purpose': 'data', 'files': {name: {'sha256': sha(value), 'byte_count': len(value)}
                                           for name, value in raw.items()}}
    if defect == 'oversize':
        manifest['files'][next(iter(raw))]['byte_count'] = repo.limits.batch_bytes + 1
    metadata = tmp_path / 'fixture-batch.json'
    metadata.write_bytes(canonical_bytes(manifest))
    repo.dump = lambda *_: metadata
    restored = []
    def run(args, **_kwargs):
        assert args[:2] == ['restore', 'b' * 64]
        restored.append(args)
        target = Path(args[args.index('--target') + 1])
        (target / 'batch.json').write_bytes(metadata.read_bytes())
        for index, (name, value) in enumerate(raw.items()):
            if defect == 'missing' and index == count - 1:
                continue
            (target / name).write_bytes(b'corrupt' if defect == 'corrupt' and index == count - 1 else value)
    repo.run = run
    return repo, manifest, restored


@pytest.mark.parametrize('count', [256, 2048, 8192])
def test_default_reader_accepts_legacy_and_selected_batches(tmp_path, count):
    repo, expected, calls = reader(tmp_path, count)
    target, manifest = repo.read_batch('b' * 64)
    assert manifest == expected
    assert len(list(target.iterdir())) == count + 1
    assert len(calls) == 1


@pytest.mark.parametrize('defect,exception,message', [
    ('missing', RepositoryIntegrityError, 'membership differs'),
    ('corrupt', RepositoryIntegrityError, 'readback differs'),
    ('oversize', SnapshotResourceRefusal, 'batch bounds'),
])
def test_selected_batch_keeps_membership_hash_and_byte_guards(tmp_path, defect, exception, message):
    repo, _, calls = reader(tmp_path, 8192, defect=defect)
    with pytest.raises(exception, match=message):
        repo.read_batch('b' * 64)
    assert len(calls) == (0 if defect == 'oversize' else 1)


@pytest.mark.parametrize('count,limit', [(8193, None), (2049, 2048), (257, 256)])
def test_count_cap_refuses_before_restore(tmp_path, count, limit):
    limits = RepositoryLimits() if limit is None else RepositoryLimits(batch_files=limit)
    repo, _, calls = reader(tmp_path, count, limits=limits)
    with pytest.raises(SnapshotResourceRefusal, match='batch bounds'):
        repo.read_batch('b' * 64)
    assert calls == []


@pytest.mark.parametrize('count', [256, 2048, 8192])
def test_catalog_free_node_reconstruction_keeps_epoch(tmp_path, count):
    repo, manifest, calls = reader(tmp_path, count, nodes=True)
    receipt = {'repository_id': repo.repository_id, 'snapshot': 'b' * 64,
               'intent_sha256': sha(canonical_bytes(manifest)), 'verified_epoch': 100.0}
    store = Checkpoints(repo)
    try:
        store.add_batch(receipt)
        assert store.db.execute('SELECT count(*) FROM nodes').fetchone()[0] == count
        assert store.db.execute('SELECT DISTINCT verified FROM locations').fetchall() == [(100.0,)]
        store.add_batch(receipt)
        assert len(calls) == 1
    finally:
        store.close()


@pytest.mark.parametrize('count', [256, 2048, 8192])
def test_scrub_readback_accepts_both_counts(tmp_path, count, monkeypatch):
    repo, manifest, calls = reader(tmp_path, count)
    store = Checkpoints(repo)
    try:
        scrub = Scrubber(store)
        size = sum(v['byte_count'] for v in manifest['files'].values())
        store.db.execute('INSERT INTO coverage(snapshot,bytes,enrolled,last_verified,checked_bytes) VALUES(?,?,100,0,0)', ('b' * 64, size))
        store.db.commit()
        # Resolution publication/retirement belongs to the existing lifecycle
        # lane; substitute only after real readback and successful resolution.
        admitted = []
        def admit(*args, **kwargs):
            admitted.append(json.loads(next(iter(args[1].values()))[0].read_bytes()))
            return {'snapshot': 'c' * 64}
        repo.admit = admit
        monkeypatch.setattr(scrub, '_retire_resolution', lambda *_: None)
        intent = {'repository_id': repo.repository_id, 'check_id': 'd' * 32,
                  'snapshot': 'b' * 64, 'byte_count': size}
        assert scrub._check_payload('e' * 64, intent) == size
        assert admitted[0]['outcome'] == 'success'
        assert store.db.execute('SELECT checked_bytes FROM coverage').fetchone()[0] == size
        assert len(calls) == 1
    finally:
        store.close()


@pytest.mark.parametrize('selected', [False, True])
@pytest.mark.parametrize('with_reservation', [False, True])
def test_recovery_entrypoint_passes_limits_and_reservation(tmp_path, monkeypatch, selected, with_reservation):
    from lattice import backup_recovery
    import lattice.snapshot_repository as repository_module
    paths = [tmp_path / name for name in ('repo', 'kit', 'control')]
    for path in paths[:2]:
        path.mkdir()
    observed = []
    def repository(*args, limits, inherited_fds):
        observed.append((limits.batch_files, inherited_fds))
        paths[2].mkdir()
        return SimpleNamespace(control=paths[2], limits=limits)
    monkeypatch.setattr(repository_module, 'Repository', repository)
    operator = {'backend': {'kind': 'restic-online-v1', 'limits': {'batch_files': 4096}}} if selected else None
    with (tmp_path / 'reservation').open('xb') as reservation:
        fds = (reservation.fileno(),) if with_reservation else ()
        with backup_recovery.repository_store(source=tmp_path / 'unavailable-source', operator=operator,
                repository=paths[0], kit=paths[1], control=paths[2], inherited_fds=fds):
            assert observed == [(4096 if selected else 8192, fds)]


@pytest.mark.parametrize('truncated', [False, True])
def test_discovery_uses_complete_bounded_listing(tmp_path, monkeypatch, truncated):
    from lattice import backup_recovery
    count = 4
    tag = 'lattice-purpose:data'
    rows = [{'id': f'{i:064x}', 'tags': [tag], 'paths': ['x' * 512]} for i in range(count)]
    rows[-1]['paths'] = ['/checkpoint.json']
    raw = json.dumps(rows).encode()
    output = tmp_path / 'listing.json'
    output.write_bytes(raw[:-1] if truncated else raw)
    assert len(raw) > 1024
    repo = SimpleNamespace(repository_id='a' * 64, limits=RepositoryLimits(command_output_bytes=1024), check=lambda: None)
    def run(args, *, output_limit):
        assert args == ['snapshots', '--json', '--tag', tag]
        assert output_limit == 8192
        return output
    repo.run = run
    def snapshots(_):
        raise SnapshotResourceRefusal('aggregate native listing output budget')
    repo.snapshots = snapshots
    def dump(snapshot, member):
        assert member == 'batch.json'
        path = tmp_path / ('manifest-' + snapshot)
        path.write_bytes(canonical_bytes({'contract_version': 'LatticeRepositoryBatch/1.0',
            'repository_id': repo.repository_id, 'purpose': 'data',
            'files': {'checkpoint.json': {}} if snapshot == rows[-1]['id'] else {'o': {}}}))
        return path
    repo.dump = dump
    monkeypatch.setattr(backup_recovery, 'native_candidate', lambda _store, snapshot, **_: snapshot)
    store = SimpleNamespace(repo=repo, catalog_bytes=8192)
    if truncated:
        with pytest.raises(OSError, match='closure'):
            backup_recovery.native_candidates(store, source=None, operator=None)
    else:
        assert backup_recovery.native_candidates(store, source=None, operator=None) == [rows[-1]['id']]
