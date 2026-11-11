"""Nonworker payload scopes: real catalog/leases, recording-only disposal.

Verifier conclusions and workspace authority are produced by the real helper.
Native transport is a tiny metadata fixture; no native process or bytes are
deleted. Import claims use the shared source API, without a dev importer.
"""
from contextlib import closing
import gzip
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys

# Isolated child interpreters do not add the script's directory to sys.path.
# This relative repository address works after ordinary test promotion.
if __name__ == '__main__':
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pytest

from lattice import payload_retirement as scheduler, payload_scratch as payload
from lattice.canonical import canonical_bytes, strict_json_loads
from lattice.repository_operation import operation
from lattice.snapshot_repository import Repository, RepositoryLimits, sha
from lattice.verifier_workspace import VerifierWorkspace


def forbid_disposal(*args, **kwargs):
    raise AssertionError('physical disposal forbidden in scope regression')


@pytest.fixture(autouse=True)
def no_deletion(monkeypatch, tmp_path):
    monkeypatch.setattr(os, 'unlink', forbid_disposal)
    monkeypatch.setattr(os, 'rmdir', forbid_disposal)


def repository(home):
    repo = object.__new__(Repository)
    repo.path, repo.control = home / 'repository', home / 'control'
    repo.path.mkdir(); repo.control.mkdir()
    repo.repository_id = 'a' * 64
    repo.binary = Path(sys.executable).resolve()
    repo.limits = RepositoryLimits(catalog_bytes=32 * 1024**2, min_free_bytes=1)
    repo._operation = repo._lock = None
    repo.check = lambda: None

    def dump(snapshot, member, **kwargs):
        directory = repo.control / ('native-' + 'd' * 32)
        directory.mkdir()
        path = directory / 'stdout'
        assert repo.payload_scratch.claim(path, 'dump')
        path.write_bytes(b'independent native metadata fixture')
        repo.payload_scratch.created(path)
        repo.payload_scratch.ready(path)
        return path

    repo.dump = dump
    return repo


def config(home):
    return {'backend': {'kind': 'restic-online-v1', 'repository_id': 'a' * 64,
                       'repository': str(home / 'repository'), 'control': str(home / 'control')},
            'control_root': str(home / 'no-worker-directory')}


def verifier(home, monkeypatch, *, fail=False):
    repo = repository(home)
    original = payload.PayloadScratch.retire
    # Stop foreground disposal after durable conclusion/authority; the next
    # scheduled unit and the fresh process must use only retained records.
    monkeypatch.setattr(payload.PayloadScratch, 'retire',
                        lambda self, **kw: self.status())
    try:
        with VerifierWorkspace(repo, Path(scheduler.__file__).with_name('repository_verification.py'),
                               {'checkpoint_sha256': 'b' * 64}, 32 * 1024**2) as work:
            with closing(work.database()) as db:
                db.execute('CREATE TABLE expected(path TEXT PRIMARY KEY)')
                db.execute('INSERT INTO expected VALUES(?)', ('independent-member',))
                for index in range(5):
                    (work.path / ('extra-' + str(index))).write_bytes(b'bounded verifier payload')
                repo.dump('c' * 64, 'batch.json')
                if fail:
                    raise ValueError('planted unresolved verification failure')
                work.conclude(db, {'verified': True}, native_snapshot='c' * 64)
        return repo, work
    finally:
        monkeypatch.setattr(payload.PayloadScratch, 'retire', original)


def record_disposal(monkeypatch, calls):
    original = payload.PayloadScratch.retire
    monkeypatch.setattr(payload.PayloadScratch, 'retire',
                        lambda self, **kw: original(self, **kw, dispose=lambda path, directory: calls.append(str(path))))


def state(home):
    with closing(sqlite3.connect(home / 'control/payload-scratch.sqlite3')) as db:
        return db.execute('SELECT count(*),coalesce(sum(done),0) FROM paths').fetchone()


def scheduled_child(home, mode):
    os.unlink = os.rmdir = forbid_disposal
    # Exercise multiple bounded units with a small fixture. The real lease,
    # catalog planner, authority checks and scheduler dispatch stay in place.
    scheduler.UNIT_ENTRIES = 2
    calls = []
    original = payload.PayloadScratch.retire

    def recording(self, **kwargs):
        return original(self, **kwargs, dispose=lambda path, directory: calls.append(str(path)))

    payload.PayloadScratch.retire = recording
    log = home / ('scheduled-' + mode + '.jsonl')
    with log.open('x') as out:
        for _ in range(30):
            before = state(home)
            result = scheduler.advance(config(home))
            out.write(json.dumps({'before': before, 'after': state(home), 'result': result,
                                  'disposed': list(calls)}) + '\n')
            out.flush(); os.fsync(out.fileno())
            assert result['state'] != 'failed', result
            if mode == 'interrupt':
                assert result['progress']['state'] == 'pending', result
                os._exit(75)
            if result['state'] == 'idle':
                return
    raise AssertionError('bounded fixture did not complete')


def test_verifier_scheduled_partial_then_fresh_process_without_worker(tmp_path, monkeypatch):
    repo, work = verifier(tmp_path, monkeypatch)
    conclusion_bytes = (work.home / 'conclusion.json').read_bytes()
    conclusion = strict_json_loads(conclusion_bytes)
    membership = gzip.decompress((work.home / 'membership.jsonl.gz').read_bytes())
    assert b'independent-member' in membership
    assert conclusion['native_inputs']['records'] == 1
    before_payload = {p.relative_to(repo.control).as_posix(): p.read_bytes()
                      for p in work.path.iterdir() if p.is_file()}
    with closing(sqlite3.connect(repo.control / 'payload-scratch.sqlite3')) as db:
        binding, raw = db.execute('SELECT binding,authority FROM scopes WHERE id=?',
                                 ('backup-' + work.token,)).fetchone()
    authority = strict_json_loads(raw)
    assert strict_json_loads(binding) == conclusion['binding'] == authority['binding']
    assert authority['receipt_sha256'] == sha(canonical_bytes(conclusion))
    assert authority['snapshot'] == 'c' * 64
    for mode, expected in [('interrupt', 75), ('resume', 0)]:
        result = subprocess.run([sys.executable, '-I', '-B', __file__, str(tmp_path), mode],
                                capture_output=True, text=True, timeout=30)
        assert result.returncode == expected, result.stdout + result.stderr
        with operation(repo.path):
            pass  # Child's bounded unit relinquished its actual exclusion.
    first = [json.loads(x) for x in (tmp_path / 'scheduled-interrupt.jsonl').read_text().splitlines()]
    resumed = [json.loads(x) for x in (tmp_path / 'scheduled-resume.jsonl').read_text().splitlines()]
    assert len(first) == 1
    assert first[0]['after'] == resumed[0]['before']
    assert 0 < first[0]['after'][0] <= 3
    assert resumed[-1]['result']['state'] == 'idle'
    units = [x for x in first + resumed if x['result']['state'] != 'idle']
    assert units[-1]['result']['progress']['state'] == 'retired'
    assert all(x['result']['progress']['error'] is None for x in units)
    assert all(0 <= x['after'][1] - x['before'][1] <= 2 for x in units)
    disposed = resumed[-1]['disposed']
    assert len(disposed) == len(set(disposed)) == 7  # DB, five files, one dump.
    assert (work.home / 'conclusion.json').read_bytes() == conclusion_bytes
    assert {p.relative_to(repo.control).as_posix(): p.read_bytes()
            for p in work.path.iterdir() if p.is_file()} == before_payload
    assert not (tmp_path / 'no-worker-directory').exists()


@pytest.mark.parametrize('outcome', ['failed', 'conclusion-before-authority'])
def test_unqualified_verifier_evidence_never_disposes(tmp_path, monkeypatch, outcome):
    if outcome == 'failed':
        with pytest.raises(ValueError, match='unresolved verification failure'):
            verifier(tmp_path, monkeypatch, fail=True)
    else:
        repo, work = verifier(tmp_path, monkeypatch)
        # Simulate loss before the authorization transaction, keeping the
        # separately synchronized conclusion. Explicit helper recovery is a
        # different route; scheduling must not invent its authority.
        with closing(sqlite3.connect(repo.control / 'payload-scratch.sqlite3')) as db:
            db.execute('UPDATE scopes SET authority=NULL'); db.commit()
    calls = []
    record_disposal(monkeypatch, calls)
    result = scheduler.advance(config(tmp_path))
    assert result['progress']['state'] == 'awaiting-success'
    assert result['progress']['error'] is None
    assert calls == []
    assert not (tmp_path / 'no-worker-directory').exists()


@pytest.mark.parametrize('kind,relative', [
    ('capture', 'online-job/.lattice-online-' + 'e' * 32),
    ('stage', 'batch-job/stage'), ('readback', 'readback-' + 'e' * 32),
    ('node-source', 'batch-job/node-sources')])
def test_import_scope_rejects_nonmetadata_roots(tmp_path, kind, relative):
    repo = repository(tmp_path)
    path = repo.control / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    with operation(repo.path) as lease, closing(payload.PayloadScratch(
            repo.path, repo.control, 'import-exact', {'contract_version': 'LatticeSealedImportOwner/1.0'}, lease)) as owner:
        with pytest.raises(OSError, match='future metadata dumps|batch admission authority'):
            owner.claim(path, kind)
        assert owner.db.execute('SELECT count(*) FROM roots').fetchone()[0] == 0
        assert not path.exists()


def test_import_future_dump_only_and_authorized_scheduler(tmp_path, monkeypatch):
    repo = repository(tmp_path)
    identity = {'contract_version': 'LatticeSealedImportOwner/1.0', 'repository_id': repo.repository_id}
    with operation(repo.path) as lease, closing(payload.PayloadScratch(
            repo.path, repo.control, 'import-exact', identity, lease)) as owner:
        old = repo.control / ('native-' + 'e' * 32) / 'stdout'
        old.parent.mkdir(); old.write_bytes(b'pre-existing unclassified evidence')
        assert owner.claim(old, 'dump') is False
        fresh = repo.control / ('native-' + 'f' * 32) / 'stdout'
        fresh.parent.mkdir(); assert owner.claim(fresh, 'dump')
        fresh.write_bytes(b'future owned dump'); owner.created(fresh); owner.ready(fresh)
        calls = []
        record_disposal(monkeypatch, calls)
        assert scheduler.advance(config(tmp_path))['state'] == 'contended'
        with pytest.raises(OSError, match='durable successful owner receipt'):
            owner.retire()
        owner.authorize({'binding': identity, 'outcome': 'success', **{key: sha(key.encode()) for key in (
            'receipt_sha256', 'request_sha256', 'repository_id', 'snapshot', 'checkpoint_sha256')}})
    result = scheduler.advance(config(tmp_path))
    assert result['scope'] == 'import-exact'
    assert result['progress']['state'] == 'retired' and result['progress']['error'] is None
    assert calls == [str(fresh)]
    assert old.read_bytes() == b'pre-existing unclassified evidence'
    assert fresh.read_bytes() == b'future owned dump'
    assert not (tmp_path / 'no-worker-directory').exists()


def test_ordinary_backup_still_requires_worker_request(tmp_path, monkeypatch):
    repo = repository(tmp_path)
    # A real worker home exists, but its request is missing. Keep its status
    # publication path usable so the assertion observes the routing refusal.
    (tmp_path / 'no-worker-directory' / ('a' * 32)).mkdir(parents=True)
    with operation(repo.path) as lease, closing(payload.PayloadScratch(
            repo.path, repo.control, 'backup-' + 'a' * 32, {'request': 'worker'}, lease)) as owner:
        path = repo.control / ('native-' + 'a' * 32) / 'stdout'
        path.parent.mkdir(); assert owner.claim(path, 'dump')
        path.write_bytes(b'keep without worker request'); owner.created(path); owner.ready(path)
    calls = []
    record_disposal(monkeypatch, calls)
    result = scheduler.advance(config(tmp_path))
    assert result['state'] == 'failed'
    assert 'FileNotFoundError' in result['progress']['error']
    assert calls == []


if __name__ == '__main__':
    scheduled_child(Path(sys.argv[1]), sys.argv[2])
