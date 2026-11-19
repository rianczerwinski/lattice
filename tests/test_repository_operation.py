"""Operation boundaries: real OS exclusion with substituted expensive bodies."""
import os
from pathlib import Path

import pytest

from lattice.repository_operation import OperationLease, operation
from lattice.snapshot_repository import Repository, RepositoryLimits
from lattice.repository_checkpoint import Checkpoints
from lattice.repository_backup import RepositoryBackups
from lattice.repository_verification import Scrubber
from lattice import repository_online as online, repository_verification as verification


def local_repo(path, control):
    repo = object.__new__(Repository)
    repo.path, repo.control = path, control
    repo.limits = RepositoryLimits()
    repo._lock = repo._operation = None
    repo.control.mkdir()
    return repo


def test_identity_aliases_borrowing_and_order(tmp_path):
    path = tmp_path/'native'
    path.mkdir()
    alias = tmp_path/'alias'
    alias.symlink_to(tmp_path, target_is_directory=True)
    one = local_repo(path, tmp_path/'one')
    two = local_repo(alias/'native', tmp_path/'two')
    with one.operation() as lease:
        with pytest.raises(BlockingIOError):
            with two.operation():
                pytest.fail('alias bypassed exclusion')
        with pytest.raises(RuntimeError, match='explicit borrowing'):
            with one.operation():
                pytest.fail('implicit nested ownership')
        with two.operation(lease):
            with two.locked():
                assert two._operation is lease
        assert os.fstat(lease.fd)
        wrong = tmp_path/'wrong'
        wrong.mkdir()
        with pytest.raises(OSError, match='does not name'):
            with operation(wrong, borrow=lease):
                pytest.fail('wrong native repository')
    with two.operation():
        pass
    with one.locked():
        with pytest.raises(RuntimeError, match='must precede'):
            with one.operation():
                pytest.fail('inverted lock order')
    with pytest.raises(OSError):
        lease.validate(path)


@pytest.mark.parametrize('route', ['publish', 'import', 'online', 'step', 'recover', 'admit'])
def test_public_routes_refuse_before_preparation_and_accept_explicit_borrow(tmp_path, monkeypatch, route):
    path = tmp_path/'native'
    path.mkdir()
    owner = local_repo(path, tmp_path/'owner')
    repo = local_repo(path, tmp_path/'other-control')
    store = Checkpoints(repo)
    entered = []
    class Reached(Exception):
        pass
    def body(*args, **kwargs):
        entered.append(route)
        assert repo._operation is not None
        raise Reached()
    if route == 'publish':
        monkeypatch.setattr(store, '_publish', body)
        call = lambda **kw: store.publish('probe', [], **kw)
    elif route == 'import':
        api = RepositoryBackups(store)
        monkeypatch.setattr(api, '_import_snapshot', body)
        call = lambda **kw: api.import_snapshot('probe', tmp_path/'absent', **kw)
    elif route == 'online':
        monkeypatch.setattr(online, '_create_repository_capture', body)
        call = lambda **kw: online.create_repository_capture(store, 'probe', tmp_path/'absent', reason='probe', **kw)
    elif route == 'admit':
        monkeypatch.setattr(repo, '_admit', body)
        call = lambda **kw: repo.admit('probe', {}, **kw)
    else:
        scrubber = Scrubber(store)
        monkeypatch.setattr(verification, 'health' if route == 'step' else 'scrub_state', body)
        call = (lambda **kw: scrubber.step(max_bytes=1, max_seconds=1, **kw)) if route == 'step' else (
            lambda **kw: scrubber.recover('probe', max_bytes=1, max_seconds=1, **kw))
    try:
        with owner.operation() as lease:
            with pytest.raises(BlockingIOError):
                call()
            assert not entered
            with pytest.raises(Reached):
                call(operation_lease=lease)
        with pytest.raises(Reached):
            call()
        assert entered == [route, route]
    finally:
        store.close()


def test_unlocked_inherited_descriptor_cannot_bypass_owner(tmp_path):
    with operation(tmp_path):
        fd = os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY)
        try:
            with pytest.raises(BlockingIOError):
                OperationLease.inherited(tmp_path, fd)
        finally:
            os.close(fd)


def test_worker_acquires_before_baseline_binding(tmp_path, monkeypatch):
    from lattice import backup_worker as worker, backup_repository as bridge
    from lattice.snapshot_capture import CaptureLimits
    native = tmp_path/'native'
    native.mkdir()
    source = tmp_path/'source'
    source.mkdir()
    controller = worker.BackupWorker(tmp_path/'jobs')
    monkeypatch.setattr(bridge, 'bind', lambda *a, **k: pytest.fail('baseline selection entered'))
    with operation(native), pytest.raises(BlockingIOError):
        controller.submit(source, limits=worker.WorkerLimits(wall_seconds=10), capture_limits=CaptureLimits(),
            reason='probe', backend={'kind':bridge.KIND, 'repository':str(native)})
    assert not (controller.root/'active.json').exists()


@pytest.mark.parametrize('case', ['busy', 'failure'])
def test_import_failure_status_stays_inside_owner_lease(tmp_path, monkeypatch, case):
    from lattice import repository_backup as backup
    path = tmp_path/'native'
    path.mkdir()
    repo = local_repo(path, tmp_path/'control')
    store = Checkpoints(repo)
    api = RepositoryBackups(store)
    status = repo.control/'semantic-probe/status.json'
    status.parent.mkdir()
    status.write_bytes(b'active owner status')
    def fail(*args, **kwargs):
        raise OSError('planted import failure')
    monkeypatch.setattr(api, '_import_snapshot', fail)
    writes = []
    def observe(target, value):
        with pytest.raises(BlockingIOError):
            with operation(path):
                pytest.fail('failure status escaped operation lease')
        writes.append(value)
    monkeypatch.setattr(backup, 'atomic', observe)
    try:
        if case == 'busy':
            with operation(path), pytest.raises(BlockingIOError):
                api.import_snapshot('probe', tmp_path/'absent')
            assert not writes and status.read_bytes() == b'active owner status'
        else:
            with pytest.raises(OSError, match='planted import failure'):
                api.import_snapshot('probe', tmp_path/'absent')
            assert len(writes) == 1 and writes[0]['phase'] == 'failed'
    finally:
        store.close()
