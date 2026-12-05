"""Runtime links are directory entries; snapshot data retains strict traversal."""

import errno
import os
from pathlib import Path
import stat
import subprocess
import sys
import time
import venv

import pytest

from lattice.snapshot_index import (
    InventoryLimits, JobResources, SnapshotCancelled, SnapshotIndex,
    SnapshotResourceRefusal,
)
from ops import install


def identity(info):
    return info.st_dev, info.st_ino


def record_sync(monkeypatch):
    files, directories = [], []
    sync_file, fsync = install.sync_file, os.fsync

    def file_sync(descriptor):
        files.append(identity(os.fstat(descriptor)))
        sync_file(descriptor)

    def directory_sync(descriptor):
        info = os.fstat(descriptor)
        if stat.S_ISDIR(info.st_mode):
            directories.append(identity(info))
        fsync(descriptor)

    monkeypatch.setattr(install, 'sync_file', file_sync)
    monkeypatch.setattr(os, 'fsync', directory_sync)
    return files, directories


def test_runtime_sync_real_venv_and_owned_tree(tmp_path, monkeypatch):
    root = tmp_path / 'runtime'
    venv.EnvBuilder(with_pip=False, symlinks=True).create(root / '.venv')
    payload = root / 'package' / 'nested'
    payload.mkdir(parents=True)
    (payload / 'application.py').write_text('answer = 42\n')
    (root / 'runtime.json').write_text('{}')
    (root / 'empty').mkdir()
    external = tmp_path / 'external'
    external.mkdir()
    (external / 'untouched').write_text('not runtime-owned')
    (root / 'internal-file').symlink_to('package/nested/application.py')
    (root / 'internal-directory').symlink_to('package', target_is_directory=True)
    (root / 'external-file').symlink_to(external / 'untouched')
    (root / 'external-directory').symlink_to(external, target_is_directory=True)
    (root / 'dangling').symlink_to('missing')
    (root / 'loop').symlink_to('.')

    # Independent stdlib traversal supplies the expected owned inode population.
    expected_files, expected_directories, parent_edges = set(), set(), []
    for parent, dirs, names in os.walk(root, followlinks=False):
        parent = Path(parent)
        expected_directories.add(identity(parent.stat()))
        for name in dirs:
            child = parent / name
            if not child.is_symlink():
                parent_edges.append((identity(parent.stat()), identity(child.stat())))
        for name in names:
            child = parent / name
            if stat.S_ISREG(child.lstat().st_mode):
                expected_files.add(identity(child.stat()))
    links = {str(p.relative_to(root)): os.readlink(p) for p in root.rglob('*') if p.is_symlink()}
    assert any(name.startswith('.venv/bin/') for name in links)
    files, directories = record_sync(monkeypatch)
    install.sync_tree(root, runtime=True)
    assert set(files) == expected_files and len(files) == len(expected_files)
    assert set(directories) == expected_directories and len(directories) == len(expected_directories)
    positions = {key: i for i, key in enumerate(directories)}
    assert all(positions[child] < positions[parent] for parent, child in parent_edges)
    assert links == {str(p.relative_to(root)): os.readlink(p) for p in root.rglob('*') if p.is_symlink()}


@pytest.mark.parametrize('explicit_root', [False, True])
def test_install_runtime_selects_runtime_contract(tmp_path, monkeypatch, explicit_root):
    # Exercise actual caller assembly, replacing package/provider commands only.
    monkeypatch.setattr(install, 'VERSIONS_ROOT', tmp_path / 'versions')
    monkeypatch.setattr(install, 'provider_runtime_attestations', lambda **kw: {})
    monkeypatch.setattr(install, 'runtime_identity', lambda *a: 'candidate')
    monkeypatch.setattr(install, 'source_python', lambda: Path('/unused/python'))
    monkeypatch.setattr(install, 'source_tree_inventories', lambda: {})
    monkeypatch.setattr(install, 'installed_tree_inventories', lambda _: {})
    monkeypatch.setattr(install, 'probe_runtime', lambda _: {})
    monkeypatch.setattr(install, 'build_runtime_manifest', lambda **kw: {})
    monkeypatch.setattr(install, 'canonical_runtime_manifest', lambda *a: b'{}')
    probe_caches = []

    def run(arguments, **options):
        if arguments[-1] != '--help':
            return subprocess.CompletedProcess(arguments, 0, stdout=b'')
        entry = Path(arguments[0])
        entry.parent.mkdir(parents=True)
        (entry.parent / 'probe_dependency.py').write_text('value = 42\n')
        entry.write_text('import probe_dependency\nassert probe_dependency.value == 42\n')
        probe_caches.append(entry.parent / '__pycache__')
        env = dict(options.get('env') or os.environ)
        env.pop('PYTHONPYCACHEPREFIX', None)
        return subprocess.run([sys.executable, *arguments], env=env, capture_output=True, check=True)

    monkeypatch.delenv('PYTHONDONTWRITEBYTECODE', raising=False)
    monkeypatch.setattr(install, 'run', run)
    # Stop at the sync boundary; retain the complete fixture without publication
    # or installer exception cleanup deleting any directory.
    monkeypatch.setattr(install.shutil, 'rmtree', lambda _: None)
    reached = []

    class AtSync(Exception):
        pass

    def sync(root, *, runtime=False):
        reached.append(root)
        assert runtime is True, 'install_runtime used strict snapshot traversal'
        raise AtSync

    monkeypatch.setattr(install, 'sync_tree', sync)
    selected = tmp_path / ('explicit-versions' if explicit_root else 'versions')
    with pytest.raises(AtSync):
        install.install_runtime('supplied-revision', **({'versions_root': selected} if explicit_root else {}))
    assert reached == [selected / 'candidate']
    assert probe_caches == [selected / 'candidate/.venv/bin/__pycache__']
    assert not probe_caches[0].exists()


@pytest.mark.parametrize('link_kind', ['file', 'directory', 'dangling'])
def test_snapshot_sync_and_index_remain_strict(tmp_path, link_kind):
    root = tmp_path / 'snapshot'
    root.mkdir()
    target = tmp_path / 'target'
    if link_kind == 'file':
        target.write_bytes(b'untrusted')
    elif link_kind == 'directory':
        target.mkdir()
    (root / 'linked-member').symlink_to(target)
    with pytest.raises(OSError, match='symlink'):
        install.sync_tree(root)
    with SnapshotIndex() as index, pytest.raises(OSError, match='symlink'):
        list(index.walk(root))


@pytest.mark.parametrize('runtime', [False, True])
def test_sync_rejects_linked_root(tmp_path, runtime):
    target = tmp_path / 'target'
    target.mkdir()
    linked = tmp_path / 'linked'
    linked.symlink_to(target)
    with pytest.raises(OSError):
        install.sync_tree(linked, runtime=runtime)


def test_runtime_sync_rejects_unsupported_fifo(tmp_path):
    root = tmp_path / 'runtime'
    root.mkdir()
    os.mkfifo(root / 'pipe')
    with pytest.raises(OSError, match='unsupported filesystem object'):
        install.sync_tree(root, runtime=True)


@pytest.mark.parametrize('fault', ['file', 'directory'])
def test_runtime_sync_propagates_durability_faults(tmp_path, monkeypatch, fault):
    root = tmp_path / 'runtime'
    root.mkdir()
    (root / 'payload').write_bytes(b'required')
    fsync = os.fsync

    def fail(descriptor):
        is_directory = stat.S_ISDIR(os.fstat(descriptor).st_mode)
        if is_directory == (fault == 'directory'):
            raise OSError(errno.EIO, 'planted durability failure')
        fsync(descriptor)

    monkeypatch.setattr(os, 'fsync', fail)
    with pytest.raises(OSError, match='planted durability failure'):
        install.sync_tree(root, runtime=True)


@pytest.mark.parametrize('replacement', ['file-link', 'directory-link', 'fifo'])
def test_runtime_sync_refuses_replaced_members_without_following(tmp_path, monkeypatch, replacement):
    root = tmp_path / 'runtime'
    root.mkdir()
    member = root / 'owned'
    external = tmp_path / 'external'
    if replacement == 'directory-link':
        member.mkdir()
        external.mkdir()
        (external / 'secret').write_bytes(b'external')
    else:
        member.write_bytes(b'owned')
        external.write_bytes(b'external')
    opened = []
    original_open = os.open
    swapped = False

    def swap(path, flags, *args, **kwargs):
        nonlocal swapped
        if path == 'owned' and kwargs.get('dir_fd') is not None and not swapped:
            swapped = True
            # Retain the original member; no deletion is needed for this race.
            member.rename(root / 'original-member')
            if replacement == 'fifo':
                os.mkfifo(member)
            else:
                member.symlink_to(external)
        descriptor = original_open(path, flags, *args, **kwargs)
        opened.append(identity(os.fstat(descriptor)))
        return descriptor

    monkeypatch.setattr(os, 'open', swap)
    with pytest.raises(OSError):
        install.sync_tree(root, runtime=True)
    assert swapped
    assert identity(external.stat()) not in opened


@pytest.mark.parametrize('limit', ['spool', 'deadline', 'cancel', 'path'])
def test_runtime_sync_preserves_resource_refusals(tmp_path, monkeypatch, limit):
    root = tmp_path / 'runtime'
    root.mkdir()
    (root / 'payload').write_bytes(b'required')
    spool = tmp_path / 'spool'
    spool.mkdir()
    resources = JobResources(directory=spool, max_spool_bytes=1 if limit == 'spool' else 2**24)
    if limit == 'deadline':
        resources.deadline = time.monotonic() - 1
    elif limit == 'cancel':
        resources.cancel = lambda: True
    elif limit == 'path':
        original_init = SnapshotIndex.__init__

        def init(self, **kwargs):
            original_init(self, **dict(kwargs, limits=InventoryLimits(path_bytes=3)))

        monkeypatch.setattr(SnapshotIndex, '__init__', init)
    refusal = SnapshotCancelled if limit == 'cancel' else SnapshotResourceRefusal
    with resources.activate(), pytest.raises(refusal):
        install.sync_tree(root, runtime=True)


def test_runtime_sync_checks_deadline_after_final_sync(tmp_path, monkeypatch):
    root = tmp_path / 'runtime'
    root.mkdir()
    spool = tmp_path / 'spool'
    spool.mkdir()
    resources = JobResources(directory=spool, max_spool_bytes=2**24)
    fsync = os.fsync

    def expire(descriptor):
        fsync(descriptor)
        if stat.S_ISDIR(os.fstat(descriptor).st_mode):
            resources.deadline = time.monotonic() - 1

    monkeypatch.setattr(os, 'fsync', expire)
    with resources.activate(), pytest.raises(SnapshotResourceRefusal, match='deadline'):
        install.sync_tree(root, runtime=True)
