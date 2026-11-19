"""Caller-admitted spool names and real SQLite/reference-closure boundaries."""

import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile

import pytest

from lattice import backup_allocation
from lattice.recovery_references import iter_referenced_blob_digests
from lattice.snapshot_index import JobResources, SnapshotIndex, SnapshotResourceRefusal


pytestmark = pytest.mark.contract
SUFFIXES = ("", "-journal", "-wal", "-shm")


def family(path):
    return {Path(str(path) + suffix) for suffix in SUFFIXES}


def isolated_spool_check(tmp_path, name, *arguments):
    # The production guard deliberately charges process-wide unlinked files.
    # Run bounded spool assertions in their own process so unrelated pytest
    # captures/earlier tests cannot consume this synthetic operation's budget.
    script = '''import importlib.util,json,sys
from pathlib import Path
spec=importlib.util.spec_from_file_location('spool_assertions',sys.argv[1])
module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
getattr(module,sys.argv[2])(Path(sys.argv[3]),*json.loads(sys.argv[4]))
'''
    result = subprocess.run([sys.executable, '-B', '-c', script, str(Path(__file__).resolve()),
                             name, str(tmp_path), json.dumps(arguments)],
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=30)
    assert result.returncode == 0, result.stdout


class AdmittedNames:
    """An exact-name accounting consumer, not a repository/catalog emulator."""

    def __init__(self, path, admitted):
        self.path, self.admitted = path, admitted
        self.watched = set()

    def watch(self, path):
        # Every name must be checked while the entire family is still absent.
        assert not any(member.exists() for member in family(self.path))
        if path not in self.admitted:
            raise OSError("fixture name was not preadmitted")
        self.watched.add(path)


def test_explicit_spool_admission_precedes_first_allocation(tmp_path, monkeypatch):
    path = tmp_path / "closure.sqlite3"
    observer = AdmittedNames(path, family(path))
    monkeypatch.setattr(backup_allocation, "current", lambda: observer)
    # This name-admission oracle is not an installed allocation ledger. Keep
    # the real SQLite/open path while checking the ledger handoff separately.
    def preopen(ledger, paths):
        assert ledger is observer
        assert set(paths) == family(path) == observer.watched
    monkeypatch.setattr('lattice.installed_accounting.preopen_family', preopen)
    opened, connected = [], []
    real_open, real_connect = os.open, sqlite3.connect

    def allocate(target, *args, **kwargs):
        if Path(target) == path:
            assert observer.watched == family(path)
            assert not path.exists()
            opened.append(path)
        return real_open(target, *args, **kwargs)

    def connect(target, *args, **kwargs):
        if Path(target) == path:
            assert observer.watched == family(path)
            connected.append(path)
        return real_connect(target, *args, **kwargs)

    monkeypatch.setattr(os, "open", allocate)
    monkeypatch.setattr(sqlite3, "connect", connect)
    with SnapshotIndex(directory=tmp_path, work_path=path) as index:
        assert Path(index.connection.execute("PRAGMA database_list").fetchone()[2]) == path
        index.connection.execute("CREATE TABLE retained(value TEXT)")
        index.connection.execute("INSERT INTO retained VALUES('independent retained bytes')")
        index.connection.commit()
    assert opened == connected == [path]
    assert set(tmp_path.iterdir()) == {path}
    with real_connect(path) as db:
        assert db.execute("SELECT value FROM retained").fetchall() == [("independent retained bytes",)]


@pytest.mark.parametrize("omitted", SUFFIXES)
def test_unadmitted_family_member_refuses_before_allocation(tmp_path, monkeypatch, omitted):
    path = tmp_path / "closure.sqlite3"
    observer = AdmittedNames(path, family(path) - {Path(str(path) + omitted)})
    monkeypatch.setattr(backup_allocation, "current", lambda: observer)
    with pytest.raises(OSError, match="not preadmitted"):
        SnapshotIndex(directory=tmp_path, work_path=path)
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("suffix", SUFFIXES)
def test_existing_sqlite_family_is_never_reused(tmp_path, suffix):
    path = tmp_path / "closure.sqlite3"
    existing = Path(str(path) + suffix)
    existing.write_bytes(b"previous operation must survive")
    with pytest.raises(ValueError, match="family already exists"):
        SnapshotIndex(directory=tmp_path, work_path=path)
    assert existing.read_bytes() == b"previous operation must survive"
    assert set(tmp_path.iterdir()) == {existing}


@pytest.mark.parametrize("suffix", SUFFIXES)
@pytest.mark.parametrize("dangling", [False, True])
def test_symlink_family_refuses_before_allocation(tmp_path, suffix, dangling):
    home = tmp_path / "spool"
    home.mkdir()
    path = home / "closure.sqlite3"
    target = tmp_path / "target"
    if not dangling:
        target.write_bytes(b"unowned target")
    member = Path(str(path) + suffix)
    member.symlink_to(target)
    with pytest.raises(ValueError, match="non-symlink|family already exists"):
        SnapshotIndex(directory=home, work_path=path)
    assert set(home.iterdir()) == {member}
    assert member.is_symlink() and member.readlink() == target
    assert (not target.exists()) if dangling else target.read_bytes() == b"unowned target"


def test_symlink_parent_refuses(tmp_path):
    home = tmp_path / "real"
    home.mkdir()
    alias = tmp_path / "alias"
    alias.symlink_to(home, target_is_directory=True)
    with pytest.raises(ValueError, match="non-symlink"):
        SnapshotIndex(directory=alias, work_path=alias / "closure.sqlite3")
    assert not list(home.iterdir())


def test_active_job_directory_cannot_be_overridden(tmp_path):
    home, outside = tmp_path / "spools", tmp_path / "outside"
    home.mkdir()
    outside.mkdir()
    resources = JobResources(directory=home, max_spool_bytes=8 * 1024 * 1024)
    with resources.activate(), pytest.raises(ValueError, match="outside job directory"):
        SnapshotIndex(directory=outside, work_path=outside / "closure.sqlite3")
    assert not list(home.iterdir()) and not list(outside.iterdir())
    assert resources.opened == resources.closed == 0 and not resources.paths


def test_explicit_path_requires_absolute_path_and_directory(tmp_path):
    with pytest.raises(ValueError, match="absolute"):
        SnapshotIndex(directory=tmp_path, work_path=Path("relative.sqlite3"))
    with pytest.raises(ValueError, match="outside job directory"):
        SnapshotIndex(work_path=tmp_path / "unbound.sqlite3")
    assert not list(tmp_path.iterdir())


def test_default_spool_cleanup_and_resource_ownership_are_preserved(tmp_path):
    isolated_spool_check(tmp_path, '_check_default_spool_cleanup')


def _check_default_spool_cleanup(tmp_path):
    retained = tmp_path / "unrelated"
    retained.write_bytes(b"keep")
    resources = JobResources(directory=tmp_path, max_spool_bytes=8 * 1024 * 1024)
    with resources.activate(), SnapshotIndex() as index:
        path = Path(index.connection.execute("PRAGMA database_list").fetchone()[2])
        assert path.parent.parent == tmp_path and path.is_file()
        assert set(resources.paths) == family(path)
    assert not path.parent.exists()
    assert retained.read_bytes() == b"keep"
    assert resources.opened == resources.closed == 1 and not resources.paths


def plant(blobs, raw):
    digest = hashlib.sha256(raw).hexdigest()
    path = blobs / digest[:2] / digest
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(raw)
    return digest


def reference_fixture(tmp_path, fault):
    blobs = tmp_path / "blobs"
    unrelated = plant(blobs, b"unreferenced object")
    leaf = plant(blobs, b"recognized receipt dependency")
    structured = plant(blobs, json.dumps({"source_ref": "lattice:blob/" + leaf}).encode())
    opaque = plant(blobs, json.dumps({"user_text": "lattice:blob/" + unrelated}).encode())
    source = tmp_path / "sealed.sqlite3"
    with sqlite3.connect(source) as db:
        db.executescript("CREATE TABLE workflow_commands(result_sha256 TEXT, receipt_json TEXT, arguments_json TEXT); CREATE TABLE context_blocks(content_sha256 TEXT, transformation_json TEXT);")
        db.execute("INSERT INTO workflow_commands VALUES(?,NULL,NULL)", (structured,))
        db.execute("INSERT INTO workflow_commands VALUES(?,NULL,NULL)", (structured,))
        db.execute("INSERT INTO context_blocks VALUES(?,NULL)", (opaque,))
    root = blobs / structured[:2] / structured
    if fault == "missing":
        root.rename(root.with_suffix(".retained"))
    elif fault == "hash":
        root.write_bytes(b"{}")
    return source, blobs, {structured, leaf, opaque}


@pytest.mark.oracle
@pytest.mark.parametrize("fault", [None, "missing", "hash"])
def test_real_reference_iterator_uses_explicit_spool_and_keeps_failure_seams(tmp_path, fault):
    isolated_spool_check(tmp_path, '_check_reference_iterator', fault)


def _check_reference_iterator(tmp_path, fault):
    source, blobs, expected = reference_fixture(tmp_path, fault)
    before = source.read_bytes()
    home = tmp_path / "spools"
    home.mkdir()
    path = home / "references.sqlite3"
    resources = JobResources(directory=home, max_spool_bytes=8 * 1024 * 1024)
    with sqlite3.connect(f"file:{source}?mode=ro&immutable=1", uri=True) as db, resources.activate():
        iterator = iter_referenced_blob_digests(db, blobs, spool_directory=home, index_path=path)
        try:
            if fault:
                with pytest.raises(OSError, match="missing blob|match identity"):
                    list(iterator)
            else:
                assert list(iterator) == sorted(expected)
        finally:
            iterator.close()
    assert path.is_file() and set(home.iterdir()) == {path}
    assert resources.opened == resources.closed == 1 and not resources.paths
    assert source.read_bytes() == before


def test_explicit_reference_iterator_close_releases_resources_and_retains_spool(tmp_path):
    isolated_spool_check(tmp_path, '_check_iterator_close')


def _check_iterator_close(tmp_path):
    source, blobs, expected = reference_fixture(tmp_path, None)
    home = tmp_path / "spools"
    home.mkdir()
    path = home / "references.sqlite3"
    resources = JobResources(directory=home, max_spool_bytes=8 * 1024 * 1024)
    with sqlite3.connect(f"file:{source}?mode=ro&immutable=1", uri=True) as db, resources.activate():
        iterator = iter_referenced_blob_digests(db, blobs, spool_directory=home, index_path=path)
        try:
            assert next(iterator) == min(expected)
            assert set(resources.paths) == family(path)
        finally:
            iterator.close()
        assert not resources.paths and resources.opened == resources.closed == 1
        assert db.execute("SELECT count(*) FROM workflow_commands").fetchone()[0] == 2
    assert path.is_file() and set(home.iterdir()) == {path}


def test_parent_anonymous_files_cannot_mask_isolated_spool_assertions(tmp_path):
    direct, isolated = tmp_path/'direct', tmp_path/'isolated'
    direct.mkdir()
    isolated.mkdir()
    with tempfile.TemporaryFile() as unrelated:
        unrelated.truncate(9 * 1024 * 1024)
        assert os.fstat(unrelated.fileno()).st_nlink == 0
        # Confirm that the real unchanged guard sees the planted parent input.
        with pytest.raises(SnapshotResourceRefusal, match='known/anonymous spool'):
            _check_default_spool_cleanup(direct)
        isolated_spool_check(isolated, '_check_default_spool_cleanup')
