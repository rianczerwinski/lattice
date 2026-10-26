"""Independent snapshot fixtures, planted faults, and bounded growth evidence."""

import gzip
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys

import pytest

from lattice import snapshot
from lattice.snapshot_index import InventoryLimits, SnapshotIndex, SnapshotResourceRefusal


def oracle_json(value):
    # Fixtures use ASCII strings and integers: compact sorted stdlib JSON has
    # the specified canonical encoding without calling the production encoder.
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def oracle_row(path, root):
    raw = path.read_bytes()
    return {"path": path.relative_to(root).as_posix(), "sha256": hashlib.sha256(raw).hexdigest(),
            "byte_count": len(raw), "mode": path.stat().st_mode & 0o7777}


def seal(root, rows, version=4, *, raw_rows=None, descriptor_changes=None):
    manifest = {
        "contract_version": f"LatticeBackup/{version}.0",
        "generated_object": {
            "contract_version": 1, "role": "snapshot", "kind": "lattice-backup",
            "schema": {"name": "lattice-backup", "version": version},
            "artifact_id": "artifact:12345678-1234-1234-1234-123456789abc",
            "generated_at": "20261026T040000", "producer": {"name": "lattice", "version": "0.1.0"},
            "subject": "lattice:canonical-runtime-state",
            "sources": [{"ref": "synthetic:fixture", "revision": "fixture-v1", "sha256": None}],
        },
    }
    if version == 1:
        del manifest["generated_object"]["sources"][0]["sha256"]
    if version >= 3:
        database_raw = gzip.decompress((root / "lattice.sqlite3.gz").read_bytes())
        manifest["database"] = {"path": "lattice.sqlite3.gz", "encoding": "gzip",
                                "sha256": hashlib.sha256(database_raw).hexdigest(), "byte_count": len(database_raw)}
    if version == 4:
        raw = raw_rows if raw_rows is not None else b"".join(oracle_json(row) + b"\n" for row in rows)
        (root / "inventory.jsonl").write_bytes(raw)
        manifest["inventory"] = {"path": "inventory.jsonl", "encoding": "canonical-jsonl-v1",
                                 "sha256": hashlib.sha256(raw).hexdigest(), "byte_count": len(raw), "item_count": len(rows)}
        manifest["inventory"].update(descriptor_changes or {})
    else:
        manifest["inventory"] = rows
    (root / "snapshot.json").write_bytes(oracle_json(manifest))
    return manifest


def fixture(root, version=4):
    root.mkdir()
    database = root / "lattice.sqlite3"
    with sqlite3.connect(database) as connection:
        connection.execute("CREATE TABLE fixture(value TEXT)")
        connection.execute("INSERT INTO fixture VALUES ('independent')")
    if version >= 3:
        # Keep the original DB outside the payload rather than deleting input.
        (root / "lattice.sqlite3.gz").write_bytes(gzip.compress(database.read_bytes(), mtime=0))
        database.rename(root.parent / f"{root.name}-fixture-original.sqlite3")
    (root / "blobs" / "empty-dir").mkdir(parents=True)
    (root / "blobs" / "b").write_bytes(b"second")
    (root / "blobs" / "a").write_bytes(b"first")
    rows = [oracle_row(p, root) for p in sorted(root.rglob("*")) if p.is_file()]
    return seal(root, rows, version), rows


@pytest.mark.oracle
@pytest.mark.parametrize("version", [1, 2, 3, 4])
def test_all_historical_formats_and_compatibility_shape(tmp_path, version):
    root = tmp_path / f"v{version}"
    manifest, rows = fixture(root, version)
    assert list(snapshot.iter_snapshot_inventory(root)) == rows
    assert snapshot.verify_snapshot(root)["inventory"] == rows
    result = snapshot.verify_snapshot(root, materialize_inventory=False)
    assert result["inventory"] == manifest["inventory"]
    with snapshot.materialized_snapshot_database(root, result) as database:
        with sqlite3.connect(f"file:{database}?mode=ro", uri=True) as connection:
            assert connection.execute("SELECT value FROM fixture").fetchall() == [("independent",)]


@pytest.mark.oracle
@pytest.mark.parametrize("fault,match", [
    ("duplicate", "duplicate path"), ("omitted", "undeclared or missing"),
    ("missing", "undeclared or missing"), ("bytes", "disagrees with its inventory"),
    ("size", "disagrees with its inventory"), ("mode", "disagrees with its inventory"),
    ("hash", "disagrees with its inventory"), ("count", "item count"),
    ("descriptor_hash", "descriptor"), ("descriptor_size", "descriptor"),
    ("noncanonical", "noncanonical"), ("duplicate_key", "invalid canonical JSON"),
    ("unterminated", "unterminated"), ("absolute", "path is invalid"),
    ("parent", "path is invalid"), ("alias", "path is invalid"),
    ("nul", "path is invalid"), ("bad_digest", "malformed"),
    ("bool_size", "malformed"), ("bool_mode", "malformed"),
])
def test_planted_faults_are_rejected_independently(tmp_path, fault, match):
    root = tmp_path / "snapshot"
    _manifest, rows = fixture(root)
    raw = None
    changes = {}
    if fault == "duplicate":
        rows.append(dict(rows[0]))
    elif fault == "omitted":
        rows.pop(0)
    elif fault == "missing":
        rows.append({**rows[0], "path": "blobs/missing"})
    elif fault == "bytes":
        (root / "blobs" / "a").write_bytes(b"FIRST")  # same length
    elif fault == "size":
        rows[0]["byte_count"] += 1
    elif fault == "mode":
        rows[0]["mode"] ^= 0o100
    elif fault == "hash":
        rows[0]["sha256"] = "0" * 64
    elif fault == "count":
        changes["item_count"] = len(rows) + 1
    elif fault == "descriptor_hash":
        changes["sha256"] = "0" * 64
    elif fault == "descriptor_size":
        changes["byte_count"] = 1
    elif fault == "noncanonical":
        raw = b"".join(json.dumps(row, sort_keys=True).encode() + b"\n" for row in rows)
    elif fault == "duplicate_key":
        raw = b'{"path":"blobs/a",' + oracle_json(rows[0])[1:] + b"\n"
    elif fault == "unterminated":
        raw = b"".join(oracle_json(row) + b"\n" for row in rows)[:-1]
    elif fault in {"absolute", "parent", "alias", "nul"}:
        rows[0]["path"] = {"absolute": "/blobs/a", "parent": "../a", "alias": "blobs/./a", "nul": "blobs/\x00a"}[fault]
    elif fault == "bad_digest":
        rows[0]["sha256"] = "G" * 64
    elif fault == "bool_size":
        rows[0]["byte_count"] = True
    elif fault == "bool_mode":
        rows[0]["mode"] = True
    seal(root, rows, raw_rows=raw, descriptor_changes=changes)
    with pytest.raises(OSError, match=match):
        snapshot.verify_snapshot(root, materialize_inventory=False)


@pytest.mark.oracle
def test_row_and_document_refusal_before_decoding(tmp_path, monkeypatch):
    root = tmp_path / "snapshot"
    manifest, rows = fixture(root)
    raw = b'{"path":"' + b"x" * 8192 + b'"}\n'
    manifest = seal(root, rows[:1], raw_rows=raw)
    monkeypatch.setattr(snapshot, "strict_json_loads", lambda _raw: pytest.fail("oversized input was decoded"))
    with pytest.raises(SnapshotResourceRefusal, match="row exceeds"):
        list(snapshot.iter_snapshot_inventory(root, manifest, limits=InventoryLimits(row_bytes=256)))
    with pytest.raises(SnapshotResourceRefusal, match="document exceeds"):
        snapshot.verify_snapshot(root, materialize_inventory=False, limits=InventoryLimits(document_bytes=32))


@pytest.mark.oracle
@pytest.mark.parametrize("path,limits,match", [
    ("blobs/" + "x" * 100, InventoryLimits(path_bytes=40), "byte limit"),
    ("blobs/" + "é" * 20, InventoryLimits(path_bytes=40), "byte limit"),
    ("blobs/a/b", InventoryLimits(path_depth=2), "depth limit"),
])
def test_path_resource_refusal(tmp_path, path, limits, match):
    root = tmp_path / "snapshot"
    _manifest, rows = fixture(root)
    rows[0]["path"] = path
    manifest = seal(root, rows)
    with pytest.raises(SnapshotResourceRefusal, match=match):
        list(snapshot.iter_snapshot_inventory(root, manifest, limits=limits))


@pytest.mark.oracle
def test_tree_queue_order_empty_directories_and_special_objects(tmp_path, monkeypatch):
    root = tmp_path / "tree"
    for relative in ("a/x/z", "a.", "a0", "b", "empty"):
        (root / relative).mkdir(parents=True)
    for relative in ("a/x/f", "a./f", "b/f", "top"):
        (root / relative).write_bytes(relative.encode())
    expected = [p.relative_to(root).as_posix() for p in sorted(root.rglob("*"))]
    monkeypatch.setattr(Path, "rglob", lambda *args: pytest.fail("recursive materializing walk used"))
    with SnapshotIndex() as index:
        assert index.connection.execute("PRAGMA cache_size").fetchone()[0] == -2048
        assert index.connection.execute("PRAGMA temp_store").fetchone()[0] == 1
        assert index.connection.execute("PRAGMA mmap_size").fetchone()[0] == 0
        assert [p for p, _ in index.walk(root, ordered=True)] == expected
    (root / "redirect").symlink_to(root / "b", target_is_directory=True)
    with pytest.raises(OSError, match="symlink"):
        list(snapshot.iter_snapshot_files(root))


@pytest.mark.oracle
def test_queue_depth_refusal_and_no_python_recursion(tmp_path):
    root = tmp_path / "tree"
    current = root
    for _ in range(70):
        current /= "x"
        current.mkdir(parents=True, exist_ok=True)
    (current / "leaf").write_bytes(b"deep")
    with SnapshotIndex(limits=InventoryLimits(path_depth=80)) as index:
        assert sum(kind == "file" for _, kind in index.walk(root)) == 1
    with SnapshotIndex(limits=InventoryLimits(path_depth=32)) as index:
        with pytest.raises(SnapshotResourceRefusal, match="depth limit"):
            list(index.walk(root))


@pytest.mark.oracle
def test_stream_writer_matches_independent_rows_and_descriptor(tmp_path):
    root = tmp_path / "payload"
    root.mkdir()
    for name in ("z", "a"):
        (root / name).write_bytes(name.encode())
    expected = [oracle_row(p, root) for p in sorted(root.iterdir())]
    raw = b"".join(oracle_json(row) + b"\n" for row in expected)
    descriptor = snapshot._write_inventory(root, snapshot.iter_inventory(root))
    assert (root / "inventory.jsonl").read_bytes() == raw
    assert descriptor["sha256"] == hashlib.sha256(raw).hexdigest()
    assert descriptor["byte_count"] == len(raw)
    assert descriptor["item_count"] == 2


@pytest.mark.oracle
def test_iterator_is_incremental_and_rejects_duplicate_rows(tmp_path, monkeypatch):
    root = tmp_path / "snapshot"
    _manifest, rows = fixture(root)
    rows.append(dict(rows[0]))
    manifest = seal(root, rows)
    decoded = []
    native = snapshot.strict_json_loads
    def observed(raw):
        decoded.append(len(raw))
        return native(raw)
    monkeypatch.setattr(snapshot, "strict_json_loads", observed)
    iterator = snapshot.iter_snapshot_inventory(root, manifest)
    assert next(iterator) == rows[0]
    assert len(decoded) == 1
    with pytest.raises(OSError, match="duplicate path"):
        list(iterator)


@pytest.mark.oracle
def test_census_omission_is_not_authorized_by_completion_flags(tmp_path, monkeypatch):
    root = tmp_path / "snapshot"
    fixture(root)
    native = snapshot.iter_snapshot_files
    def broken_census(*args, **kwargs):
        for path in native(*args, **kwargs):
            if path.name != "a":
                yield path
    monkeypatch.setattr(snapshot, "iter_snapshot_files", broken_census)
    with pytest.raises(OSError, match="undeclared or missing"):
        snapshot.verify_snapshot(root, materialize_inventory=False)


MEMORY_PROGRAM = """
import json, resource, sys, time, tracemalloc
from pathlib import Path
from lattice.snapshot import verify_snapshot
tracemalloc.start()
started = time.monotonic()
result = verify_snapshot(Path(sys.argv[1]), materialize_inventory=False)
current, peak = tracemalloc.get_traced_memory()
print(json.dumps({'files': result['inventory']['item_count'], 'python_peak_bytes': peak,
 'rss_peak': resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
 'rss_unit': 'bytes' if sys.platform == 'darwin' else 'KiB',
 'elapsed_seconds': time.monotonic()-started}))
"""


@pytest.mark.oracle
def test_file_count_growth_at_constant_payload_bytes(tmp_path):
    results = []
    total = 1024 * 1024
    for count in (256, 8192):
        root = tmp_path / f"growth-{count}"
        fixture(root)
        # Replace independent inventory with independently enumerated payload.
        # Fixed 1 MiB of added file bytes at both counts; metadata necessarily grows.
        for number in range(count):
            (root / "blobs" / f"growth-{number:05d}").write_bytes(b"x" * (total // count))
        rows = [oracle_row(p, root) for p in sorted(root.rglob("*"))
                if p.is_file() and p.name not in {"snapshot.json", "inventory.jsonl"}]
        seal(root, rows)
        run = subprocess.run([sys.executable, "-c", MEMORY_PROGRAM, str(root)], capture_output=True, text=True,
                             timeout=90, env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"})
        assert run.returncode == 0, run.stderr
        result = json.loads(run.stdout)
        assert result["files"] == count + 3
        result["constant_added_payload_bytes"] = total
        results.append(result)
    print("SNAPSHOT_MEMORY " + json.dumps(results, sort_keys=True))
    # File-count arrays/maps would grow by several MiB here. The process also
    # includes interpreter/SQLite caches; RSS is retained, not used as a noisy gate.
    assert results[1]["python_peak_bytes"] - results[0]["python_peak_bytes"] < 2 * 1024 * 1024
