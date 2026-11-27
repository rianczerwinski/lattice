"""Exercise scheduler preparation in a private real candidate interpreter."""
import hashlib
import json

import pytest

from lattice import production_writer_boundary as reader
from lattice.installed_accounting import SOURCES
from lattice.scheduled_settings import resolve
from ops import install
from ops import installer_backup_selection
from test_migration_permit import candidate
from test_scheduler_publication import scheduled


def _reference(path):
    return {"ref": str(path), "revision": None,
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}


def _write(path, value):
    path.write_text(json.dumps(value, sort_keys=True))


def _protected_schedule(scheduled, tmp_path, fault=None):
    target, sources = scheduled
    roots = {name: tmp_path / name for name in ("worker_root", "repository", "control", "kit")}
    for root in roots.values():
        root.mkdir()
    worker_lock = roots["worker_root"] / "worker.lock"
    worker_lock.touch()
    configuration = json.loads(sources.configuration.read_bytes())
    qualification = tmp_path / "qualification.json"
    configuration.update(
        backend={"kind": "restic-online-v1", **{
            name: str(roots[name]) for name in ("repository", "control", "kit")
        }},
        control_root=str(roots["worker_root"]),
        writer_boundary=str(roots["worker_root"] / reader.MARKER),
        closure_qualification=str(qualification),
    )
    _write(sources.configuration, configuration)
    names = {name + ".py" for name in SOURCES} | {
        "production_writer_boundary.py", "backup_operator.py", "scheduled_settings.py",
        "backup_integrity.py", "allocation_retirement.py", "backup_worker.py",
        "launchd_backup.py", "backup_finalization.py", "installed_accounting.py",
    }
    package = target / "package/lattice"
    source_hashes = {name: _reference(package / name)["sha256"] for name in names}
    if fault == "source":
        source_hashes["backup_operator.py"] = "0" * 64
    domain = {name: str(roots[name]) for name in ("worker_root", "repository", "control")}
    domain.update(worker_identity=reader._identity(worker_lock, file=True),
                  repository_identity=reader._identity(roots["repository"]),
                  control_identity=reader._identity(roots["control"]))
    _write(qualification, {
        "contract_version": "LatticeQuiescenceQualification/1.0", "state": "qualified",
        "allocation_accounting": {
            "domain": domain,
            "supported_writers": {
                "runtime": str(tmp_path / "different-runtime" if fault == "runtime" else target),
                "package": str(package),
                "mutation_boundary": reader.BOUNDARY,
                "threat_model": "cooperative-supported-launchers",
                "configuration": _reference(sources.configuration),
                "sources": source_hashes,
                "paths": {name: {"path": str(root), "identity": reader._identity(root)}
                          for name, root in roots.items()},
            },
        },
    })
    return roots, qualification


@pytest.mark.parametrize("fault, match", [
    (None, None),
    ("runtime", "supported writer runtime origin differs"),
    ("source", "supported writer source changed"),
])
def test_protected_candidate_binds_exact_admission_before_receipt(
    scheduled, tmp_path, fault, match,
):
    target, sources = scheduled
    roots, _ = _protected_schedule(scheduled, tmp_path, fault)
    if fault:
        with pytest.raises(RuntimeError, match=match):
            install.prepare_scheduled_components(target, sources)
        assert not (target / "scheduled-backup.json").exists()
    else:
        result = install.prepare_scheduled_components(target, sources)
        assert result["runtime"] == str(target)
        assert install.scheduled_components(target)["files"] == result["files"]
    assert all(not (root / reader.MARKER).exists() for root in roots.values())
    assert not install.LAUNCH_AGENTS.exists()


def test_backup_selection_requires_actual_protected_writer_markers(scheduled, tmp_path):
    target, sources = scheduled
    roots, qualification = _protected_schedule(scheduled, tmp_path)
    install.prepare_scheduled_components(target, sources)
    selected = resolve(target, data_root=install.DEFAULT_DATA_ROOT)
    with pytest.raises(RuntimeError, match='FileNotFoundError'):
        installer_backup_selection._check_candidate(install, selected)
    for root in roots.values():
        _write(root / reader.MARKER, {'qualification': _reference(qualification)})
    installer_backup_selection._check_candidate(install, selected)
    _write(roots['kit'] / reader.MARKER, {'qualification': {}})
    with pytest.raises(RuntimeError, match='supported writer marker admission differs'):
        installer_backup_selection._check_candidate(install, selected)
