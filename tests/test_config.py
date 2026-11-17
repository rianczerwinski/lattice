"""Contract checks for AXISVI and standalone filesystem discovery."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

from lattice.config import LatticeConfig, discover_axisvi_root


def test_axisvi_quaternary_paths_follow_the_canon_package_layout(tmp_path: Path) -> None:
    config = LatticeConfig(data_root=tmp_path / "lattice", axisvi_root=tmp_path / "axisvi")

    canon = tmp_path / "axisvi" / "sui" / "mission" / "projects" / "canon"
    assert config.quaternary_root == canon / "src" / "canon" / "discovery" / "reference_cascade"
    assert config.quaternary_database == canon / "data" / "canon.db"
    assert config.quaternary_gatherctl == canon / "src" / "canon" / "discovery" / "reference_cascade" / "gatherctl.py"
    assert config.quaternary_command_prefix == (str(canon / "dev" / "runtime" / "venv" / "bin" / "canon-gather"),)


def test_explicit_quaternary_override_retains_the_portable_layout(tmp_path: Path) -> None:
    override = tmp_path / "portable-quaternary"
    config = LatticeConfig(data_root=tmp_path / "lattice", axisvi_root=None, quaternary_root_override=override)

    assert config.quaternary_root == override
    assert config.quaternary_database == override / "quaternary.sqlite3"
    assert config.quaternary_gatherctl == override / "tools" / "gatherctl.py"
    assert config.quaternary_command_prefix == (sys.executable, str(override / "tools" / "gatherctl.py"))


def workspace(tmp_path: Path) -> Path:
    root = tmp_path / "workspace"
    (root / "axis").mkdir(parents=True)
    (root / "sui").mkdir()
    return root


@pytest.mark.parametrize("layout", ["venv/site-packages/lattice", "custom-package-store/lattice"])
def test_installed_package_inside_workspace_does_not_acquire_workspace_roots(tmp_path, layout):
    root = workspace(tmp_path)
    package = root / layout
    package.mkdir(parents=True)
    assert discover_axisvi_root(package, {}) is None
    assert discover_axisvi_root(package, {"AXISVI_ROOT": str(root)}) == root


def test_source_checkout_and_editable_alias_keep_workspace_discovery(tmp_path):
    root = workspace(tmp_path)
    package = root / "axis/chariots/lattice/lattice"
    package.mkdir(parents=True)
    (package.parent / "pyproject.toml").write_text('[project]\nname = "lattice"\n')
    alias = tmp_path / "editable-package"
    alias.symlink_to(package, target_is_directory=True)
    assert discover_axisvi_root(package, {}) == root
    assert discover_axisvi_root(alias, {}) == root


def test_unrelated_adjacent_project_does_not_authorize_workspace_discovery(tmp_path):
    root = workspace(tmp_path)
    package = root / "packages/lattice"
    package.mkdir(parents=True)
    (package.parent / "pyproject.toml").write_text('[project]\nname = "unrelated-project"\n')
    assert discover_axisvi_root(package, {}) is None


def test_unreadable_source_project_metadata_is_not_silent_standalone_success(tmp_path):
    root = workspace(tmp_path)
    package = root / "checkout/lattice"
    package.mkdir(parents=True)
    (package.parent / "pyproject.toml").write_text('[project\nname = "lattice"\n')
    with pytest.raises(RuntimeError, match="source project metadata"):
        discover_axisvi_root(package, {})
    assert discover_axisvi_root(package, {"AXISVI_ROOT": str(root)}) == root
