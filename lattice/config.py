"""Filesystem and service configuration for the local Lattice instance."""

from __future__ import annotations

import math
import os
import sys
import tomllib
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path


LATTICE_ROOT = Path(__file__).resolve().parents[1]
PACKAGE_ROOT = Path(__file__).resolve().parent
WEB_DIST = PACKAGE_ROOT / "web_dist" if (PACKAGE_ROOT / "web_dist").is_dir() else LATTICE_ROOT / "web" / "dist"
WORKFLOW_PACK_ROOT = PACKAGE_ROOT / "workflow_packs" if (PACKAGE_ROOT / "workflow_packs").is_dir() else LATTICE_ROOT / "workflow_packs"


def discover_axisvi_root(start: Path = PACKAGE_ROOT, environ: Mapping[str, str] = os.environ) -> Path | None:
    """Infer the workspace only from a source checkout; installed clients opt in.

    Wheel/editable placement alone is not authority to widen allowed_file_roots.
    A resolved source package has the adjacent project metadata used by Hatch;
    installed entrypoints explicitly supply AXISVI_ROOT instead.
    """
    explicit = environ.get("AXISVI_ROOT")
    if explicit:
        root = Path(explicit).expanduser().resolve()
        if not (root / "axis").is_dir() or not (root / "sui").is_dir():
            raise RuntimeError(f"AXISVI_ROOT does not name an AXISVI repository: {root}")
        return root
    package = start.resolve()
    if package.name != "lattice":
        return None
    manifest = package.parent / "pyproject.toml"
    try:
        metadata = tomllib.loads(manifest.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except (OSError, UnicodeError, tomllib.TOMLDecodeError) as error:
        raise RuntimeError(f"Cannot read Lattice source project metadata: {manifest}") from error
    project = metadata.get("project")
    if not isinstance(project, dict) or project.get("name") != "lattice":
        return None
    for candidate in (package, *package.parents):
        if (candidate / "axis").is_dir() and (candidate / "sui").is_dir():
            return candidate
    return None


def user_data_root(environ: Mapping[str, str] = os.environ) -> Path:
    if sys.platform == "darwin":
        return Path.home() / "Library" / "Application Support" / "Lattice"
    base = Path(environ.get("XDG_DATA_HOME", Path.home() / ".local" / "share")).expanduser()
    return base / "axisvi" / "lattice"


AXIS_ROOT = discover_axisvi_root()
DEFAULT_DATA_ROOT = user_data_root()


@dataclass(frozen=True)
class LatticeConfig:
    data_root: Path
    host: str = "127.0.0.1"
    port: int = 9010
    octopus_base_url: str = "http://127.0.0.1:8000"
    lease_seconds: int = 900
    axisvi_root: Path | None = AXIS_ROOT
    quaternary_root_override: Path | None = None
    workflow_pack_roots_extra: tuple[Path, ...] = ()
    public_url: str | None = None
    frame_origins: tuple[str, ...] = ()
    runtime_id: str = "source"
    # Explicit operator configuration; None retains installed source guards.
    retirement_configuration: Path | None = None
    # Provider wall-clock execution is independent of renewable ownership.
    provider_execution_seconds: float = 900.0
    operator_instructions_file: Path | None = None

    def __post_init__(self) -> None:
        value = self.provider_execution_seconds
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
            raise ValueError("provider_execution_seconds must be a finite positive number")
        if self.operator_instructions_file is not None and not self.operator_instructions_file.is_absolute():
            raise ValueError("operator_instructions_file must be an absolute path")

    @classmethod
    def from_environment(cls) -> "LatticeConfig":
        try:
            execution_seconds = float(os.environ.get("LATTICE_PROVIDER_EXECUTION_SECONDS", "900"))
        except ValueError as error:
            raise ValueError("LATTICE_PROVIDER_EXECUTION_SECONDS must be a finite positive number") from error
        axisvi_root = discover_axisvi_root()
        default_data = user_data_root()
        data_root = Path(os.environ.get("LATTICE_DATA_DIR", default_data)).expanduser()
        instructions = os.environ.get("LATTICE_OPERATOR_INSTRUCTIONS_FILE")
        native_instructions = data_root.absolute() / "operator-instructions.md"
        extra_pack_roots = tuple(Path(value).expanduser().resolve() for value in os.environ.get("LATTICE_WORKFLOW_PACK_ROOTS", "").split(os.pathsep) if value)
        return cls(
            data_root=data_root,
            host=os.environ.get("LATTICE_HOST", "127.0.0.1"),
            port=int(os.environ.get("LATTICE_PORT", "9010")),
            octopus_base_url=os.environ.get("LATTICE_OCTOPUS_URL", "http://127.0.0.1:8000"),
            axisvi_root=axisvi_root,
            quaternary_root_override=Path(os.environ["LATTICE_QUATERNARY_ROOT"]).expanduser().resolve() if os.environ.get("LATTICE_QUATERNARY_ROOT") else None,
            workflow_pack_roots_extra=extra_pack_roots,
            public_url=os.environ.get("LATTICE_PUBLIC_URL"),
            frame_origins=tuple(value.rstrip("/") for value in os.environ.get("LATTICE_FRAME_ORIGINS", "").split(",") if value),
            runtime_id=os.environ.get("LATTICE_RUNTIME_ID", "source"),
            provider_execution_seconds=execution_seconds,
            operator_instructions_file=Path(instructions).expanduser() if instructions else (
                native_instructions if native_instructions.is_symlink() or native_instructions.exists() else None
            ),
        )

    @property
    def database(self) -> Path:
        return self.data_root / "lattice.sqlite3"

    @property
    def blobs(self) -> Path:
        return self.data_root / "blobs"

    @property
    def runs(self) -> Path:
        return self.data_root / "model-runs"

    @property
    def operator_token(self) -> Path:
        return self.data_root / "operator-token"

    @property
    def backups(self) -> Path:
        return self.data_root / "backups"

    @property
    def quaternary_root(self) -> Path | None:
        if self.quaternary_root_override:
            return self.quaternary_root_override
        if self.axisvi_root:
            return self.axisvi_root / "sui" / "mission" / "projects" / "canon" / "src" / "canon" / "discovery" / "reference_cascade"
        return None

    @property
    def quaternary_database(self) -> Path | None:
        if self.quaternary_root_override:
            return self.quaternary_root_override / "quaternary.sqlite3"
        if self.axisvi_root:
            return self.axisvi_root / "sui" / "mission" / "projects" / "canon" / "data" / "canon.db"
        return None

    @property
    def quaternary_gatherctl(self) -> Path | None:
        if self.quaternary_root_override:
            return self.quaternary_root_override / "tools" / "gatherctl.py"
        if self.quaternary_root:
            return self.quaternary_root / "gatherctl.py"
        return None

    @property
    def quaternary_command_prefix(self) -> tuple[str, ...] | None:
        if self.quaternary_root_override:
            return (sys.executable, str(self.quaternary_root_override / "tools" / "gatherctl.py"))
        if self.axisvi_root:
            canon_root = self.axisvi_root / "sui" / "mission" / "projects" / "canon"
            return (str(canon_root / "dev" / "runtime" / "venv" / "bin" / "canon-gather"),)
        return None

    @property
    def workflow_pack_roots(self) -> tuple[Path, ...]:
        return (WORKFLOW_PACK_ROOT, *(path.expanduser().resolve() for path in self.workflow_pack_roots_extra))

    @property
    def allowed_file_roots(self) -> tuple[Path, ...]:
        return (self.axisvi_root,) if self.axisvi_root else (self.data_root,)
