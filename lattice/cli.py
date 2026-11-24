"""Operational CLI for the recoverable local Lattice service."""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request
import uuid
from copy import deepcopy
from dataclasses import replace
from contextlib import closing
from pathlib import Path
from typing import Any

import uvicorn
import lattice as lattice_package
from .execution import installed_adapter_status

from .canonical import canonical_bytes, generated_object, sha256_bytes, strict_json_loads
from .client import LatticeClient
from .contracts import ExternalOperationWithdrawalRequestV1, ExecutionSubmissionV1, HistoricalExecutionImportV1, InvocationBatchCreateV1, InvocationBatchPreviewV1
from .__about__ import __version__
from .config import LatticeConfig
from .diagnostics import assess_data_root
from .outport import OutportService, outport_executable, resolve_lattice_service
from .runtime_attestation import tree_inventory, validate_tree_set, validate_provider_attestations
from .runtime_identity import latest_closure_state
from .security import ensure_cli_token
from .server import create_app
from .snapshot import create_snapshot, restore_snapshot, snapshot_header_identity, verify_snapshot


LAUNCHD_LABEL = "com.axisvi.lattice"
BACKUP_LAUNCHD_LABEL = "com.axisvi.lattice.backup"


def _version() -> str:
    return __version__


def _service(config: LatticeConfig) -> OutportService | None:
    return resolve_lattice_service(config.axisvi_root) if config.axisvi_root else None


def _effective_config(config: LatticeConfig, *, explicit_port: int | None) -> tuple[LatticeConfig, OutportService | None]:
    service = _service(config)
    if service is not None:
        if explicit_port is not None and explicit_port != service.port:
            raise RuntimeError(f"AXISVI Lattice must use Outport's :{service.port} allocation, not :{explicit_port}")
        return replace(config, port=service.port, public_url=service.url, frame_origins=service.frame_origins), service
    if explicit_port is None:
        raise RuntimeError("standalone Lattice requires --port because no Outport project identity is available")
    return replace(config, port=explicit_port, public_url=f"http://127.0.0.1:{explicit_port}"), None


def _health(service: OutportService, *, timeout: float = 2.0) -> dict[str, Any]:
    request = urllib.request.Request(f"{service.loopback_url}/api/health", headers={"Host": f"127.0.0.1:{service.port}"})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw = response.read()
    except (urllib.error.URLError, TimeoutError, OSError) as error:
        raise RuntimeError(f"Lattice is not healthy on Outport :{service.port}: {error}") from error
    try:
        payload = json.loads(raw)
    except json.JSONDecodeError as error:
        raise RuntimeError("Lattice health response is not JSON") from error
    if not isinstance(payload, dict) or payload.get("status") != "ok" or payload.get("service") != "lattice":
        raise RuntimeError(f"Lattice health response is not healthy: {payload}")
    return payload


def _service_routes(service: OutportService, cli_token: str, *, timeout: float = 35.0) -> list[dict[str, Any]]:
    request = urllib.request.Request(
        f"{service.loopback_url}/api/v1/routes/probe",
        data=b"{}",
        method="POST",
        headers={"Host": f"127.0.0.1:{service.port}", "Authorization": f"Bearer {cli_token}", "Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            payload = json.loads(response.read())
    except (urllib.error.URLError, TimeoutError, OSError, json.JSONDecodeError) as error:
        raise RuntimeError(f"Lattice service adapter status is unreadable on Outport :{service.port}: {error}") from error
    if not isinstance(payload, list) or any(not isinstance(item, dict) for item in payload):
        raise RuntimeError("Lattice service adapter status is not a list of provider objects")
    return payload


def _emit(value: Any, *, as_json: bool) -> None:
    if as_json:
        print(json.dumps(value, indent=2, sort_keys=True))
    elif isinstance(value, dict):
        for key, item in value.items():
            rendered = json.dumps(item, sort_keys=True) if isinstance(item, (dict, list)) else str(item)
            print(f"{key}: {rendered}")
    else:
        print(value)


def _check(name: str, operation) -> dict[str, Any]:
    try:
        detail = operation()
        return {"name": name, "state": "pass", "detail": detail}
    except Exception as error:
        return {"name": name, "state": "fail", "detail": f"{type(error).__name__}: {error}"}


def _launchd_job_status(label: str, *, require_running: bool) -> dict[str, Any]:
    if sys.platform != "darwin":
        raise RuntimeError("launchd supervision is required only on macOS")
    target = f"gui/{os.getuid()}/{label}"
    result = subprocess.run(["launchctl", "print", target], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False)
    if result.returncode != 0:
        detail = result.stderr.decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"{target} is not loaded: {detail}")
    output = result.stdout.decode("utf-8", errors="replace")
    running = "state = running" in output
    if require_running and not running:
        raise RuntimeError(f"{target} is loaded but not running")
    return {"label": label, "loaded": True, "running": running}


def _launchd_status() -> dict[str, Any]:
    return {
        "service": _launchd_job_status(LAUNCHD_LABEL, require_running=True),
        "backup": _launchd_job_status(BACKUP_LAUNCHD_LABEL, require_running=False),
    }


def _runtime_status() -> dict[str, Any]:
    executable = Path(sys.executable).resolve()
    module = Path(__file__).resolve()
    editable = "site-packages" not in module.parts
    if editable:
        raise RuntimeError(f"Lattice is running from an editable/source checkout: {module}")
    if "axis/chariots/loom" in str(executable) or "axis/chariots/loom" in str(module):
        raise RuntimeError("installed runtime still references the retired loom checkout")
    runtime_root = next((parent for parent in module.parents if parent.parent.name == "versions"), None)
    if runtime_root is None:
        raise RuntimeError(f"installed Lattice module is not inside a versioned runtime: {module}")
    manifest_path = runtime_root / "runtime.json"
    try:
        raw = manifest_path.read_bytes()
        manifest = strict_json_loads(raw)
    except (OSError, ValueError, UnicodeDecodeError) as error:
        raise RuntimeError(f"installed runtime manifest is unreadable: {manifest_path}") from error
    if not isinstance(manifest, dict) or canonical_bytes(manifest) != raw or set(manifest) != {"generated_object", "contract_version", "runtime_id", "python", "packages", "module_locations", "source_trees", "provider_attestations"}:
        raise RuntimeError("installed runtime manifest is not exact canonical LatticeInstalledRuntime/4.0 JSON")
    envelope = manifest.get("generated_object")
    required = {"contract_version", "role", "kind", "schema", "artifact_id", "generated_at", "producer", "subject", "sources"}
    if not isinstance(envelope, dict) or set(envelope) != required or envelope.get("contract_version") != 1 or envelope.get("role") != "canonical" or envelope.get("kind") != "lattice-installed-runtime" or envelope.get("schema") != {"name": "lattice-installed-runtime", "version": 4} or envelope.get("producer") != {"name": "lattice-installer", "version": "4.0.0"}:
        raise RuntimeError("installed runtime generated-object envelope is invalid")
    artifact_id = envelope.get("artifact_id")
    try:
        artifact_uuid = uuid.UUID(str(artifact_id).removeprefix("artifact:"))
    except ValueError as error:
        raise RuntimeError("installed runtime artifact identity is invalid") from error
    if artifact_id != f"artifact:{artifact_uuid}" or envelope.get("subject") != f"lattice:installed-runtime:{runtime_root.name}":
        raise RuntimeError("installed runtime artifact does not describe the selected generation")
    sources = envelope.get("sources")
    if not isinstance(sources, list) or len(sources) != 2:
        raise RuntimeError("installed runtime lacks exact source provenance")
    for source in sources:
        if not isinstance(source, dict) or set(source) != {"ref", "revision", "sha256"} or not isinstance(source["ref"], str) or not source["ref"] or source["revision"] is None and source["sha256"] is None:
            raise RuntimeError("installed runtime carries a malformed source binding")
    locations = manifest.get("module_locations")
    actual_locations = {"lattice": str(Path(lattice_package.__file__).resolve())}
    if manifest.get("contract_version") != "LatticeInstalledRuntime/4.0" or manifest.get("runtime_id") != runtime_root.name or manifest.get("python") != str(executable) or locations != actual_locations:
        raise RuntimeError("installed runtime manifest disagrees with the executing environment")
    try:
        expected_trees = validate_tree_set(manifest.get("source_trees"))
    except ValueError as error:
        raise RuntimeError("installed runtime source-tree attestation is malformed") from error
    actual_trees = {"lattice": tree_inventory(Path(lattice_package.__file__).resolve().parent)}
    if actual_trees != expected_trees:
        raise RuntimeError("installed runtime application bytes disagree with its source-tree attestation")
    try:
        provider_attestations = validate_provider_attestations(manifest.get("provider_attestations"))
    except ValueError as error:
        raise RuntimeError(str(error)) from error
    return {"version": _version(), "runtime_id": runtime_root.name, "artifact_id": artifact_id, "runtime_artifact_id": artifact_id, "runtime_tree_digest": sha256_bytes(canonical_bytes(expected_trees["lattice"])), "provider_attestation_digest": sha256_bytes(canonical_bytes(provider_attestations)), "runtime_manifest_path": str(manifest_path), "runtime_manifest_sha256": sha256_bytes(raw), "executable": str(executable), "module": str(module), "editable": False, "provider_profiles": {item["provider_code"]: item["profile_id"] for item in provider_attestations}}


def _adapter_status(service: OutportService | None = None, cli_token: str | None = None) -> dict[str, Any]:
    if service is not None and cli_token is None:
        raise RuntimeError("service adapter probes require an operator capability")
    statuses = _service_routes(service, cli_token) if service is not None and cli_token is not None else installed_adapter_status(probe_versions=False)
    required = {item["provider_code"]: item for item in statuses if item["provider_code"] in {"anthropic", "openai"}}
    missing = [provider for provider in ("anthropic", "openai") if provider not in required or not required[provider]["qualified"] or required[provider].get("operational") is not True]
    profile_gaps = [provider for provider, item in required.items() if not {"compiled-fresh", "workspace-agent", "native-continuation"}.issubset(set(item.get("qualified_profiles", [])))]
    if missing or profile_gaps:
        raise RuntimeError(f"required adapters are not qualified: unavailable={missing}, profile_gaps={profile_gaps}")
    return {provider: {"model": item["model_code"], "cli": item["official_cli"], "profiles": item["qualified_profiles"]} for provider, item in sorted(required.items())}


def _backup_status(config: LatticeConfig, *, require_protected: bool = True) -> dict[str, Any]:
    from .scheduled_settings import resolve, control
    selected = resolve(data_root=config.data_root)
    result = control(selected, 'protection')
    if require_protected and result['status'] != 'protected':
        raise RuntimeError('backup protection: ' + json.dumps(result))
    return result


def _database_status(config: LatticeConfig) -> dict[str, Any]:
    report = assess_data_root(config.data_root)
    if report["schema_version"] != report["expected_schema_version"]:
        raise RuntimeError(f"Lattice schema generation is {report['schema_version']}, expected {report['expected_schema_version']}")
    return report


def _closure_status(config: LatticeConfig) -> dict[str, Any]:
    return latest_closure_state(config.data_root)


def _write_doctor_receipt(path: Path, *, result: dict[str, Any], runtime: dict[str, Any], database: dict[str, Any]) -> None:
    if result["status"] != "pass":
        raise RuntimeError("a failing doctor run cannot mint a qualification receipt")
    envelope = generated_object(
        kind="lattice-doctor-receipt",
        schema_name="lattice-doctor-receipt",
        subject=f"lattice:installed-runtime:{runtime['runtime_id']}",
        role="snapshot",
        sources=[
            {"ref": f"file:{runtime['runtime_manifest_path']}", "revision": runtime["runtime_id"], "sha256": runtime["runtime_manifest_sha256"]},
            {"ref": "lattice:data-root", "revision": database["state_digest"], "sha256": None},
        ],
    )
    value = {
        "generated_object": envelope,
        "contract_version": "LatticeDoctorReceipt/1.0",
        "status": "pass",
        "runtime_id": runtime["runtime_id"],
        "runtime_artifact_id": runtime["runtime_artifact_id"],
        "runtime_tree_digest": runtime["runtime_tree_digest"],
        "provider_attestation_digest": runtime["provider_attestation_digest"],
        "checks": result["checks"],
        "doctor_output": result,
    }
    raw = canonical_bytes(value)
    if path.exists():
        if path.is_symlink() or path.read_bytes() != raw:
            raise FileExistsError(f"doctor receipt path already contains different bytes: {path}")
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.pending")
    with temporary.open("xb") as handle:
        os.fchmod(handle.fileno(), 0o600)
        handle.write(raw)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)


def _service_log_config(directory: Path) -> dict[str, Any]:
    """Configure one daemon's disposable diagnostics, never its retained history.

    Each stream keeps 5 MiB active plus three archives. The directory must be
    exclusive to this server process: RotatingFileHandler is not multi-process.
    Raw stdout/stderr and a single oversized record remain outside this bound.
    """
    directory = directory.expanduser().resolve()
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    config = deepcopy(uvicorn.config.LOGGING_CONFIG)
    for name, filename in (("default", "service.diagnostic.log"), ("access", "service.access.log")):
        config["handlers"][name] = {
            "class": "logging.handlers.RotatingFileHandler",
            "formatter": name,
            "filename": str(directory / filename),
            "maxBytes": 5 * 1024 * 1024,
            "backupCount": 3,
            "encoding": "utf-8",
            "errors": "backslashreplace",
        }
        config["formatters"][name]["use_colors"] = False
        config["formatters"][name]["fmt"] = "%(asctime)s " + config["formatters"][name]["fmt"]
    # Uvicorn's non-propagating loggers own their handlers; other ordinary
    # Python diagnostics reach this handler once through the root logger.
    config["root"] = {"handlers": ["default"], "level": "INFO"}
    return config


def command_serve(args: argparse.Namespace) -> int:
    config, _service_identity = _effective_config(LatticeConfig.from_environment(), explicit_port=args.port)
    log_config = _service_log_config(args.log_directory) if args.log_directory is not None else uvicorn.config.LOGGING_CONFIG
    uvicorn.run(create_app(config), host=config.host, port=config.port, log_level=args.log_level, access_log=True, log_config=log_config, workers=1)
    return 0


def command_open(args: argparse.Namespace) -> int:
    config = LatticeConfig.from_environment()
    service = _service(config)
    if service is None and args.port is None:
        raise RuntimeError("standalone Lattice open requires --port")
    port = service.port if service is not None else args.port
    loopback_url = service.loopback_url if service is not None else f"http://127.0.0.1:{port}"
    public_url = service.url if service is not None else loopback_url
    cli_token = ensure_cli_token(config.operator_token)
    request = urllib.request.Request(
        f"{loopback_url}/api/session/bootstrap",
        data=b"{}",
        method="POST",
        headers={"Host": f"127.0.0.1:{port}", "Authorization": f"Bearer {cli_token}", "Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=5) as response:
            payload = json.loads(response.read())
    except (urllib.error.URLError, TimeoutError, OSError, json.JSONDecodeError) as error:
        raise RuntimeError(f"Lattice browser bootstrap failed: {error}") from error
    bootstrap = payload.get("bootstrap_token") if isinstance(payload, dict) else None
    if not isinstance(bootstrap, str):
        raise RuntimeError("Lattice browser bootstrap returned no operator capability")
    import webbrowser
    browser_url = f"{public_url.rstrip('/')}/#operator-bootstrap={urllib.parse.quote(bootstrap, safe='')}"
    if not webbrowser.open(browser_url):
        raise RuntimeError("the system browser did not accept the Lattice URL")
    return 0


def command_status(args: argparse.Namespace) -> int:
    config = LatticeConfig.from_environment()
    service = _service(config)
    if service is None:
        if args.port is None:
            raise RuntimeError("standalone Lattice status requires --port")
        service = OutportService(project="standalone", instance="standalone", name="lattice", port=args.port, hostname="127.0.0.1", url=f"http://127.0.0.1:{args.port}", up=False)
    try:
        health = _health(service)
        running = True
    except RuntimeError as error:
        health = {"error": str(error)}
        running = False
    result = {"identity": service.__dict__, "running": running, "health": health, "data_root": str(config.data_root), "version": _version()}
    try:
        result['backup_protection'] = _backup_status(config, require_protected=False)
    except (OSError, ValueError, RuntimeError, KeyError) as error:
        result['backup_protection'] = {'status': 'unavailable', 'error': str(error), 'recovery_boundary_age_seconds': None}
    _emit(result, as_json=args.json)
    return 0 if running else 1


def command_backup(args: argparse.Namespace) -> int:
    # Launch the immutable wrapper in its pinned interpreter. Its worker owns
    # the reservation through publication and independent verification.
    from .scheduled_settings import resolve, control
    config = LatticeConfig.from_environment()
    if args.to or args.resume:
        raise ValueError('--to and --resume PATH require backup-legacy; normal backup uses configured resources and --resume-job')
    selected = resolve(Path(args.runtime) if args.runtime else None, data_root=config.data_root)
    if args.action in {'status', 'cancel'}:
        if not args.job:
            raise ValueError('--job is required for status/cancel')
        _emit(control(selected, args.action, job=args.job), as_json=args.json)
        return 0
    if args.job:
        raise ValueError('--job requires status/cancel; use --resume-job for exact resumption')
    # Completion authority is this call, never the shared schedule status file.
    import uuid
    from .backup_worker import _digest, _read
    invocation_id = uuid.uuid4().hex
    program = """import importlib.util,json,runpy,sys
from pathlib import Path
home=Path(sys.argv[1]); spec=importlib.util.spec_from_file_location('storage',home/'storage.py')
storage=importlib.util.module_from_spec(spec); sys.modules['storage']=storage; spec.loader.exec_module(storage)
sys.argv=[str(home/'lattice_backup.py'),*sys.argv[2:]]
wrapper=runpy.run_path(str(home/'lattice_backup.py'))
result={}
code=wrapper['main'](result_out=result)
print(json.dumps(result))
sys.exit(code)
"""
    argv = [str(selected.runtime / '.venv/bin/python'), '-B', '-c', program, str(selected.home),
            '--data-root', str(config.data_root), '--operator-config', str(selected.configuration), '--invocation-id', invocation_id]
    if args.reason is not None:
        argv += ['--reason', args.reason]
    if args.resume_job:
        argv += ['--resume-job', args.resume_job]
    result = subprocess.run(argv, cwd=selected.runtime, capture_output=True, text=True, check=False,
        env={'LATTICE_DATA_DIR': str(config.data_root), 'LATTICE_RUNTIME_ID': selected.runtime.name, 'PATH': os.defpath, 'PYTHONDONTWRITEBYTECODE': '1'})
    if result.returncode:
        raise RuntimeError('installed backup wrapper failed: ' + result.stderr.strip())
    if not result.stdout.strip():
        raise RuntimeError('installed backup wrapper returned no completion receipt')
    receipt = strict_json_loads(result.stdout.strip().splitlines()[-1])
    if (receipt.get('invocation_id') != invocation_id
            or receipt.get('configuration_sha256') != _digest(selected.configuration)
            or receipt.get('dataRoot') != str(config.data_root.resolve())):
        raise RuntimeError('backup invocation binding differs')
    job = receipt.get('job') or {}
    publication = job.get('publication') or {}
    if receipt.get('phase') != 'complete' or job.get('state') != 'complete' or not publication.get('independent_validation'):
        raise RuntimeError('backup did not publish an independently verified generation: ' + str(receipt))
    from .backup_worker import BackupWorker
    request_path = BackupWorker(Path(selected.operator['control_root'])).home(job['job_id']) / 'request.json'
    request = _read(request_path)
    if (job.get('request_sha256') != _digest(request_path)
            or request['job_id'] != job['job_id']
            or request['source'] != str(config.data_root.resolve())
            or request.get('consumer', {}).get('configuration') != selected.operator
            or (args.reason is not None and request['reason'] != args.reason)
            or publication.get('job_id') != job['job_id']
            or publication.get('source') != request['source']
            or publication.get('source_identity') != request['source_identity']):
        raise RuntimeError('backup request binding differs')
    _emit({'snapshot': publication['path'], 'artifact_id': publication['artifact_id'],
           'state_digest': publication.get('state_digest'), **job, 'protection': receipt['protection']}, as_json=args.json)
    return 0


def command_backup_legacy(args: argparse.Namespace) -> int:
    config = LatticeConfig.from_environment()
    snapshot = create_snapshot(
        config.data_root,
        backup_root=Path(args.to).expanduser() if args.to else None,
        reason=args.reason,
        source_revision=None,
        schema_version=None,
        state_digest=None,
        require_idle=True,
        resume=Path(args.resume) if getattr(args, "resume", None) else None,
    )
    # create_snapshot verifies the captured state, compressed database identity,
    # inventory and restored SQLite bytes before publishing. Scanning the live
    # archive before capture and verifying the same result again adds no new
    # recovery guarantee. Independent operator verification remains available.
    manifest = json.loads((snapshot / "snapshot.json").read_bytes())
    _emit({"snapshot": str(snapshot), "artifact_id": manifest["generated_object"]["artifact_id"], "state_digest": manifest["state_digest"]}, as_json=args.json)
    return 0


def command_restore(args: argparse.Namespace, *, archive_operation=None) -> int:
    from .restore_custody import descriptors
    inherited_fds = descriptors()
    if inherited_fds:
        os.environ["LATTICE_RESTORE_FOREGROUND"] = "1"
    config = LatticeConfig.from_environment()
    destination = Path(args.to).expanduser()
    from .backup_recovery import settings, limits as recovery_limits, discover, repository_store, native_candidate, retained_native_reference
    operator = None
    runtime = Path(args.runtime) if args.runtime else None
    if args.operator_config or runtime is not None or (not args.snapshot and not args.repository) or (args.snapshot and args.snapshot.startswith('restic:') and not args.repository):
        operator = settings(data_root=config.data_root, runtime=runtime, operator_config=args.operator_config, bind_source=not bool(args.snapshot))
    inventory_limits, limits = recovery_limits(operator)
    selected = None
    native_reference = bool(args.snapshot and args.snapshot.startswith('restic:'))
    raw = Path(args.raw_to).expanduser() if args.raw_to else destination.with_name('.' + destination.name + '.repository-raw')
    raw = raw.absolute()
    destination = destination.absolute()
    if native_reference or not args.snapshot or any((args.repository, args.recovery_kit, args.recovery_control)):
        with repository_store(source=config.data_root, operator=operator, repository=args.repository,
                              kit=args.recovery_kit, control=args.recovery_control, inherited_fds=inherited_fds) as store:
            retained = retained_native_reference(raw)
            if args.snapshot:
                if not native_reference:
                    raise ValueError('repository controls require a restic: recovery reference')
                if retained is not None and args.snapshot != retained:
                    raise OSError('restore resume binding differs: explicit recovery point conflicts')
                reference = args.snapshot
            elif retained is not None:
                reference = retained
            else:
                selected = discover(source=config.data_root, backups=config.backups,
                                    operator=operator or {'control_root':str(config.backups.parent)}, store=store,
                                    allow_typed_archive=archive_operation is not None)
                reference = selected['path']
            if reference.startswith('restic:'):
                if store is None:
                    raise ValueError('native recovery requires repository custody and a separately retained kit')
                from .repository_backup import RepositoryBackups
                from .snapshot_repository import document
                selected = native_candidate(store, reference.removeprefix('restic:'), operator=operator)
                if raw == destination or raw.is_relative_to(destination) or destination.is_relative_to(raw):
                    raise ValueError('raw and detached destinations must be separate')
                for target in (raw, destination):
                    for custody in (store.repo.path, store.repo.kit, store.repo.control):
                        if target == custody or target.is_relative_to(custody) or custody.is_relative_to(target):
                            raise ValueError('restore destinations must be separate from repository custody')
                result = RepositoryBackups(store, validation_limits=limits).restore(selected['repository_snapshot'], raw, destination)
                operation = raw.with_name('.' + raw.name + '.repository-restore')
                _emit({'destination':str(destination.resolve()), 'source_snapshot':reference,
                       'backend':selected['backend'], 'artifact_id':selected['artifact_id'],
                       'recovery_boundary':selected, 'raw_destination':str(raw),
                       'materialization':document(operation/'status.json'),
                       'validation':result['conclusion'], 'repository_integrity':result['repository_integrity'],
                       'lattice_detachment_verified':result['lattice_detachment_verified'],
                       'continuation_policy':'detached-history-explicit-continuation-only'}, as_json=args.json)
                return 0
            snapshot = Path(reference)
    else:
        snapshot = Path(args.snapshot).expanduser()
    if args.raw_to:
        raise ValueError('--raw-to requires a native repository recovery point')
    from .historical_custody import restore_scope
    snapshot_address = snapshot.expanduser().absolute()
    selected_archive = selected.get('archive_address') if selected is not None else None
    if (archive_operation is not None and args.snapshot and snapshot_address.parent == config.backups.absolute()
            and not snapshot_address.exists()):
        from .historical_custody import read_archive_address
        selected_archive = read_archive_address(config.backups, snapshot_address)
    if selected_archive is not None:
        from .typed_historical_restore import restore_archive_address
        result = restore_archive_address(
            config.backups, selected_archive, destination, open_operation=archive_operation,
            inherited_fds=inherited_fds, limits=inventory_limits,
            expected_source=None if args.snapshot else config.data_root,
        )
        _emit(result, as_json=args.json)
        return 0
    with restore_scope(config.backups, snapshot_address, destination) as snapshot:
        contract, header_sha256 = snapshot_header_identity(snapshot, limits=inventory_limits)
        online = contract == "LatticeBackup/5.0"
        if online:
            header = verify_snapshot(snapshot, materialize_inventory=False, limits=inventory_limits,
                                     expected_header_sha256=header_sha256)
            from .snapshot_verification import verify_snapshot_v5
            verify_snapshot_v5(snapshot, limits=limits)
        if online and operator is not None:
            from .historical_restore import restore_online
            manifest = restore_online(snapshot, destination, header, limits=inventory_limits)
        else:
            manifest = restore_snapshot(snapshot, destination, limits=inventory_limits, materialize_inventory=False,
                                        expected_header_sha256=header_sha256)
        if online:
            from .snapshot_verification import ValidationLimits, document, verify_historical_restore
            # Detachment deliberately changes admitted rows. Validate its receipt in
            # one pinned read boundary; interval diagnostic tails are not authority.
            with closing(sqlite3.connect((destination.resolve() / "lattice.sqlite3").as_uri() + "?mode=ro", uri=True)) as connection:
                connection.execute("BEGIN")
                report = verify_historical_restore(connection, destination.resolve() / "blobs",
                    pointer=document(destination / "acceptance/historical-restore.json", limits), limits=limits)
            result = {"state_digest": None, "validation": report}
        else:
            report = assess_data_root(destination, limits=inventory_limits)
            if manifest.get("state_digest") is not None and report["state_digest"] != manifest["state_digest"]:
                raise OSError("restored Lattice state does not match its snapshot")
            result = {"state_digest": report["state_digest"]}
        _emit({"destination": str(destination.resolve()), "source_snapshot": str(snapshot_address), "backend": "filesystem", "artifact_id": manifest["generated_object"]["artifact_id"], **result, 'recovery_boundary': selected}, as_json=args.json)
        return 0


def _read_json_object(path_value: str, *, label: str) -> dict[str, Any]:
    raw = Path(path_value).expanduser().read_bytes()
    try:
        payload = strict_json_loads(raw)
    except (UnicodeDecodeError, ValueError, json.JSONDecodeError) as error:
        raise ValueError(f"{label} is not exact JSON: {error}") from error
    if not isinstance(payload, dict):
        raise ValueError(f"{label} must be a JSON object")
    return payload


def command_invoke(args: argparse.Namespace) -> int:
    payload = _read_json_object(args.request, label="execution request")
    result = LatticeClient.from_environment().submit(ExecutionSubmissionV1.model_validate(payload), wait=args.wait, timeout=args.timeout)
    _emit(result.model_dump(mode="json"), as_json=True)
    return 0 if result.state.value not in {"failed", "interrupted"} else 1


def command_execution_result(args: argparse.Namespace) -> int:
    result = LatticeClient.from_environment().result(args.external_project_key, args.operation_key)
    _emit(result.model_dump(mode="json"), as_json=True)
    return 0 if result.state.value not in {"failed", "interrupted"} else 1


def command_maintenance(args: argparse.Namespace) -> int:
    client = LatticeClient.from_environment()
    if args.request is None:
        result = client.maintenance_status()
    else:
        with Path(args.request).open(encoding="utf-8") as source:
            result = client.maintenance_transition(json.load(source))
    _emit(result, as_json=True)
    return 0


def command_withdraw_operation(args: argparse.Namespace) -> int:
    request = ExternalOperationWithdrawalRequestV1(external_project_key=args.external_project_key,
        operation_key=args.operation_key, expected_request_sha256=args.expected_request_sha256, reason=args.reason)
    result = LatticeClient.from_environment().withdraw_external_operation(request)
    _emit(result.model_dump(mode="json"), as_json=True)
    return 0


def command_cancel_attempt(args: argparse.Namespace) -> int:
    _emit(LatticeClient.from_environment().cancel_attempt(args.attempt_id), as_json=True)
    return 0


def command_artifact(args: argparse.Namespace) -> int:
    _emit(LatticeClient.from_environment().artifact(args.artifact_id), as_json=True)
    return 0


def command_blob(args: argparse.Namespace) -> int:
    content = LatticeClient.from_environment().blob(args.content_sha256)
    sys.stdout.buffer.write(content)
    sys.stdout.buffer.flush()
    return 0


def command_routes(args: argparse.Namespace) -> int:
    if args.local_codex_allowance:
        from .execution.providers.codex import read_subscription_allowance

        _emit(read_subscription_allowance(), as_json=True)
    else:
        _emit(LatticeClient.from_environment().routes(probe=args.probe), as_json=True)
    return 0


def command_workflow_project_create(args: argparse.Namespace) -> int:
    payload = _read_json_object(args.request, label="workflow-project request")
    _emit(LatticeClient.from_environment().create_workflow_project(args.pack_id, payload), as_json=True)
    return 0


def command_workflow_project(args: argparse.Namespace) -> int:
    _emit(LatticeClient.from_environment().workflow_project(args.project_id), as_json=True)
    return 0


def command_workflow_refresh(args: argparse.Namespace) -> int:
    _emit(LatticeClient.from_environment().refresh_workflow_project(args.pack_id, args.project_id), as_json=True)
    return 0


def command_workflow_adapter_evidence(args: argparse.Namespace) -> int:
    payload = _read_json_object(args.request, label="workflow-adapter evidence request")
    _emit(LatticeClient.from_environment().create_workflow_adapter_evidence(args.pack_id, args.project_id, payload), as_json=True)
    return 0


def command_workflow_transition(args: argparse.Namespace) -> int:
    payload = _read_json_object(args.request, label="workflow-transition request")
    _emit(LatticeClient.from_environment().transition_workflow(args.pack_id, payload), as_json=True)
    return 0


def command_batch_preview(args: argparse.Namespace) -> int:
    payload = _read_json_object(args.request, label="invocation-batch preview request")
    _emit(LatticeClient.from_environment().preview_invocation_batch(InvocationBatchPreviewV1.model_validate(payload)), as_json=True)
    return 0


def command_batch_create(args: argparse.Namespace) -> int:
    payload = _read_json_object(args.request, label="invocation-batch creation request")
    _emit(LatticeClient.from_environment().create_invocation_batch(InvocationBatchCreateV1.model_validate(payload)), as_json=True)
    return 0


def command_invocation(args: argparse.Namespace) -> int:
    _emit(LatticeClient.from_environment().invocation(args.invocation_id), as_json=True)
    return 0


def command_execute_invocation(args: argparse.Namespace) -> int:
    _emit(
        LatticeClient.from_environment().execute_invocation(args.invocation_id, args.idempotency_key),
        as_json=True,
    )
    return 0


def command_route_amendment(args: argparse.Namespace) -> int:
    client = LatticeClient.from_environment()
    if args.request:
        if args.decision is not None or args.note is not None:
            raise ValueError("requesting a switch cannot also approve it")
        payload = strict_json_loads(Path(args.request).expanduser().read_bytes())
        value = client.request_route_amendment(args.session_id, payload)
    elif args.amendment_id:
        if args.decision is None or args.note is None:
            raise ValueError("a route decision requires --decision and --note")
        value = client.decide_route_amendment(args.session_id, args.amendment_id, decision=args.decision, note=args.note)
    else:
        if args.decision is not None or args.note is not None:
            raise ValueError("a route decision requires --amendment-id")
        value = client.route_amendments(args.session_id)
    _emit(value, as_json=True)
    return 0


def command_import_history(args: argparse.Namespace) -> int:
    payload = _read_json_object(args.request, label="historical execution request")
    result = LatticeClient.from_environment().import_history(HistoricalExecutionImportV1.model_validate(payload))
    _emit(result.model_dump(mode="json"), as_json=True)
    return 0


def command_doctor(args: argparse.Namespace) -> int:
    config = LatticeConfig.from_environment()
    service_box: dict[str, OutportService] = {}

    def outport_check() -> dict[str, Any]:
        service = _service(config)
        if service is None:
            raise RuntimeError("doctor requires an AXISVI Outport identity")
        service_box["value"] = service
        return service.__dict__

    def health_check() -> dict[str, Any]:
        service = service_box.get("value") or _service(config)
        if service is None:
            raise RuntimeError("no Outport service identity")
        health = _health(service)
        if health.get("port") != service.port:
            raise RuntimeError(f"running Lattice reports :{health.get('port')} but Outport owns :{service.port}")
        if Path(str(health.get("data_root", ""))).resolve() != config.data_root.resolve():
            raise RuntimeError("running Lattice uses a different canonical data root")
        if health.get("startup_recovery_failures"):
            raise RuntimeError(f"Lattice startup left batch members undispatched: {health['startup_recovery_failures']}")
        if health.get("conversation_ready") is False or health.get("durable_run_ready") is False:
            raise RuntimeError(f"Lattice core service is not ready: {health}")
        selected_runtime = _runtime_status()
        if health.get("runtime_id") != selected_runtime["runtime_id"]:
            raise RuntimeError(f"running Lattice uses runtime {health.get('runtime_id')!r} but the selected runtime is {selected_runtime['runtime_id']!r}")
        if health.get("version") != selected_runtime["version"]:
            raise RuntimeError(f"running Lattice reports version {health.get('version')!r} but the selected runtime contains {selected_runtime['version']!r}")
        for field in ("runtime_artifact_id", "runtime_tree_digest", "provider_attestation_digest"):
            if field in selected_runtime and health.get(field) != selected_runtime[field]:
                raise RuntimeError(f"running Lattice {field} disagrees with the selected runtime")
        return health

    checks = [
        _check("outport", outport_check),
        _check("launchd", _launchd_status),
        _check("service", health_check),
        _check("database-blobs-and-journals", lambda: _database_status(config)),
        _check("runtime", _runtime_status),
        _check("provider-adapters", lambda: _adapter_status(service_box.get("value") or _service(config), ensure_cli_token(config.operator_token))),
        _check("backup-and-recovery", lambda: _backup_status(config)),
        _check("closure", lambda: _closure_status(config)),
    ]
    result = {"status": "pass" if all(item["state"] == "pass" for item in checks) else "fail", "checks": checks}
    receipt = getattr(args, "receipt", None)
    if receipt is not None:
        runtime_check = next(item for item in checks if item["name"] == "runtime")
        database_check = next(item for item in checks if item["name"] == "database-blobs-and-journals")
        if runtime_check["state"] != "pass" or database_check["state"] != "pass":
            raise RuntimeError("doctor receipt requires passing runtime and data checks")
        _write_doctor_receipt(Path(receipt).expanduser(), result=result, runtime=runtime_check["detail"], database=database_check["detail"])
    _emit(result, as_json=args.json)
    return 0 if result["status"] == "pass" else 1


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(prog="lattice", description="Operate the local Lattice conversational harness")
    root.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    subparsers = root.add_subparsers(dest="command", required=True)
    from .conversation_cli import add_parser
    add_parser(subparsers)
    from .cumulative_work_cli import add_parser as add_work_parser
    add_work_parser(subparsers)
    from .inquiry_cli import register as add_inquiry_parser
    add_inquiry_parser(subparsers)

    serve = subparsers.add_parser("serve", help="run the single-origin Lattice service")
    serve.add_argument("--port", type=int)
    serve.add_argument("--log-level", default="info", choices=("critical", "error", "warning", "info", "debug", "trace"))
    serve.add_argument("--log-directory", type=Path, help="exclusive daemon diagnostics directory; omit for console logging")
    serve.set_defaults(handler=command_serve)

    open_command = subparsers.add_parser("open", help="open Lattice through its Outport identity")
    open_command.add_argument("--port", type=int)
    open_command.set_defaults(handler=command_open)

    status = subparsers.add_parser("status", help="show Outport identity and live health")
    status.add_argument("--port", type=int)
    status.add_argument("--json", action="store_true")
    status.set_defaults(handler=command_status)

    doctor = subparsers.add_parser("doctor", help="verify service, state, runtime, providers, and recovery")
    doctor.add_argument("--json", action="store_true")
    doctor.add_argument("--receipt", help="write an immutable LatticeDoctorReceipt/1.0 after a passing run")
    doctor.set_defaults(handler=command_doctor)

    backup = subparsers.add_parser("backup", help="create and verify a consistent Lattice snapshot")
    backup.add_argument("--to", help="backup directory; defaults to the canonical data root")
    backup.add_argument("--reason", help="capture metadata; resource settings remain installed")
    backup.add_argument("--resume", help="reuse an exact unpublished capture; matching retained captures otherwise resume automatically")
    backup.add_argument("--json", action="store_true")
    backup.add_argument('--runtime', help='installed runtime containing scheduled-backup.json')
    backup.add_argument('--action', choices=('start', 'status', 'cancel'), default='start')
    backup.add_argument('--job', help='exact job for status/cancel')
    backup.add_argument('--resume-job', help='resume exact retained worker job')
    backup.set_defaults(handler=command_backup)

    legacy = subparsers.add_parser('backup-legacy', help='guarded offline maintenance capture')
    legacy.add_argument('--to')
    legacy.add_argument('--reason', default='operator-maintenance')
    legacy.add_argument('--resume', help='exact unpublished legacy capture PATH')
    legacy.add_argument('--json', action='store_true')
    legacy.set_defaults(handler=command_backup_legacy)

    restore = subparsers.add_parser("restore", help="restore a verified snapshot into a new directory")
    restore.add_argument("snapshot", nargs="?", help="snapshot directory or restic:ROOT_ID; defaults to the newest verified recovery boundary")
    restore.add_argument("--to", required=True, help="new, nonexistent destination directory")
    restore.add_argument("--runtime", help="installed runtime supplying recovery settings")
    restore.add_argument("--operator-config", help="explicit operator configuration supplying recovery verifier limits")
    restore.add_argument("--repository", help="native repository path; supply with recovery kit/control")
    restore.add_argument("--recovery-kit", help="separately retained native recovery kit")
    restore.add_argument("--recovery-control", help="rebuildable native control directory; may be fresh")
    restore.add_argument("--raw-to", help="retained raw materialization destination; retry the same command to resume")
    restore.add_argument("--json", action="store_true")
    restore.set_defaults(handler=command_restore)

    invoke = subparsers.add_parser("invoke", help="submit one execution as a one-node Lattice graph")
    invoke.add_argument("--request", required=True, help="ExecutionSubmission/1.0 JSON file")
    invoke.add_argument("--wait", action="store_true", help="follow the Lattice event stream until terminal")
    invoke.add_argument("--timeout", type=float, default=1800.0)
    invoke.set_defaults(handler=command_invoke)

    result = subparsers.add_parser("result", help="read one external execution result")
    result.add_argument("--external-project-key", required=True)
    result.add_argument("--operation-key", required=True)
    result.set_defaults(handler=command_execution_result)

    maintenance = subparsers.add_parser("maintenance", help="inspect a durable hold or submit an exact identity/revision-bound transition")
    maintenance.add_argument("--request", help="MaintenanceTransition/1.0 JSON file; omit to inspect status")
    maintenance.set_defaults(handler=command_maintenance)

    withdraw = subparsers.add_parser("withdraw-operation", help="close a never-admitted external operation and fence its execution identity")
    withdraw.add_argument("--external-project-key", required=True)
    withdraw.add_argument("--operation-key", required=True)
    withdraw.add_argument("--expected-request-sha256", required=True)
    withdraw.add_argument("--reason", required=True)
    withdraw.set_defaults(handler=command_withdraw_operation)

    cancel_attempt = subparsers.add_parser("cancel-attempt", help="request cancellation of one provider attempt")
    cancel_attempt.add_argument("attempt_id")
    cancel_attempt.set_defaults(handler=command_cancel_attempt)

    artifact = subparsers.add_parser("artifact", help="read one content-addressed execution artifact")
    artifact.add_argument("artifact_id")
    artifact.set_defaults(handler=command_artifact)

    blob = subparsers.add_parser("blob", help="write exact content-addressed bytes to stdout")
    blob.add_argument("content_sha256")
    blob.set_defaults(handler=command_blob)

    routes = subparsers.add_parser("routes", help="read Lattice provider profiles and qualification state")
    route_action = routes.add_mutually_exclusive_group()
    route_action.add_argument("--probe", action="store_true", help="run the bounded official-CLI capability probes")
    route_action.add_argument("--local-codex-allowance", action="store_true",
                              help="read included usage for the Codex account on this machine")
    routes.set_defaults(handler=command_routes)

    workflow_create = subparsers.add_parser("workflow-project-create", help="create one pack-bound workflow project")
    workflow_create.add_argument("pack_id")
    workflow_create.add_argument("--request", required=True, help="workflow-project request JSON file")
    workflow_create.set_defaults(handler=command_workflow_project_create)

    workflow_project = subparsers.add_parser("workflow-project", help="read one workflow project and its role sessions")
    workflow_project.add_argument("project_id")
    workflow_project.set_defaults(handler=command_workflow_project)

    workflow_refresh = subparsers.add_parser("workflow-refresh", help="refresh one workflow project's authoritative blackboard")
    workflow_refresh.add_argument("pack_id")
    workflow_refresh.add_argument("project_id")
    workflow_refresh.set_defaults(handler=command_workflow_refresh)

    workflow_evidence = subparsers.add_parser("workflow-adapter-evidence", help="derive and admit evidence through a registered workflow adapter")
    workflow_evidence.add_argument("pack_id")
    workflow_evidence.add_argument("project_id")
    workflow_evidence.add_argument("--request", required=True, help="workflow-adapter evidence request JSON file")
    workflow_evidence.set_defaults(handler=command_workflow_adapter_evidence)

    workflow_transition = subparsers.add_parser("workflow-transition", help="advance one pack-bound workflow transition")
    workflow_transition.add_argument("pack_id")
    workflow_transition.add_argument("--request", required=True, help="workflow-transition request JSON file")
    workflow_transition.set_defaults(handler=command_workflow_transition)

    batch_preview = subparsers.add_parser("batch-preview", help="preview an idempotent invocation batch")
    batch_preview.add_argument("--request", required=True, help="InvocationBatchPreviewV1 JSON file")
    batch_preview.set_defaults(handler=command_batch_preview)

    batch_create = subparsers.add_parser("batch-create", help="create and dispatch an approved invocation batch")
    batch_create.add_argument("--request", required=True, help="InvocationBatchCreateV1 JSON file")
    batch_create.set_defaults(handler=command_batch_create)

    invocation = subparsers.add_parser("invocation", help="read one invocation and its terminal artifacts")
    invocation.add_argument("invocation_id")
    invocation.set_defaults(handler=command_invocation)

    execute_invocation = subparsers.add_parser("execute-invocation", help="execute or append an attempt to an existing invocation")
    execute_invocation.add_argument("invocation_id")
    execute_invocation.add_argument("--idempotency-key", required=True)
    execute_invocation.set_defaults(handler=command_execute_invocation)

    amendment = subparsers.add_parser("route-amendment", help="inspect, request, or explicitly decide a paused runner switch")
    amendment.add_argument("session_id")
    action = amendment.add_mutually_exclusive_group()
    action.add_argument("--request", help="RouteAmendmentRequest JSON file; records a pause, never an approval")
    action.add_argument("--amendment-id")
    amendment.add_argument("--decision", choices=("approve", "resume-current"))
    amendment.add_argument("--note", help="operator decision and evidence review")
    amendment.set_defaults(handler=command_route_amendment)

    import_history = subparsers.add_parser("import-history", help="register an immutable census of historical execution files")
    import_history.add_argument("--request", required=True, help="HistoricalExecutionImport/1.0 JSON file")
    import_history.set_defaults(handler=command_import_history)
    return root


def main(argv: list[str] | None = None, *, archive_operation=None) -> None:
    args = parser().parse_args(argv)
    try:
        if args.handler is command_restore and archive_operation is not None:
            status = command_restore(args, archive_operation=archive_operation)
        else:
            status = args.handler(args)
    except (FileNotFoundError, FileExistsError, OSError, RuntimeError, ValueError) as error:
        print(f"lattice: {error}", file=sys.stderr)
        status = 1
    raise SystemExit(status)


if __name__ == "__main__":
    main()
