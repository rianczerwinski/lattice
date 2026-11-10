"""Observe explicitly required provider entrypoints under the service's PATH.

This deployment assertion performs executable discovery only. Dispatch owns CLI
capability checks; service readiness remains independent of optional providers.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import plistlib
import shutil
import time
import uuid


def observe_required_providers(*, service_path: str, required_providers: list[str]) -> dict:
    from lattice.execution import DEFAULT_ADAPTERS

    # Relative/empty components depend on cwd, which this assertion does not
    # model. Refuse that input rather than silently using the operator's cwd.
    if not isinstance(service_path, str) or not service_path or any(
        not Path(part).is_absolute() for part in service_path.split(os.pathsep)
    ):
        raise ValueError("service PATH must contain only explicit absolute directories")
    if not required_providers:
        raise ValueError("declare at least one required provider")
    adapters = {adapter.provider_code: adapter for adapter in DEFAULT_ADAPTERS}
    required = list(dict.fromkeys(required_providers))
    unknown = [code for code in required if code not in adapters]
    if unknown:
        raise ValueError(f"unknown required providers: {unknown}")

    observations = []
    for code in required:
        adapter = adapters[code]
        item = dict(provider_code=code, official_cli=adapter.executable, binary=None, resolved_binary=None)
        try:
            binary = shutil.which(adapter.executable, path=service_path)
            item["binary"] = binary
            item["resolved_binary"] = str(Path(binary).resolve(strict=True)) if binary else None
            item["state"] = "available" if binary else "unavailable"
        except OSError as error:
            item.update(state="inspection_error", error_type=type(error).__name__, error=str(error))
        observations.append(item)

    counts = {state: sum(item["state"] == state for item in observations)
              for state in ("available", "unavailable", "inspection_error")}
    state = "inspection_error" if counts["inspection_error"] else (
        "unavailable" if counts["unavailable"] else "available"
    )
    return dict(
        contract_version="RequiredProviderAvailability/1.0",
        state=state, required_providers=required, service_path=service_path,
        observations=observations, counts=dict(required=len(required), examined=len(observations), **counts),
        optional_providers_not_inspected=sorted(set(adapters) - set(required)),
        qualification="executable-discovery-only", provider_execution_qualified=False,
    )


def observe_service_plist(path: Path, *, required_providers: list[str]) -> dict:
    """Bind a report to the exact plist bytes, without exposing other environment values."""
    raw = path.read_bytes()
    payload = plistlib.loads(raw)
    environment = payload.get("EnvironmentVariables", {})
    report = observe_required_providers(
        service_path=environment.get("PATH"), required_providers=required_providers,
    )
    from lattice.execution import adapters

    sources = [dict(ref=str(path.absolute()), revision=None, sha256=hashlib.sha256(raw).hexdigest())]
    for source in (Path(__file__).resolve(), Path(adapters.__file__).resolve()):
        sources.append(dict(ref=str(source), revision=None, sha256=hashlib.sha256(source.read_bytes()).hexdigest()))
    report["generated_object"] = dict(
        contract_version=1, role="snapshot", kind="lattice-provider-availability",
        schema=dict(name="lattice-provider-availability", version=1),
        artifact_id="artifact:" + str(uuid.uuid4()), generated_at=time.strftime("%Y%m%dT%H%M%S"),
        producer=dict(name="lattice-provider-availability", version="1.0.0"),
        subject=str(path.absolute()), sources=sources,
    )
    return report


def require_available(report: dict) -> None:
    """Call only after retaining the observation, including any refusal."""
    if report["state"] != "available":
        raise RuntimeError(f"required provider executable availability refused: {report['state']}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--service-plist", required=True, type=Path)
    parser.add_argument("--require-provider", required=True, action="append", dest="required_providers")
    args = parser.parse_args(argv)
    try:
        report = observe_service_plist(args.service_plist, required_providers=args.required_providers)
    except (OSError, ValueError, TypeError, AttributeError, plistlib.InvalidFileException) as error:
        # Input/inspection failure is never rewritten as a missing executable.
        report = dict(contract_version="RequiredProviderAvailability/1.0", state="inspection_error",
                      required_providers=args.required_providers, service_plist=str(args.service_plist.absolute()),
                      error_type=type(error).__name__, error=str(error), provider_execution_qualified=False)
    print(json.dumps(report, ensure_ascii=False, sort_keys=True), flush=True)
    return 0 if report["state"] == "available" else 1


if __name__ == "__main__":
    raise SystemExit(main())
