"""Handoff discovery contracts, independent of provider execution and core health."""

import json
from pathlib import Path
import plistlib
import subprocess

import pytest

from ops import provider_availability as availability


def executable(directory: Path, name: str = "codex") -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    binary = directory / name
    binary.write_text("This fixture is deliberately not an executable program.\n")
    binary.chmod(0o700)
    return binary


def plist(tmp_path: Path, service_path: str) -> Path:
    path = tmp_path / "service.plist"
    path.write_bytes(plistlib.dumps(dict(EnvironmentVariables=dict(PATH=service_path, PRIVATE_CANARY="not-for-report"))))
    return path


@pytest.mark.regression
def test_ambient_codex_cannot_satisfy_omitted_service_path(tmp_path, monkeypatch):
    ambient = executable(tmp_path / "operator-only")
    service = tmp_path / "service-only"
    service.mkdir()
    monkeypatch.setenv("PATH", str(ambient.parent))
    path = plist(tmp_path, str(service))
    report = availability.observe_service_plist(path, required_providers=["openai"])
    assert report["state"] == "unavailable"
    assert report["observations"] == [dict(provider_code="openai", official_cli="codex", binary=None,
                                             resolved_binary=None, state="unavailable")]
    assert report["service_path"] == str(service)
    assert report["counts"] == dict(required=1, examined=1, available=0, unavailable=1, inspection_error=0)
    assert "PRIVATE_CANARY" not in json.dumps(report)
    assert "not-for-report" not in json.dumps(report)
    with pytest.raises(RuntimeError, match="availability refused: unavailable"):
        availability.require_available(report)


@pytest.mark.contract
def test_available_required_route_uses_stable_symlink_without_execution(tmp_path, monkeypatch):
    target = executable(tmp_path / "provider-install")
    directory = tmp_path / "service-bin"
    directory.mkdir()
    stable = directory / "codex"
    stable.symlink_to(target)
    def forbidden(*args, **kwargs):
        pytest.fail("provider process launched during discovery")
    monkeypatch.setattr(subprocess, "Popen", forbidden)
    report = availability.observe_service_plist(plist(tmp_path, str(directory)), required_providers=["openai"])
    availability.require_available(report)
    assert report["state"] == "available"
    assert report["observations"][0]["binary"] == str(stable)
    assert report["observations"][0]["resolved_binary"] == str(target)
    assert report["provider_execution_qualified"] is False


@pytest.mark.contract
def test_absent_optional_routes_are_not_inspected_or_required(tmp_path, monkeypatch):
    binary = executable(tmp_path / "bin")
    original = availability.shutil.which
    calls = []
    def selected_only(command, *, path):
        calls.append(command)
        assert command == "codex", "optional CLI inspected"
        return original(command, path=path)
    monkeypatch.setattr(availability.shutil, "which", selected_only)
    report = availability.observe_required_providers(service_path=str(binary.parent), required_providers=["openai"])
    assert report["state"] == "available"
    assert calls == ["codex"]
    assert "google" in report["optional_providers_not_inspected"]
    assert report["counts"]["examined"] == 1


@pytest.mark.contract
def test_unrelated_inspection_failure_is_not_missing_or_available(tmp_path, monkeypatch):
    def denied(*args, **kwargs):
        raise PermissionError("planted discovery failure")
    monkeypatch.setattr(availability.shutil, "which", denied)
    report = availability.observe_required_providers(service_path=str(tmp_path), required_providers=["openai"])
    assert report["state"] == "inspection_error"
    assert report["counts"]["unavailable"] == 0
    assert report["observations"][0]["error_type"] == "PermissionError"
    with pytest.raises(RuntimeError, match="inspection_error"):
        availability.require_available(report)


@pytest.mark.contract
def test_cli_retains_refusal_and_success_before_exit(tmp_path, capsys):
    binary = executable(tmp_path / "bin")
    path = plist(tmp_path, str(binary.parent))
    assert availability.main(["--service-plist", str(path), "--require-provider", "openai"]) == 0
    assert json.loads(capsys.readouterr().out)["state"] == "available"
    absent = tmp_path / "absent"
    absent.mkdir()
    path.write_bytes(plistlib.dumps(dict(EnvironmentVariables=dict(PATH=str(absent)))))
    assert availability.main(["--service-plist", str(path), "--require-provider", "openai"]) == 1
    report = json.loads(capsys.readouterr().out)
    assert report["state"] == "unavailable"
    assert report["generated_object"]["sources"][0]["ref"] == str(path)


@pytest.mark.contract
def test_cli_keeps_invalid_plist_as_input_failure(tmp_path, capsys):
    path = tmp_path / "bad.plist"
    path.write_text("invalid plist")
    assert availability.main(["--service-plist", str(path), "--require-provider", "openai"]) == 1
    report = json.loads(capsys.readouterr().out)
    assert report["state"] == "inspection_error"
    assert "observations" not in report


@pytest.mark.contract
def test_ambiguous_path_and_undeclared_or_unknown_routes_refuse(tmp_path):
    for path in ("", ":/bin", "/bin:", "relative", None):
        with pytest.raises(ValueError, match="explicit absolute directories"):
            availability.observe_required_providers(service_path=path, required_providers=["openai"])
    with pytest.raises(ValueError, match="at least one"):
        availability.observe_required_providers(service_path=str(tmp_path), required_providers=[])
    with pytest.raises(ValueError, match="unknown required"):
        availability.observe_required_providers(service_path=str(tmp_path), required_providers=["not-a-provider"])
