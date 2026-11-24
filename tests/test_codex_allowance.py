from datetime import datetime, timezone
import json
import sys
from types import SimpleNamespace

import pytest

from lattice import cli


APP_SERVER = r'''
import json
import os
from pathlib import Path
import sys

root = Path(__file__).parent
mode = (root / "mode").read_text()
assert sys.argv[1:] == ["app-server", "--listen", "stdio://", "-c", "analytics.enabled=false"]
for key in ("OPENAI_API_KEY", "OPENAI_BASE_URL", "CLAUDE_CODE_OAUTH_TOKEN"):
    assert key not in os.environ

def read():
    message = json.loads(sys.stdin.readline())
    with (root / "methods").open("a") as handle:
        handle.write(message["method"] + "\n")
    return message

def send(value):
    print(json.dumps(value), flush=True)

initialize = read()
assert initialize["id"] == 1 and initialize["method"] == "initialize"
send({"id": 1, "result": {"userAgent": "fixture"}})
assert read() == {"method": "initialized"}
assert read() == {"id": 2, "method": "account/read", "params": {"refreshToken": False}}
account = {"type": "apiKey" if mode == "api-key" else "chatgpt", "email": "private@example.invalid"}
send({"id": 2, "result": {"account": account, "userId": "private-user"}})
if mode == "api-key":
    if sys.stdin.readline():
        (root / "unexpected-query").touch()
    sys.exit(0)

assert read() == {"id": 3, "method": "account/rateLimits/read"}
meter = {
    "limitId": "codex",
    "primary": {"usedPercent": 0 if mode == "unknown" else 100, "windowDurationMins": 10080, "resetsAt": 1796083088},
    "secondary": {"usedPercent": 10, "windowDurationMins": 300, "resetsAt": 1795486030},
    "credits": {"hasCredits": True, "balance": "private-balance", "unlimited": False},
}
result = {"rateLimits": meter, "accountId": "private-account"}
if mode == "blocked":
    result["ordinaryUsageAllowed"] = False
    result["rateLimitsByLimitId"] = {"codex": meter}
    result["rateLimits"] = {"limitId": "other", "primary": {"usedPercent": 13}}
elif mode == "available":
    result["ordinaryUsageAllowed"] = True
if mode == "account-change":
    send({"method": "account/updated", "params": {"authMode": "apikey"}})
send({"id": 2 if mode == "wrong-response" else 3, "result": result})
assert not sys.stdin.readline()
sys.exit(7 if mode == "late-error" else 0)
'''


@pytest.fixture
def native_cli(tmp_path, monkeypatch):
    binary = tmp_path / "codex"
    binary.write_text(f"#!{sys.executable}\n" + APP_SERVER)
    binary.chmod(0o700)
    monkeypatch.setenv("PATH", str(tmp_path))
    monkeypatch.setenv("OPENAI_API_KEY", "fixture-api-secret")
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "fixture-unrelated-secret")
    monkeypatch.setenv("OPENAI_BASE_URL", "https://unexpected.example.invalid")

    def launch(mode):
        (tmp_path / "mode").write_text(mode)
        with pytest.raises(SystemExit) as ended:
            cli.main(["routes", "--local-codex-allowance"])
        return ended.value.code

    return launch, tmp_path


@pytest.mark.parametrize("mode,ordinary", [("blocked", False), ("available", True), ("unknown", None)])
def test_native_command_reports_included_usage_and_keeps_credits_separate(native_cli, capsys, mode, ordinary):
    launch, root = native_cli
    assert launch(mode) == 0
    output = capsys.readouterr()
    assert output.err == "" and "private-" not in output.out and "private@example" not in output.out
    result = json.loads(output.out)
    assert result["source"] == "codex-app-server:account/rateLimits/read"
    assert datetime.fromisoformat(result["observed_at"]).tzinfo == timezone.utc
    assert result["ordinary_usage_allowed"] is ordinary
    assert result["provider_credits_available"] is True
    assert result["primary_window"] == {
        "used_percent": 0 if mode == "unknown" else 100,
        "duration_minutes": 10080, "resets_at_epoch": 1796083088,
    }
    assert result["secondary_window"]["used_percent"] == 10
    assert (root / "methods").read_text().splitlines() == [
        "initialize", "initialized", "account/read", "account/rateLimits/read",
    ]


@pytest.mark.parametrize("mode,diagnostic", [
    ("api-key", "not signed in to ChatGPT"),
    ("wrong-response", "unexpected app-server response"),
    ("late-error", "without a complete observation"),
    ("account-change", "account changed during the allowance check"),
])
def test_native_command_refuses_unbound_allowance(native_cli, capsys, mode, diagnostic):
    launch, root = native_cli
    assert launch(mode) == 1
    if mode == "api-key":
        assert not (root / "unexpected-query").exists()
        assert (root / "methods").read_text().splitlines() == ["initialize", "initialized", "account/read"]
    output = capsys.readouterr()
    assert output.out == "" and diagnostic in output.err and "private" not in output.err


@pytest.mark.parametrize("probe", [False, True])
def test_existing_routes_use_configured_service_without_local_account_read(capsys, monkeypatch, probe):
    def routes(*, probe):
        return [{"probe": probe}]

    def local_read_forbidden():
        pytest.fail("existing routes command consulted the local provider")

    monkeypatch.setattr(cli.LatticeClient, "from_environment", lambda: SimpleNamespace(routes=routes))
    monkeypatch.setattr("lattice.execution.providers.codex.read_subscription_allowance", local_read_forbidden)
    with pytest.raises(SystemExit) as ended:
        cli.main(["routes", *(["--probe"] if probe else [])])
    assert ended.value.code == 0
    assert json.loads(capsys.readouterr().out) == [{"probe": probe}]
