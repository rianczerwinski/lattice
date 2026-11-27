"""Contract checks for the thin authenticated Lattice client."""

from __future__ import annotations

import importlib
from io import BytesIO
import json
import os
from pathlib import Path
import stat
import sys
import tomllib
from urllib.error import HTTPError

import pytest

from lattice.client import LatticeClient, LatticeClientError
from lattice.contracts import ContextAssemblyV1, ContextSelection, DirectActorBinding, InvocationBatchCreateV1, InvocationBatchPreviewV1, InvocationSpecV1, ProjectCreate, ProviderRoute
from lattice.outport import OutportService


def declared_cli():
    manifest = Path(__file__).resolve().parents[1] / 'pyproject.toml'
    module, name = tomllib.loads(manifest.read_text())['project']['scripts']['lattice'].split(':')
    return getattr(importlib.import_module(module), name)


@pytest.fixture
def client_credential_path(tmp_path, monkeypatch):
    workspace = tmp_path / 'workspace'
    (workspace / 'axis').mkdir(parents=True)
    (workspace / 'sui').mkdir()
    monkeypatch.setenv('AXISVI_ROOT', str(workspace))
    state = tmp_path / 'private-state'
    monkeypatch.setenv('LATTICE_DATA_DIR', str(state))

    def outport(root):
        assert root == workspace
        return OutportService('fixture', 'test', 'lattice', 9181, 'local.test', 'http://local.test', True)

    monkeypatch.setattr('lattice.client.resolve_lattice_service', outport)
    return state / 'operator-token'


@pytest.mark.parametrize('parent_exists', [False, True])
def test_nonprovisioning_client_leaves_missing_credential_absent(client_credential_path, parent_exists):
    path = client_credential_path
    if parent_exists:
        path.parent.mkdir()
    with pytest.raises(FileNotFoundError):
        LatticeClient.from_environment(provision_token=False)
    assert path.parent.is_dir() == parent_exists
    assert not path.exists()


def test_client_can_read_an_existing_credential_without_reprovisioning(client_credential_path):
    path = client_credential_path
    # The existing default remains able to bootstrap a new local installation.
    bootstrapped = LatticeClient.from_environment()
    before = path.stat()
    original = path.read_bytes()
    assert stat.S_IMODE(before.st_mode) == 0o600
    client = LatticeClient.from_environment(provision_token=False)
    assert client == bootstrapped
    assert (client.base_url, client.host_header) == ('http://127.0.0.1:9181', '127.0.0.1:9181')
    after = path.stat()
    assert (after.st_ino, after.st_mtime_ns, path.read_bytes()) == (before.st_ino, before.st_mtime_ns, original)


@pytest.mark.parametrize('fault,exception,diagnostic', [
    ('mode', PermissionError, 'mode 0600'),
    ('symlink', PermissionError, 'non-symlink'),
    ('fifo', PermissionError, 'regular file'),
    ('too-short', ValueError, 'malformed'),
    ('invalid-utf8', ValueError, 'malformed'),
    ('too-large', ValueError, 'malformed'),
])
def test_nonprovisioning_client_rejects_unsafe_credentials(client_credential_path, fault, exception, diagnostic):
    path = client_credential_path
    path.parent.mkdir()
    if fault == 'symlink':
        original = path.with_name('different-token')
        original.write_text('x' * 48, encoding='utf-8')
        original.chmod(0o600)
        path.symlink_to(original)
    elif fault == 'fifo':
        os.mkfifo(path, 0o600)
    else:
        contents = {'too-short': b'short', 'invalid-utf8': b'\xff' * 48, 'too-large': b'x' * 4097}
        path.write_bytes(contents.get(fault, b'x' * 48))
        path.chmod(0o644 if fault == 'mode' else 0o600)
    before = path.lstat()
    with pytest.raises(exception, match=diagnostic):
        LatticeClient.from_environment(provision_token=False)
    after = path.lstat()
    assert (after.st_ino, after.st_mode, after.st_mtime_ns) == (before.st_ino, before.st_mode, before.st_mtime_ns)


@pytest.mark.parametrize('http_status,state,detail,exit_code', [
    (200, 'succeeded', None, 0),
    (200, 'failed', None, 1),
    (200, 'interrupted', None, 1),
    (404, None, 'not found: fixture.consumer:one-call', 1),
    (409, None, 'external execution was reserved but has no sealed invocation', 1),
])
def test_declared_result_cli_preserves_native_transport_and_avoids_full_cli(
        client_credential_path, monkeypatch, capsys, http_status, state, detail, exit_code):
    existing = LatticeClient.from_environment()
    monkeypatch.setitem(sys.modules, 'lattice.cli', None)
    args = ['result', '--operation-key', 'one-call', '--external-project-key', 'fixture.consumer']
    calls = []

    def urlopen(request, *, timeout):
        assert request.get_method() == 'GET'
        assert request.full_url == 'http://127.0.0.1:9181/api/v1/executions?external_project_key=fixture.consumer&operation_key=one-call'
        assert request.get_header('Authorization') == 'Bearer ' + existing.operator_token
        assert request.get_header('Host') == '127.0.0.1:9181'
        calls.append(request.full_url)
        if detail is not None:
            raise HTTPError(request.full_url, http_status, 'fixture', {}, BytesIO(json.dumps({'detail': detail}).encode()))
        payload = {'external_project_key': 'fixture.consumer', 'operation_key': 'one-call',
                   'project_id': 'project_fixture', 'invocation_id': 'invocation_fixture', 'state': state,
                   'manifest_sha256': 'a' * 64, 'provider_attestation': {}}
        return BytesIO(json.dumps(payload).encode())

    monkeypatch.setattr('lattice.client.urllib.request.urlopen', urlopen)
    with pytest.raises(SystemExit) as exited:
        declared_cli()(args)
    assert exited.value.code == exit_code and len(calls) == 1
    output = capsys.readouterr()
    if detail is None:
        assert not output.err
        payload = json.loads(output.out)
        assert (payload['contract_version'], payload['operation_key'], payload['state']) == ('ExecutionResult/1.0', 'one-call', state)
    else:
        assert output.out == ''
        assert output.err == f'lattice: Lattice returned HTTP {http_status}: {json.dumps({"detail": detail})}\n'


def test_declared_result_cli_does_not_create_a_credential(client_credential_path, monkeypatch, capsys):
    def unexpected_request(*args, **kwargs):
        pytest.fail('a missing token must prevent an HTTP request')

    monkeypatch.setattr('lattice.client.urllib.request.urlopen', unexpected_request)
    with pytest.raises(SystemExit) as exited:
        declared_cli()(['result', '--external-project-key', 'fixture.consumer', '--operation-key', 'one-call'])
    assert exited.value.code == 1
    assert not client_credential_path.parent.exists()
    assert capsys.readouterr().err.startswith('lattice: [Errno 2]')


@pytest.mark.parametrize('args', [['result'], ['result', '--help'], ['result', '--external-project-key', 'one'], ['--version']])
def test_declared_cli_keeps_existing_usage_and_parse_failures(args, capsys):
    from lattice.cli import main as full_cli

    with pytest.raises(SystemExit) as previous:
        full_cli(args)
    expected = capsys.readouterr()
    with pytest.raises(SystemExit) as current:
        declared_cli()(args)
    assert current.value.code == previous.value.code
    assert capsys.readouterr() == expected


def _batch_preview() -> InvocationBatchPreviewV1:
    return InvocationBatchPreviewV1(
        batch_id="batch_0123456789abcdef0123456789abcdef",
        specifications=[
            InvocationSpecV1(
                spec_id="voice-modality",
                assembly=ContextAssemblyV1(
                    project_id="project_0123456789abcdef0123456789abcdef",
                    actor_binding=DirectActorBinding(),
                    context_mode="explicit",
                    prompt="Write the contracted artifact.",
                    selections=[ContextSelection(block_id="virtual:current-prompt", plane="current_prompt", label="current campaign prompt")],
                ),
                route=ProviderRoute(provider="anthropic", harness="claude", model="claude-fable-5", effort="xhigh"),
            )
        ],
    )


def test_contract_cancel_attempt_uses_the_attempt_resource(monkeypatch) -> None:
    calls: list[tuple[str, str, dict]] = []

    def request(_self, method, path, payload=None, **_kwargs):
        calls.append((method, path, payload))
        return {"attempt_id": "attempt/a", "state": "cancelling"}

    monkeypatch.setattr(LatticeClient, "_request", request)
    client = LatticeClient("http://127.0.0.1:9010", "token", "127.0.0.1:9010")

    result = client.cancel_attempt("attempt/a")

    assert result == {"attempt_id": "attempt/a", "state": "cancelling"}
    assert calls == [("POST", "/api/v1/attempts/attempt%2Fa/cancel", {})]


def test_contract_route_decision_is_a_separate_exact_resource(monkeypatch) -> None:
    calls = []

    def request(_self, method, path, payload=None, **_kwargs):
        calls.append((method, path, payload))
        return {"state": "active"}

    monkeypatch.setattr(LatticeClient, "_request", request)
    client = LatticeClient("http://127.0.0.1:9010", "token", "127.0.0.1:9010")
    client.route_amendments("session/a")
    client.decide_route_amendment("session/a", "amendment/b", decision="approve", note="Explicit operator approval")
    assert calls == [
        ("GET", "/api/v1/role-sessions/session%2Fa/route-amendments", None),
        ("POST", "/api/v1/role-sessions/session%2Fa/route-amendments/amendment%2Fb/decision", {"decision": "approve", "note": "Explicit operator approval"}),
    ]


def test_contract_project_creation_validates_and_sends_only_manual_fields(monkeypatch) -> None:
    calls = []

    def request(_self, method, path, payload=None, **_kwargs):
        calls.append((method, path, payload))
        return {"project_id": "project_0123456789abcdef0123456789abcdef", "title": payload["title"]}

    monkeypatch.setattr(LatticeClient, "_request", request)
    client = LatticeClient("http://127.0.0.1:9010", "token", "127.0.0.1:9010")

    created = client.create_project(ProjectCreate(title="Philosophical corpus", purpose="Exact corpus campaign"))

    assert created["project_id"].startswith("project_")
    assert calls == [("POST", "/api/v1/projects", {"title": "Philosophical corpus", "purpose": "Exact corpus campaign"})]
    with pytest.raises(ValueError, match="does not accept a workflow pack"):
        client.create_project(ProjectCreate(title="Wrong boundary", workflow_pack="quaternary"))


def test_contract_workflow_client_uses_pack_bound_resources(monkeypatch) -> None:
    calls = []
    project_id = "project_0123456789abcdef0123456789abcdef"

    def request(_self, method, path, payload=None, **_kwargs):
        calls.append((method, path, payload))
        if path.endswith("/projects"):
            return {"project": {"project_id": project_id}}
        if path.endswith("/refresh"):
            return {"workflow": {"project_id": project_id, "revision": 1}, "blackboard": {"block_id": "block_fixture"}}
        if path.endswith("/adapter-evidence"):
            return {"block_id": "block_fixture", "issuer_kind": "workflow-adapter"}
        if path.endswith("/transitions"):
            return {"workflow": {"project_id": project_id, "revision": 2}}
        if path.startswith("/api/v1/workflow-projects/"):
            return {"project_id": project_id, "revision": 1}
        return {"project_id": project_id, "workflow": {"revision": 1}}

    monkeypatch.setattr(LatticeClient, "_request", request)
    client = LatticeClient("http://127.0.0.1:9010", "token", "127.0.0.1:9010")
    created = client.create_workflow_project("quaternary", {"title": "German", "selector": {"language": "de"}})
    workflow = client.workflow_project(project_id)
    refreshed = client.refresh_workflow_project("quaternary", project_id)
    evidence = client.create_workflow_adapter_evidence("quaternary", project_id, {"expected_revision": 1, "evidence_kind": "prevalidated-query-arm", "subject": {"arm_id": "arm_1"}})
    transition = client.transition_workflow("quaternary", {"project_id": project_id, "expected_revision": 1, "from_state": "coverage", "to_state": "query-frozen", "evidence_block_ids": [evidence["block_id"]]})

    assert created["project"]["project_id"] == project_id
    assert workflow["revision"] == 1
    assert refreshed["blackboard"]["block_id"] == "block_fixture"
    assert transition["workflow"]["revision"] == 2
    assert [call[:2] for call in calls] == [
        ("POST", "/api/v1/workflow-packs/quaternary/projects"),
        ("GET", f"/api/v1/workflow-projects/{project_id}"),
        ("POST", f"/api/v1/workflow-packs/quaternary/projects/{project_id}/refresh"),
        ("POST", f"/api/v1/workflow-packs/quaternary/projects/{project_id}/adapter-evidence"),
        ("POST", "/api/v1/workflow-packs/quaternary/transitions"),
    ]


def test_contract_workflow_cli_reads_the_role_session_view_and_exposes_refresh(monkeypatch, capsys) -> None:
    from lattice.cli import parser

    calls: list[tuple[str, ...]] = []

    class FakeClient:
        def workflow_project(self, project_id):
            calls.append(("workflow-project", project_id))
            return {"project_id": project_id, "workflow": {"revision": 3}, "roles": [], "sessions": []}

        def refresh_workflow_project(self, pack_id, project_id):
            calls.append(("workflow-refresh", pack_id, project_id))
            return {"workflow": {"revision": 3}, "blackboard": {"block_id": "block_current"}}

        def project(self, _project_id):
            raise AssertionError("workflow-project must not collapse to the generic project view")

    monkeypatch.setattr(LatticeClient, "from_environment", lambda: FakeClient())
    read_args = parser().parse_args(["workflow-project", "project_fixture"])
    refresh_args = parser().parse_args(["workflow-refresh", "quaternary", "project_fixture"])

    assert read_args.handler(read_args) == 0
    assert refresh_args.handler(refresh_args) == 0

    output = capsys.readouterr().out
    assert '"roles": []' in output
    assert '"block_id": "block_current"' in output
    assert calls == [
        ("workflow-project", "project_fixture"),
        ("workflow-refresh", "quaternary", "project_fixture"),
    ]


def test_contract_cli_executes_an_existing_invocation_with_an_explicit_idempotency_key(monkeypatch, capsys) -> None:
    from lattice.cli import parser

    calls: list[tuple[str, str]] = []

    class FakeClient:
        def execute_invocation(self, invocation_id, idempotency_key):
            calls.append((invocation_id, idempotency_key))
            return {"attempt_id": "attempt_retry", "state": "leased"}

    monkeypatch.setattr(LatticeClient, "from_environment", lambda: FakeClient())
    args = parser().parse_args(
        ["execute-invocation", "invocation_fixture", "--idempotency-key", "canon-retry:fixture:2"]
    )

    assert args.handler(args) == 0
    assert calls == [("invocation_fixture", "canon-retry:fixture:2")]
    assert '"attempt_id": "attempt_retry"' in capsys.readouterr().out


def test_contract_invocation_batch_methods_validate_payloads_and_resources(monkeypatch) -> None:
    calls = []
    preview_request = _batch_preview()
    preview_sha = "a" * 64

    def request(_self, method, path, payload=None, **_kwargs):
        calls.append((method, path, payload))
        if path.endswith("/preview"):
            return {"batch_id": preview_request.batch_id, "preview_sha256": preview_sha, "members": []}
        if method == "POST":
            return {"batch_id": preview_request.batch_id, "members": [{"spec_id": "voice-modality"}]}
        return {"batch_id": preview_request.batch_id, "members": []}

    monkeypatch.setattr(LatticeClient, "_request", request)
    client = LatticeClient("http://127.0.0.1:9010", "token", "127.0.0.1:9010")

    preview = client.preview_invocation_batch(preview_request)
    create_request = InvocationBatchCreateV1(
        **preview_request.model_dump(mode="json"),
        idempotency_key="campaign-batch-0001",
        expected_preview_sha256=preview["preview_sha256"],
        confirmed_reason_sha256s=[],
    )
    created = client.create_invocation_batch(create_request)
    inspected = client.invocation_batch(preview_request.batch_id)

    assert created["members"][0]["spec_id"] == "voice-modality"
    assert inspected["batch_id"] == preview_request.batch_id
    assert [call[:2] for call in calls] == [
        ("POST", "/api/v1/invocation-batches/preview"),
        ("POST", "/api/v1/invocation-batches"),
        ("GET", f"/api/v1/invocation-batches/{preview_request.batch_id}"),
    ]


def test_contract_invocation_batch_methods_reject_mismatched_responses(monkeypatch) -> None:
    monkeypatch.setattr(LatticeClient, "_request", lambda *_args, **_kwargs: {"batch_id": "batch_wrong", "members": []})
    client = LatticeClient("http://127.0.0.1:9010", "token", "127.0.0.1:9010")
    with pytest.raises(LatticeClientError, match="preview response is malformed"):
        client.preview_invocation_batch(_batch_preview())
    with pytest.raises(ValueError, match="cannot be empty"):
        client.invocation_batch("")
