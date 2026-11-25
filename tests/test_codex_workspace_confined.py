"""An opt-in read boundary must not silently reinterpret existing routes."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3
from types import SimpleNamespace
import tomllib

import pytest
from fastapi.testclient import TestClient

from lattice.contracts import DraftCreate, ProviderRoute, execution_policy
from lattice.execution import adapters
from lattice.execution.providers import codex
from lattice.security import ensure_cli_token
from lattice.server import create_app


def route(**changes):
    value = dict(provider='openai', harness='codex', model='gpt-6.1-sol',
        execution_profile='workspace-confined', tools=['shell'], sandbox='workspace-write')
    value.update(changes)
    return ProviderRoute(**value)


def native_fixture(tmp_path, monkeypatch):
    binary = tmp_path / 'codex-native'
    binary.write_text('fixture native executable')
    monkeypatch.setattr(codex, 'sys', SimpleNamespace(platform='linux'))
    monkeypatch.setattr(codex.platform, 'machine', lambda: 'x86_64')
    return binary


def configuration(command):
    values = [command[i + 1] for i, word in enumerate(command[:-1]) if word == '--config']
    profile = next(value for value in values if value.startswith('permissions.lattice-workspace-confined='))
    return tomllib.loads(profile)['permissions']['lattice-workspace-confined']


def test_legacy_profile_pin_is_unchanged_and_confined_profile_is_separate():
    # Observed on the existing cloud route before this implementation.
    legacy = route(execution_profile='workspace-agent')
    assert legacy.provider_profile_id == 'provider-profile:7afde6f87c993ca74bd2cc84b94e9b8656e9e2e874d5e7466a8d1ab8dad1a377'
    confined = route()
    assert confined.provider_profile_id != legacy.provider_profile_id
    selected = adapters.route_adapter(confined.model_dump())
    assert selected.qualified_profiles == ('workspace-confined',)
    registered = adapters.admitted_provider_profiles()
    assert selected.profile_id in {
        profile.select_model(confined.model).profile_id
        for profile in registered
        if (profile.provider_code, profile.harness) == (confined.provider, confined.harness)
        and confined.model in (profile.supported_models or (profile.model_code,))
    }
    sibling = route(model='gpt-6.2-sol')
    assert sibling.provider_profile_id != selected.profile_id
    with pytest.raises(ValueError, match='profile identity disagrees'):
        route(model=sibling.model, provider_profile_id=selected.profile_id)


@pytest.mark.parametrize('changes', [dict(response_transport='native-text'),
    dict(provider='anthropic', harness='claude', model='opus')])
def test_unqualified_provider_or_transport_refuses(changes):
    with pytest.raises(ValueError):
        route(**changes)


def test_legacy_profile_pin_cannot_authorize_the_confined_variant():
    with pytest.raises(ValueError, match='profile identity disagrees'):
        route(provider_profile_id=route(execution_profile='workspace-agent').provider_profile_id)


@pytest.mark.regression
def test_confined_profile_preflight_is_exact_and_does_not_admit_work(lattice_env, tmp_path):
    workspace = tmp_path.resolve()
    selected = route(workspace=str(workspace))
    legacy = route(workspace=str(workspace), execution_profile='workspace-agent')
    database = lattice_env['config'].database.as_uri() + '?mode=ro'
    project_id = lattice_env['project']['project_id']
    token = ensure_cli_token(lattice_env['config'].operator_token)
    headers = {'authorization': f'Bearer {token}', 'origin': 'http://testserver'}
    path = '/api/v1/invocation-batches/preview'
    tables = ('events', 'context_blocks', 'drafts', 'invocations', 'invocation_batches', 'attempts')

    def counts():
        with closing(sqlite3.connect(database, uri=True)) as conn:
            return [conn.execute(f'SELECT count(*) FROM {table}').fetchone()[0] for table in tables]

    def preview(client, execution_route):
        return client.post(path, headers=headers, json={
            'batch_id': 'batch_0123456789abcdef0123456789abcdef',
            'specifications': [{
                'spec_id': 'confined',
                'assembly': {
                    'project_id': project_id,
                    'actor_binding': {'kind': 'direct'},
                    'prompt': 'Synthetic confined route preflight.',
                },
                'route': execution_route,
            }],
        })

    request_route = selected.model_dump(mode='json')
    with TestClient(create_app(lattice_env['config'])) as client:
        before = counts()
        positive = preview(client, request_route)
        wrong_pin = preview(client, {**request_route, 'provider_profile_id': legacy.provider_profile_id})
        wrong_network = preview(client, {**request_route, 'network_policy': 'provider_managed'})
        assert counts() == before

    assert positive.status_code == 200, positive.text
    preflight = positive.json()['members'][0]['preflight']
    assert preflight['execution'] == request_route
    expected_policy = execution_policy(request_route)
    capabilities = preflight['capabilities']
    assert {key: capabilities[key] for key in expected_policy} == expected_policy
    assert {'filesystem-root-denied', 'attempt-private-scratch', 'sandbox-network-disabled'} <= set(capabilities['enforcement'])
    assert wrong_pin.status_code == 422
    assert 'profile identity disagrees' in wrong_pin.text
    assert wrong_network.status_code == 409
    assert 'network disabled' in wrong_network.text


def test_confined_route_seals_through_normal_project_boundary(lattice_env, tmp_path):
    value = route(workspace=str(tmp_path))
    draft = lattice_env['store'].create_draft(DraftCreate(project_id=lattice_env['project']['project_id'],
        role_session_id=lattice_env['session']['role_session_id'], route=value, prompt='Synthetic confined task.'))
    invocation = lattice_env['lattice'].seal(draft['draft_id'])
    assert invocation['route']['execution_profile'] == 'workspace-confined'
    assert invocation['route']['provider_profile_id'] == value.provider_profile_id


@pytest.mark.parametrize('changes', [dict(sandbox='read-only'), dict(network_policy='provider_managed'),
    dict(approval_policy='on-request'), dict(tools=[]), dict(permissions=['Read'])])
def test_authority_variants_do_not_inherit_confined_qualification(tmp_path, changes):
    value = route(workspace=str(tmp_path), **changes)
    selected = adapters.route_adapter(value.model_dump())
    with pytest.raises(adapters.SubscriptionRouteUnavailable):
        adapters.validate_execution_policy(selected, **execution_policy(value.model_dump()))


def test_compiler_preserves_literal_paths_and_denies_shared_temporary_roots(tmp_path, monkeypatch):
    binary = native_fixture(tmp_path, monkeypatch)
    private = tmp_path / 'private "scratch"'
    private.mkdir()
    args = codex.confined_workspace_configuration(str(binary), private)
    profile = configuration(args)
    assert profile['extends'] == ':workspace'
    assert profile['filesystem'] == {':root': 'deny', ':minimal': 'read', ':tmpdir': 'write',
        ':slash_tmp': 'deny', str(binary): 'read', str(private): 'write'}
    assert profile['network'] == {'enabled': False}
    assert args[:2] == ['--config', 'default_permissions="lattice-workspace-confined"']


def test_unsupported_host_refuses_without_a_legacy_fallback(tmp_path, monkeypatch):
    monkeypatch.setattr(codex, 'sys', SimpleNamespace(platform='darwin'))
    with pytest.raises(RuntimeError, match='Linux x86_64'):
        codex.confined_workspace_configuration('/unused', tmp_path)


def test_real_command_selects_explicit_profile_without_legacy_sandbox_override(tmp_path, monkeypatch):
    binary = native_fixture(tmp_path, monkeypatch)
    value = route(workspace=str(tmp_path))
    selected = adapters.route_adapter(value.model_dump())
    policy = adapters.validate_execution_policy(selected, **execution_policy(value.model_dump()))
    command, stdin, _ = adapters.build_command(selected, binary=str(binary), isolated=tmp_path,
        schema_path=tmp_path / 'schema.json', output_path=tmp_path / 'answer.json',
        effort='low', prompt='Synthetic task', effective_policy=policy)
    assert '--sandbox' not in command
    assert configuration(command)['filesystem'][':root'] == 'deny'
    assert configuration(command)['network']['enabled'] is False
    assert '--ignore-user-config' in command and '--strict-config' in command
    assert '--ignore-rules' in command and 'mcp_servers={}' in command
    assert 'shell_tool' not in command and 'unified_exec' not in command
    assert stdin == 'Synthetic task'


def test_legacy_command_keeps_its_sandbox_and_receives_no_new_profile(tmp_path):
    value = route(workspace=str(tmp_path), execution_profile='workspace-agent')
    selected = adapters.route_adapter(value.model_dump())
    policy = adapters.validate_execution_policy(selected, **execution_policy(value.model_dump()))
    command, _, _ = adapters.build_command(selected, binary='codex', isolated=tmp_path,
        schema_path=tmp_path / 'schema.json', output_path=tmp_path / 'answer.json',
        effort='low', prompt='Legacy task', effective_policy=policy)
    assert command[:5] == ['codex', '--model', 'gpt-6.1-sol', '--sandbox', 'workspace-write']
    assert not any('lattice-workspace-confined' in word for word in command)


def test_confined_control_probe_requires_the_native_permission_selector(monkeypatch):
    monkeypatch.setattr(adapters, 'sys', SimpleNamespace(platform='linux'))
    calls = []
    def run(command, **kwargs):
        calls.append(command)
        if command[1:3] == ['features', 'list']:
            text = '\n'.join(adapters.CODEX_DISABLED_FEATURES)
        elif command[1:3] == ['exec', '--help']:
            text = '\n'.join(adapters.CODEX_REQUIRED_EXEC_OPTIONS)
        else:
            text = 'Sandbox help without the required selector'
        return SimpleNamespace(returncode=0, stdout=text, stderr='')
    monkeypatch.setattr(adapters.subprocess, 'run', run)
    qualified, detail = adapters._codex_capability_probe('codex', confined_workspace=True)
    assert not qualified and 'permission-profile' in detail
    assert calls[-1] == ['codex', 'help', 'sandbox']


def test_executor_rebinds_temp_before_native_launch(tmp_path, monkeypatch):
    binary = native_fixture(tmp_path, monkeypatch)
    monkeypatch.setattr(adapters.shutil, 'which', lambda _: str(binary))
    value = route(workspace=str(tmp_path))
    selected = adapters.route_adapter(value.model_dump())
    seen = []
    def launch(command, **kwargs):
        scratch = Path(kwargs['env']['TMPDIR'])
        profile = configuration(command)
        assert scratch.name == 'tmp' and scratch.is_dir()
        assert profile['filesystem'][str(scratch.parent)] == 'write'
        assert profile['filesystem'][':slash_tmp'] == 'deny'
        seen.append(scratch)
        raise RuntimeError('private-scratch-inspected')
    monkeypatch.setattr(adapters, 'run_bounded', launch)
    with pytest.raises(RuntimeError, match='private-scratch-inspected'):
        adapters.invoke_subscription(selected, prompt='Synthetic task', schema={'type': 'object'},
            runs_dir=tmp_path / 'runs', subject='confined-fixture',
            **execution_policy(value.model_dump()))
    assert len(seen) == 1


@pytest.mark.regression
@pytest.mark.parametrize("replacement_during_probe", [False, True])
def test_confined_readiness_binds_the_native_executable_behind_the_launcher(
    tmp_path, monkeypatch, replacement_during_probe,
):
    launcher = tmp_path / "codex.js"
    launcher.write_text("fixed npm launcher")
    native = tmp_path / "codex-native"
    native.write_text("qualified native bytes")
    replacement = tmp_path / "codex-replacement"
    replacement.write_text("different native CLI!")
    selected = adapters.route_adapter(route(workspace=str(tmp_path)).model_dump())
    monkeypatch.setattr(codex, "sys", SimpleNamespace(platform="linux"))
    monkeypatch.setattr(codex.platform, "machine", lambda: "x86_64")
    monkeypatch.setattr(adapters.shutil, "which", lambda name: str(launcher) if name == "codex" else None)
    monkeypatch.setattr(codex.subprocess, "run", lambda *_args, **_kwargs: SimpleNamespace(stdout=str(native)))
    monkeypatch.setattr(adapters, "_RUNTIME_QUALIFICATION_CACHE", {})
    calls = []

    def probe(chosen, *, probe_versions):
        assert chosen == (selected,) and probe_versions
        observed = native.read_text()
        calls.append(observed)
        if replacement_during_probe:
            replacement.replace(native)
        qualified = observed == "qualified native bytes"
        return [{"qualified": qualified, "operational": qualified,
                 "control_surface_qualified": qualified, "control_surface_detail": "incompatible native CLI"}]

    monkeypatch.setattr(adapters, "installed_adapter_status", probe)
    if replacement_during_probe:
        with pytest.raises(adapters.SubscriptionRouteUnavailable, match="changed during qualification"):
            adapters.require_current_adapter_qualification(selected)
        assert adapters._RUNTIME_QUALIFICATION_CACHE == {}
    else:
        adapters.require_current_adapter_qualification(selected)
        adapters.require_current_adapter_qualification(selected)
        assert calls == ["qualified native bytes"]
        replacement.replace(native)
        with pytest.raises(adapters.SubscriptionRouteUnavailable, match="incompatible native CLI"):
            adapters.require_current_adapter_qualification(selected)
        assert calls == ["qualified native bytes", "different native CLI!"]
