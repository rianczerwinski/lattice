"""Model-catalog regression checks; provider availability remains a live fact."""

import pytest
from pydantic import ValidationError

from lattice.contracts import ProviderRoute
from lattice.execution import DEFAULT_ADAPTERS, SubscriptionRouteUnavailable, validate_execution_policy
from lattice.execution import route_adapter, admitted_provider_profiles


# Independently transcribed from provider catalogs documented in providers/README.md.
CURRENT_MODELS = {
    "anthropic": ("claude-opus-5-5", "claude-sonnet-5-5", "claude-fable-5-2", "claude-haiku-5-5", "claude-fable-5-1", "claude-haiku-4-5-20251001", "haiku", "fable"),
    "openai": ("gpt-6-astra", "gpt-6.1-sol", "gpt-6.1-terra", "gpt-6-sol", "gpt-6-luna", "gpt-5.6-sol", "gpt-5.6-terra", "gpt-5.6-luna", "gpt-5.5"),
    "google": (
        "gemini-4-argon-high", "gemini-4-argon-medium", "gemini-4-argon-low",
        "gemini-4-hydrogen-xhigh", "gemini-4-hydrogen-high", "gemini-4-hydrogen-medium", "gemini-4-hydrogen-low",
        "gemini-3.8-flash-high", "gemini-3.8-flash-medium", "gemini-3.8-flash-low",
        "gemini-3.7-flash-high", "gemini-3.7-flash-medium", "gemini-3.7-flash-low",
        "gemini-3.6-flash-high", "gemini-3.6-flash-medium", "gemini-3.6-flash-low",
        "gemini-3.1-pro-high", "gemini-3.1-pro-low",
    ),
    "xai": ("grok-4.7", "grok-4.7-build-fast", "grok-4.6", "grok-4.5"),
    "meta": ("muse-spark-1.3", "muse-spark-1.3-contributor", "muse-spark-1.2", "muse-spark-1.2-contributor"),
}


# Recorded from 0c931c4 before adding the 6.2 cohort; generated from neither
# the new model catalog nor the profile implementation under test.
LEGACY_SOL_PINS = {
    ('compiled-fresh', 'structured'): 'provider-profile:7afde6f87c993ca74bd2cc84b94e9b8656e9e2e874d5e7466a8d1ab8dad1a377',
    ('compiled-fresh', 'native-text'): 'provider-profile:47a382c0277c681313ea83e5b66a6f4cb9d5cfc6edf54babe4318d14136d655c',
    ('conversation-operator', 'native-text'): 'provider-profile:a51448b3d9a0e54aaa6ee306eaa4349fcbe964a36428a4a1ba022735a0214aa0',
    ('workspace-confined', 'structured'): 'provider-profile:dc783abbb935f5f3b1f4cdbc4ef5dcf1d83ef5eb36e77f15ae3df713b6fae819',
}


def test_current_claude_effort_preserves_legacy_profile_and_rejects_new_ultra(tmp_path):
    from lattice.execution import adapters

    key = {'provider': 'anthropic', 'harness': 'claude', 'model': 'claude-fable-5-2'}
    original = 'provider-profile:62c379f098f6f9ed6cdc06ea940ba514619f5a4fb3d735eda4e70be3fad60bcf'
    legacy = ProviderRoute(**key, provider_profile_id=original, effort='ultra')
    assert ProviderRoute.model_validate(legacy.model_dump()).model_dump() == legacy.model_dump()

    current = ProviderRoute(**key, effort='max', execution_profile='research-fresh')
    assert current.provider_profile_id != original
    assert route_adapter(current.model_dump()).supported_efforts == ('low', 'medium', 'high', 'xhigh', 'max')
    assert current.provider_profile_id in {p.select_model(current.model).profile_id
        for p in admitted_provider_profiles() if p.provider_code == 'anthropic'}
    with pytest.raises(ValidationError, match='Claude Code does not accept effort'):
        ProviderRoute(**key, effort='ultra')
    with pytest.raises(SubscriptionRouteUnavailable, match='select a supported effort explicitly'):
        adapters.invoke_subscription(route_adapter(legacy.model_dump()), prompt='never sent',
            schema={'type': 'object'}, runs_dir=tmp_path/'runs', subject='legacy-ultra', effort='ultra')
    assert not (tmp_path/'runs').exists()


@pytest.mark.asyncio
async def test_claude_route_discovery_has_exact_current_effort_choices(lattice_env, monkeypatch):
    from httpx import ASGITransport, AsyncClient
    from lattice.execution import adapters
    from lattice.security import ensure_cli_token
    from lattice.server import create_app

    monkeypatch.setattr(adapters.shutil, 'which', lambda _: None)
    config = lattice_env['config']
    token = ensure_cli_token(config.operator_token)
    async with AsyncClient(transport=ASGITransport(app=create_app(config)),
                           base_url='http://127.0.0.1:9010') as client:
        response = await client.get('/api/v1/routes', headers={'Authorization': 'Bearer ' + token})
    assert response.status_code == 200
    claude = next(route for route in response.json() if route['provider_code'] == 'anthropic')
    assert claude['available_efforts'] == ['low', 'medium', 'high', 'xhigh', 'max']
    assert 'ultra' in claude['supported_efforts']  # The explicit historical profile has different bytes.


@pytest.mark.parametrize('model', ['gpt-6.2-sol', 'gpt-6.2-astra'])
@pytest.mark.parametrize('profile,transport', list(LEGACY_SOL_PINS))
def test_additive_current_models_preserve_legacy_route_pins(model, profile, transport):
    old = ProviderRoute(provider='openai', harness='codex', model='gpt-6.1-sol',
        execution_profile=profile, response_transport=transport)
    assert old.provider_profile_id == LEGACY_SOL_PINS[profile, transport]
    assert ProviderRoute.model_validate(old.model_dump()).model_dump() == old.model_dump()
    selected = ProviderRoute(provider='openai', harness='codex', model=model,
        execution_profile=profile, response_transport=transport)
    assert selected.provider_profile_id != old.provider_profile_id
    admitted = {p.select_model(m).profile_id for p in admitted_provider_profiles(DEFAULT_ADAPTERS)
        for m in p.supported_models or (p.model_code,)}
    assert {old.provider_profile_id, selected.provider_profile_id} <= admitted


def test_model_discovery_adds_choices_without_duplicate_provider_dispatch(monkeypatch):
    from lattice.execution import adapters
    monkeypatch.setattr(adapters.shutil, 'which', lambda _: None)
    routes = adapters.installed_adapter_status(probe_versions=False)
    assert len([r for r in routes if r['provider_code'] == 'openai']) == 1
    codex = next(r for r in routes if r['provider_code'] == 'openai')
    assert codex['available_models'][:2] == ['gpt-6.2-sol', 'gpt-6.2-astra']
    assert 'gpt-6.2-sol' not in codex['supported_models']
    assert codex['profile_id'] == next(p for p in DEFAULT_ADAPTERS if p.provider_code == 'openai').profile_id


def test_inquiry_model_families_pin_exact_versions_and_preserve_variants(monkeypatch):
    from lattice.execution import adapters
    from lattice.execution.model_families import listed_family_models

    monkeypatch.setattr(adapters.shutil, 'which', lambda _: None)
    routes = adapters.installed_adapter_status(probe_versions=False)
    families = {r['provider_code']: listed_family_models(r['provider_code'], list(reversed(r['available_models'])))
                for r in routes}
    assert families == {
        'anthropic': {'fable': 'claude-fable-5-2', 'haiku': 'claude-haiku-5-5',
                      'opus': 'claude-opus-5-5', 'sonnet': 'claude-sonnet-5-5'},
        'openai': {'astra': 'gpt-6.2-astra', 'luna': 'gpt-6-luna',
                   'sol': 'gpt-6.2-sol', 'terra': 'gpt-6.1-terra'},
        'google': {'argon': 'gemini-4-argon-high', 'flash': 'gemini-3.8-flash-high',
                   'hydrogen': 'gemini-4-hydrogen-high', 'pro': 'gemini-3.1-pro-high'},
        'xai': {'grok': 'grok-4.7'},
        'meta': {'spark': 'muse-spark-1.3'},
        'moonshot': {},
    }
    assert listed_family_models('openai', ['gpt-6.2-sol', 'gpt-6.10-sol']) == {'sol': 'gpt-6.10-sol'}
    assert listed_family_models('anthropic', ['fable', 'claude-fable-5-2-20261101']) == {}
    assert listed_family_models('moonshot', ['k3']) == {}


def test_combined_model_discovery_does_not_change_exact_runtime_attestations(monkeypatch):
    from lattice.execution import adapters
    from lattice.runtime_attestation import validate_provider_attestations
    from ops.install import provider_runtime_attestations
    monkeypatch.setattr(adapters.shutil, 'which', lambda _: None)
    attestations = provider_runtime_attestations(probe_versions=False)
    assert validate_provider_attestations(attestations) == attestations
    assert all('available_models' not in row for row in attestations)
    # Keep unknown fields rejected at the immutable attestation boundary.
    attestations[0]['available_models'] = ['unbound-model']
    with pytest.raises(ValueError, match='profile disagrees'):
        validate_provider_attestations(attestations)


@pytest.mark.regression
@pytest.mark.parametrize("provider,model", [(provider, model) for provider, models in CURRENT_MODELS.items() for model in models])
def test_catalog_admits_current_models_without_adding_execution_authority(provider, model):
    base = next(profile for profile in DEFAULT_ADAPTERS if profile.provider_code == provider)
    selected = base.select_model(model)
    effort = model.rsplit("-", 1)[-1] if provider == "google" else "high"
    route = ProviderRoute(provider=provider, harness=base.harness, model=model, effort=effort)
    assert selected.model_code == model
    assert effort in selected.supported_efforts
    if provider == 'anthropic':
        assert route.provider_profile_id != selected.profile_id
        assert ProviderRoute(**route.model_dump(exclude={'provider_profile_id'}),
                             provider_profile_id=selected.profile_id).provider_profile_id == selected.profile_id
    else:
        assert route.provider_profile_id == selected.profile_id
    assert selected.isolation == base.isolation
    assert selected.qualified_profiles == base.qualified_profiles
    assert selected.definition()["auth_surface"] == "consumer_subscription_cli"
    policy = validate_execution_policy(selected)
    assert policy["tools"] == []
    assert policy["network_policy"] == "disabled"
    with pytest.raises(SubscriptionRouteUnavailable, match="compiled-fresh cannot receive"):
        validate_execution_policy(selected, tools=["shell"])


@pytest.mark.regression
def test_catalog_refresh_does_not_admit_unknown_ids_or_cross_provider_models():
    for base in DEFAULT_ADAPTERS:
        with pytest.raises(SubscriptionRouteUnavailable, match="does not admit model"):
            base.select_model("unlisted-future-model")
    with pytest.raises(ValidationError, match="does not admit model"):
        ProviderRoute(provider="openai", harness="codex", model="claude-opus-5-5")
    with pytest.raises(ValidationError, match="qualified only through"):
        ProviderRoute(provider="anthropic", harness="codex", model="claude-opus-5-5")


@pytest.mark.regression
def test_google_default_uses_the_approved_flash_successor():
    google = next(profile for profile in DEFAULT_ADAPTERS if profile.provider_code == "google")
    assert google.model_code == "gemini-3.8-flash-high"
    assert google.select_model("gemini-3.7-flash-high").model_code == "gemini-3.7-flash-high"


@pytest.mark.regression
def test_kimi_ids_are_current_but_route_remains_unqualified():
    kimi = next(profile for profile in DEFAULT_ADAPTERS if profile.provider_code == "moonshot")
    assert kimi.model_code == "k3"
    assert kimi.supported_models == ("k3", "k3-256k", "kimi-for-coding", "kimi-for-coding-highspeed")
    for model in kimi.supported_models:
        with pytest.raises(SubscriptionRouteUnavailable, match="no official subscription-authenticated local CLI has been qualified"):
            validate_execution_policy(kimi.select_model(model))
