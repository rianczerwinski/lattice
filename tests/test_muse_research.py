"""Versioned Muse web research preserves old pins and actual command boundaries."""
import json
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from lattice.contracts import ProviderRoute
from lattice.execution.adapters import (DEFAULT_ADAPTERS, admitted_provider_profiles,
    route_adapter, muse_research_profile, invoke_subscription, installed_adapter_status,
    SubscriptionRouteUnavailable)
from lattice.execution.providers import muse
from test_provider_boundaries import _muse_auth


def route(**changes):
    return ProviderRoute(provider='meta', harness='muse', model='muse-spark-1.3-contributor',
        execution_profile='research-fresh', tools=['web_search'], network_policy='provider_managed', **changes)


@pytest.mark.oracle
def test_new_research_profile_and_historical_pins_resolve_independently():
    base = next(p for p in DEFAULT_ADAPTERS if p.provider_code == 'meta')
    research = muse_research_profile(base)
    assert base.capability_compiler == 'muse-isolation/1'
    assert 'single-model-step' in base.isolation
    assert base.profile_id != research.profile_id
    assert route().provider_profile_id == research.profile_id
    assert route_adapter(route().model_dump()).capability_compiler == 'muse-research-isolation/2'
    old = route(provider_profile_id=base.profile_id)
    assert route_adapter(old.model_dump()).definition() == base.definition()
    assert {base.profile_id, research.profile_id} <= {p.profile_id for p in admitted_provider_profiles()}
    compiled = ProviderRoute(provider='meta', harness='muse', model=base.model_code)
    assert compiled.provider_profile_id == base.profile_id
    assert ProviderRoute.model_validate(old.model_dump()).model_dump() == old.model_dump()
    with pytest.raises(ValueError, match='profile identity disagrees'):
        route(provider_profile_id='provider-profile:' + '0' * 64)


@pytest.mark.contract
@pytest.mark.parametrize('model', ['muse-spark-1.3', 'muse-spark-1.3-contributor',
    'muse-spark-1.2', 'muse-spark-1.2-contributor'])
def test_research_variant_preserves_each_selected_model_and_old_pin(model):
    base = next(p for p in DEFAULT_ADAPTERS if p.provider_code == 'meta').select_model(model)
    new = dict(provider='meta', harness='muse', model=model, execution_profile='research-fresh',
        tools=['web_search'], network_policy='provider_managed')
    assert route_adapter(new).model_code == model
    assert route_adapter({**new, 'provider_profile_id': base.profile_id}).definition() == base.definition()
    assert ProviderRoute(**new).provider_profile_id == muse_research_profile(base).profile_id


@pytest.mark.oracle
def test_research_command_needs_its_own_attestation_and_preserves_disabled_tools(monkeypatch, tmp_path):
    _muse_auth(tmp_path)
    monkeypatch.setattr(muse.Path, 'home', classmethod(lambda _cls: tmp_path))
    identity = (('/fixture/muse', 'digest'),)
    monkeypatch.setattr(muse, '_binary_identity', lambda _binary: identity)
    monkeypatch.setattr(muse, '_ATTESTED', {})
    args = dict(binary='/fixture/muse', root=tmp_path/'run', model='muse-spark-1.3-contributor',
        effort='high', prompt='Synthetic web research.', schema={'type': 'object'}, allow_web=True)
    legacy_key = ('/fixture/muse', args['model'], 'high', True)
    muse._ATTESTED[legacy_key] = identity
    with pytest.raises(muse.MuseBoundaryError, match='matching qualification'):
        muse.prepare(**args, research_boundary=True)
    muse._ATTESTED[(*legacy_key, 'muse-research-isolation/2')] = identity
    command, *_ = muse.prepare(**args, research_boundary=True)
    assert command[command.index('--sandbox-network') + 1] == 'proxy-only'
    assert command[command.index('--max-model-steps') + 1] == '64'
    assert {'--disable-shell', '--disable-write', '--no-session-log',
        '--no-foreign-personal-context', '--no-parallel-tool-calls'} <= set(command)
    assert '--disable-web-tools' not in command
    old, *_ = muse.prepare(**{**args, 'root': tmp_path/'legacy'})
    assert old[old.index('--sandbox-network') + 1] == 'restricted'
    assert old[old.index('--max-model-steps') + 1] == '1'
    with pytest.raises(muse.MuseBoundaryError, match='requires declared web'):
        muse.prepare(**{**args, 'allow_web': False}, research_boundary=True)


@pytest.mark.oracle
@pytest.mark.parametrize('changed', [False, True])
def test_discovery_and_changed_binary_probe_the_selected_research_boundary(tmp_path, changed):
    binary = tmp_path/'synthetic-muse'
    binary.write_text('Synthetic path for discovery; never executed.')
    profile = route_adapter(route().model_dump())
    digests = ['f'*64, 'e'*64, 'e'*64] if changed else ['f'*64, 'f'*64]
    with patch('lattice.execution.adapters.shutil.which', return_value=str(binary)), \
        patch('lattice.execution.adapters._binary_sha256', side_effect=digests), \
        patch('lattice.execution.adapters._cli_version', return_value='Synthetic version'), \
        patch('lattice.execution.adapters.muse.capability_probe', return_value=(True, 'synthetic')) as probe:
        status = installed_adapter_status((profile,))[0]
    assert status['operational'] is True
    assert probe.call_count == (2 if changed else 1)
    assert all(call.kwargs['allow_web'] is True and call.kwargs['research_boundary'] is True
        for call in probe.call_args_list)


@pytest.mark.oracle
def test_actual_research_dispatch_passes_versioned_boundary_and_retains_profile(tmp_path):
    adapter = route_adapter(route().model_dump())
    terminal = json.dumps({'schema_version': 1, 'payload_type': 'run.terminal.completed',
        'payload': {'terminal': 'completed', 'text': '{"status":"ok"}', 'reason': None}})
    captured = []
    def prepare(**kwargs):
        captured.append(kwargs)
        return ['/fixture/muse'], None, kwargs['root'], {}, {}, kwargs['prompt']
    with patch('lattice.execution.adapters.shutil.which', return_value='/fixture/muse'), \
        patch('lattice.execution.adapters._binary_sha256', return_value='f'*64), \
        patch('lattice.execution.adapters._cli_version', return_value='Synthetic native Muse'), \
        patch('lattice.execution.adapters.muse.capability_probe', return_value=(True, 'synthetic')) as probe, \
        patch('lattice.execution.adapters.muse.prepare', side_effect=prepare), \
        patch('lattice.execution.adapters.run_bounded', return_value=SimpleNamespace(returncode=0, stdout=terminal, stderr='')):
        value, journal = invoke_subscription(adapter, prompt='Synthetic request.', schema={'type': 'object'},
            runs_dir=tmp_path, subject='research-boundary', execution_profile='research-fresh',
            tools=['web_search'], network_policy='provider_managed')
    assert value == {'status': 'ok'}
    assert captured[0]['research_boundary'] is True and captured[0]['allow_web'] is True
    assert probe.call_args.kwargs['research_boundary'] is True
    request = json.loads((journal/'request.json').read_text())
    assert request['metadata']['adapter']['profile_id'] == adapter.profile_id
    with pytest.raises(SubscriptionRouteUnavailable, match='execution profile compiled-fresh'):
        invoke_subscription(adapter, prompt='Wrong authority.', schema={'type': 'object'},
            runs_dir=tmp_path, subject='wrong-profile')
