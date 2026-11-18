"""Native Grok prose retains its terminal identity and official instruction stack."""
import json
from copy import deepcopy
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest

from lattice.contracts import DraftCreate, OutputContractV2, ProviderRoute
from lattice.execution import adapters
from lattice.execution.providers import grok
from lattice.manifest_reader import ManifestVerificationError, verify_and_reconstruct
from test_provider_boundaries import _grok_auth
from test_context_rendering import resign


SESSION = '11111111-1111-4111-8111-111111111111'


def terminal(answer, **changes):
    return json.dumps({'sessionId': SESSION, 'stopReason': 'end_turn', 'text': answer, **changes}, ensure_ascii=False)


@pytest.mark.oracle
def test_native_parser_accepts_full_prose_even_when_it_contains_multiple_json_objects():
    answer = 'A progress remark.\n\n# Findings — café 中文\n{"first":1}\n{"second":2}\n'
    assert grok.parse_native_text(terminal(answer), expected_session_id=SESSION) == answer


@pytest.mark.contract
@pytest.mark.parametrize('fault', ['session', 'incomplete', 'error', 'empty', 'object', 'duplicate', 'nonfinite', 'truncated'])
def test_native_parser_rejects_unbound_failed_or_ambiguous_envelopes(fault):
    raw = terminal('Retained complete answer.')
    if fault == 'session':
        raw = terminal('Wrong session.', sessionId='22222222-2222-4222-8222-222222222222')
    elif fault == 'incomplete':
        raw = terminal('Unfinished prefix.', stopReason='cancelled')
    elif fault == 'error':
        raw = terminal('Diagnostic text.', error='native failure')
    elif fault == 'empty':
        raw = terminal(' \n')
    elif fault == 'object':
        raw = terminal({'content': 'not native text'})
    elif fault == 'duplicate':
        raw = raw[:-1] + ',"stopReason":"end_turn"}'
    elif fault == 'nonfinite':
        raw = raw[:-1] + ',"usage":NaN}'
    else:
        raw = raw[:-1]
    with pytest.raises(grok.GrokBoundaryError):
        grok.parse_native_text(raw, expected_session_id=SESSION)


@pytest.mark.regression
def test_native_token_exhaustion_is_not_an_outage_or_success():
    with pytest.raises(grok.GrokBoundaryError) as failed:
        grok.parse_native_text(terminal('Retained prefix.', stopReason='max_tokens'), expected_session_id=SESSION)
    assert failed.value.kind == 'output_limit'


@pytest.mark.contract
@pytest.mark.parametrize('web', [False, True])
def test_native_command_uses_additive_rules_without_replacing_default_agent(tmp_path, monkeypatch, web):
    auth = _grok_auth(tmp_path)
    monkeypatch.setattr(grok.Path, 'home', classmethod(lambda _cls: tmp_path))
    monkeypatch.setattr(grok, '_binary_identity', lambda binary: ('/fixture/grok', 'fixture-sha'))
    monkeypatch.setattr(grok, '_ATTESTED', {grok._attestation_key('grok', 'grok-4.7', 'high', web, True):
        ('/fixture/grok', 'fixture-sha')})
    monkeypatch.setenv('XAI_API_KEY', 'fixture-excluded-developer-key')
    prompt = 'λ' * 150_000
    command, stdin, cwd, env, files = grok.prepare(binary='grok', root=tmp_path/'run', model='grok-4.7',
        effort='high', prompt=prompt, schema={'type': 'object'}, allow_web=web, native_text=True)
    assert stdin is None and not files
    assert '--json-schema' not in command and '--system-prompt-override' not in command
    profile = Path(command[command.index('--agent')+1]).read_text()
    assert 'promptMode: extend\n' in profile and grok.NATIVE_RULES in profile
    assert ('tools: []\n' in profile) == (not web)
    assert command[command.index('--tools')+1] == ('web_search,web_fetch' if web else '')
    assert '--no-subagents' in command and '--no-plan' in command
    assert command[command.index('--output-format')+1] == 'json'
    assert '-p' not in command and len(' '.join(command)) < 4096
    assert Path(command[command.index('--prompt-file')+1]).read_bytes() == prompt.encode('utf-8')
    assert '--sandbox' in command and '--deny' in command and 'MCPTool' in command
    assert env['GROK_DISABLE_API_KEY_AUTH'] == 'true' and env['GROK_AUTH_PATH'] == str(auth)
    assert 'XAI_API_KEY' not in env
    assert Path(env['GROK_HOME'])/'lattice-agent.md' == Path(command[command.index('--agent')+1])


@pytest.mark.regression
def test_structured_attestation_cannot_authorize_native_configuration(tmp_path, monkeypatch):
    identity = ('/fixture/grok', 'fixture-sha')
    monkeypatch.setattr(grok, '_binary_identity', lambda binary: identity)
    monkeypatch.setattr(grok, '_ATTESTED', {('grok', 'grok-4.7', 'high', False): identity})
    with pytest.raises(grok.GrokBoundaryError, match='matching qualification'):
        grok.prepare(binary='grok', root=tmp_path, model='grok-4.7', effort='high', prompt='Ordinary text.',
            schema={}, allow_web=False, native_text=True)

    def new_probe(*a, **kw):
        raise grok.GrokBoundaryError('native qualification was reached')

    monkeypatch.setattr(grok, 'run_bounded', new_probe)
    assert grok.capability_probe('grok', model='grok-4.7', effort='high', allow_web=False)[0]
    valid, reason = grok.capability_probe('grok', model='grok-4.7', effort='high', allow_web=False, native_text=True)
    assert not valid and 'native qualification was reached' in reason


@pytest.mark.oracle
def test_native_profile_and_manifest_preserve_old_pins_without_json_response_instructions(lattice_env):
    env = lattice_env
    old = ProviderRoute(provider='xai', harness='grok', model='grok-4.7')
    native = ProviderRoute(provider='xai', harness='grok', model='grok-4.7', response_transport='native-text')
    base = next(p for p in adapters.DEFAULT_ADAPTERS if p.provider_code == 'xai').select_model(old.model)
    assert old.provider_profile_id == base.profile_id and native.provider_profile_id != old.provider_profile_id
    with env['store']._connect() as conn:
        assert conn.execute('SELECT 1 FROM provider_profiles WHERE profile_id=?', (native.provider_profile_id,)).fetchone()
    with pytest.raises(ValueError, match='conversation-operator'):
        ProviderRoute(provider='xai', harness='grok', model='grok-4.7', response_transport='native-text',
            execution_profile='conversation-operator', tools=['lattice_inquiry'])
    draft = env['store'].create_draft(DraftCreate(project_id=env['project']['project_id'],
        role_session_id=env['session']['role_session_id'], route=native, prompt='An ordinary report.',
        response_schema=OutputContractV2(mode='markdown').model_dump(mode='json')))
    invocation = env['lattice'].seal(draft['draft_id'])
    prompt = verify_and_reconstruct(env['store'], invocation['manifest'])
    assert b'Return only an object' not in prompt and b'An ordinary report.' in prompt
    assert invocation['manifest']['execution']['provider_profile_id'] == native.provider_profile_id
    assert invocation['manifest']['provider_boundary']['observable_request'] == 'compiled prompt through an isolated UTF-8 prompt file plus declared CLI flags'
    wrong_channel = deepcopy(invocation['manifest'])
    wrong_channel['provider_boundary']['observable_request'] = 'compiled prompt over stdin plus declared CLI flags'
    resign(wrong_channel)
    with pytest.raises(ManifestVerificationError, match='misstates its provider boundary'):
        verify_and_reconstruct(env['store'], wrong_channel)


@pytest.mark.oracle
def test_real_process_native_grok_wraps_locally_and_keeps_complete_journal(tmp_path, monkeypatch):
    _grok_auth(tmp_path)
    monkeypatch.setattr(grok.Path, 'home', classmethod(lambda _cls: tmp_path))
    answer = '# Native report\n\nNo schema wrapper. {not: JSON}\n'
    binary = tmp_path/'grok'
    binary.write_text('#!' + sys.executable + '\nimport json,sys\nfrom pathlib import Path\n'
        'if "--version" in sys.argv: print("1.0.40"); raise SystemExit\n'
        'assert "--json-schema" not in sys.argv and "--system-prompt-override" not in sys.argv\n'
        'profile=Path(sys.argv[sys.argv.index("--agent")+1]).read_text()\n'
        'assert "promptMode: extend" in profile\n'
        'assert sys.argv[sys.argv.index("--tools")+1]==""\n'
        'assert "-p" not in sys.argv\n'
        'assert Path(sys.argv[sys.argv.index("--prompt-file")+1]).read_text()=="Exact task."\n'
        f'print(json.dumps(dict(sessionId=sys.argv[sys.argv.index("--session-id")+1],stopReason="end_turn",text={answer!r})))\n')
    binary.chmod(0o755)
    monkeypatch.setattr(adapters.shutil, 'which', lambda _: str(binary))
    monkeypatch.setattr(grok, '_ATTESTED', {})

    def qualify(binary, **kw):
        assert kw['native_text'] is True
        grok._ATTESTED[grok._attestation_key(binary, kw['model'], kw['effort'], kw['allow_web'], True)] = grok._binary_identity(binary)
        return True, 'Independent synthetic process boundary.'

    monkeypatch.setattr(grok, 'capability_probe', qualify)
    native = adapters.native_text_profile(next(p for p in adapters.DEFAULT_ADAPTERS if p.provider_code == 'xai'))
    for mode in ('conversation', 'markdown'):
        contract = OutputContractV2(mode=mode)
        payload, journal = adapters.invoke_subscription(native, prompt='Exact task.', schema=contract.provider_schema(),
            output_mode=mode, runs_dir=tmp_path/'runs', subject='native-grok', timeout=10)
        assert payload == ({'response': answer, 'artifacts': []} if mode == 'conversation' else {'content': answer})
        request = json.loads((journal/'request.json').read_text())
        assert request['response_format'] == 'native-text'
        assert request['metadata']['adapter']['profile_id'] == native.profile_id
        assert json.loads((journal/'stdout.log').read_text())['text'] == answer


@pytest.mark.oracle
def test_native_readiness_qualifies_its_own_configuration(tmp_path, monkeypatch):
    binary = tmp_path/'grok'
    binary.write_text('fixture executable identity only')
    monkeypatch.setattr(adapters.shutil, 'which', lambda _: str(binary))
    monkeypatch.setattr(adapters, '_cli_version', lambda _: '1.0.40')
    observed = []

    def probe(*args, **kwargs):
        observed.append(kwargs['native_text'])
        return True, 'Qualified only this exact configuration.'

    monkeypatch.setattr(grok, 'capability_probe', probe)
    base = next(p for p in adapters.DEFAULT_ADAPTERS if p.provider_code == 'xai')
    adapters.installed_adapter_status((base, adapters.native_text_profile(base)))
    assert observed == [False, True]


@pytest.mark.regression
@pytest.mark.parametrize('web,tools,valid', [(False, [], True), (True, ['web_search', 'web_fetch'], True),
    (False, ['read_file'], False), (True, ['web_search', 'web_fetch', 'read_file'], False)])
def test_native_runtime_checks_effective_tools_before_any_model_prompt(tmp_path, monkeypatch, web, tools, valid):
    state = {'currentModelId': 'grok-4.7', 'availableModels': [{'modelId': 'grok-4.7',
        '_meta': {'reasoningEfforts': [{'id': 'high', 'value': 'high'}]}}]}
    messages = iter([{'id': 1, 'result': {'_meta': {'defaultAuthMethodId': 'cached_token',
        'mcpServers': [], 'modelState': state}}},
        {'method': 'session/update', 'params': {'update': {'sessionUpdate': 'available_commands_update',
            '_meta': {'tools': tools}}}}, {'id': 2, 'result': {'models': state}}])
    sent, stopped = [], []
    process = SimpleNamespace(stdin=None, stdout=None, stderr=None)
    monkeypatch.setattr(grok.subprocess, 'Popen', lambda *a, **kw: process)
    monkeypatch.setattr(grok, '_send', lambda proc, value: sent.append(value))
    monkeypatch.setattr(grok, '_receive', lambda *args: next(messages))
    monkeypatch.setattr(grok, 'terminate_process_group', lambda proc: stopped.append(proc))
    arguments = dict(model='grok-4.7', effort='high', grok_home=tmp_path, workspace=tmp_path,
        environment={}, allow_web=web, timeout=1, native_text=True)
    if valid:
        grok._runtime_probe('grok', **arguments)
    else:
        with pytest.raises(grok.GrokBoundaryError, match='effective tools differ'):
            grok._runtime_probe('grok', **arguments)
    assert [request['method'] for request in sent] == ['initialize', 'session/new']
    assert stopped == [process]
