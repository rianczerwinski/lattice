"""Native prose is admitted by terminal identity, independently of JSON content."""
import json
import sys

import pytest

from lattice.contracts import DraftCreate, OutputContractV2, ProviderRoute
from lattice.execution import adapters
from lattice.execution.providers.codex import parse_native_text
from lattice.manifest_reader import verify_and_reconstruct
from lattice.store import LatticeConflict


def stream(text, *, tail=None):
    frames = [
        {'type': 'thread.started', 'thread_id': '11111111-1111-4111-8111-111111111111'},
        {'type': 'turn.started'},
        {'type': 'item.completed', 'item': {'id': 'commentary', 'type': 'agent_message', 'text': 'Earlier commentary.'}},
        {'type': 'item.completed', 'item': {'id': 'final', 'type': 'agent_message', 'text': text}},
        {'type': 'turn.completed', 'usage': {'input_tokens': 3, 'output_tokens': 5}},
    ]
    if tail is not None:
        frames.append(tail)
    return '\n'.join(json.dumps(f, ensure_ascii=False) for f in frames) + '\n'


@pytest.mark.oracle
def test_native_parser_accepts_prose_unicode_and_json_looking_content(tmp_path):
    answer = '# Findings\n\nLiteral {not: JSON}, café, 中文 and a line separator\u2028stay intact.\n'
    path = tmp_path / 'final.txt'
    path.write_bytes(answer.encode())
    assert parse_native_text(stream(answer), path) == answer
    # The CLI is also permitted to add a final LF to its sidecar.
    path.write_bytes((answer + '\n').encode())
    assert parse_native_text(stream(answer), path) == answer + '\n'


@pytest.mark.contract
@pytest.mark.parametrize('fault', ['incomplete', 'failed', 'duplicate-terminal', 'tool-only', 'wrong-sidecar', 'invalid-jsonl', 'invalid-utf8', 'empty'])
def test_native_parser_rejects_uncompleted_or_misattributed_text(tmp_path, fault):
    path = tmp_path / 'final.txt'
    path.write_text('Actual answer.')
    raw = stream('Actual answer.')
    if fault == 'incomplete':
        raw = raw[:raw.rfind('{"type": "turn.completed"')]
    elif fault == 'failed':
        raw = raw.replace('turn.completed', 'turn.failed')
    elif fault == 'duplicate-terminal':
        raw += '{"type":"turn.completed"}\n'
    elif fault == 'tool-only':
        raw = raw.replace('agent_message', 'web_search')
    elif fault == 'wrong-sidecar':
        path.write_text('Earlier commentary.')
    elif fault == 'invalid-jsonl':
        raw = 'broken\n' + raw
    elif fault == 'invalid-utf8':
        path.write_bytes(b'\xff')
    else:
        raw = stream('')
        path.write_text('')
    with pytest.raises(ValueError):
        parse_native_text(raw, path)


@pytest.mark.contract
def test_native_profile_preserves_original_pins_and_has_no_unqualified_authority(lattice_env):
    old = lattice_env['route']
    base = next(p for p in adapters.DEFAULT_ADAPTERS if p.provider_code == 'openai').select_model(old.model)
    native = ProviderRoute(provider='openai', harness='codex', model=old.model, response_transport='native-text')
    assert old.provider_profile_id == base.profile_id
    assert native.provider_profile_id != old.provider_profile_id
    with lattice_env['store']._connect() as conn:
        assert conn.execute('SELECT 1 FROM provider_profiles WHERE profile_id=?', (native.provider_profile_id,)).fetchone()
    for change in ({'provider_profile_id': old.provider_profile_id}, {'execution_profile': 'workspace-agent'}, {'provider': 'anthropic', 'harness': 'claude', 'model': 'opus'}):
        with pytest.raises(ValueError):
            ProviderRoute(**{**native.model_dump(exclude={'provider_profile_id'}), **change})


@pytest.mark.oracle
def test_native_prose_context_and_independent_verifier_agree_without_json_instruction(lattice_env):
    env = lattice_env
    route = ProviderRoute(provider='openai', harness='codex', model=env['route'].model, response_transport='native-text')
    draft = env['store'].create_draft(DraftCreate(project_id=env['project']['project_id'],
        role_session_id=env['session']['role_session_id'], route=route, prompt='Explain the finding in ordinary prose.',
        response_schema=OutputContractV2(mode='markdown').model_dump(mode='json')))
    invocation = env['lattice'].seal(draft['draft_id'])
    prompt = verify_and_reconstruct(env['store'], invocation['manifest'])
    assert invocation['manifest']['compilation']['format'] == 'lattice-context-documents-v11'
    assert b'Return only an object' not in prompt
    assert b'Explain the finding in ordinary prose.' in prompt
    assert invocation['manifest']['execution']['provider_profile_id'] == route.provider_profile_id


@pytest.mark.contract
def test_native_prose_rejects_json_payload_before_provider_launch(lattice_env):
    env = lattice_env
    route = ProviderRoute(provider='openai', harness='codex', model=env['route'].model, response_transport='native-text')
    draft = env['store'].create_draft(DraftCreate(project_id=env['project']['project_id'],
        role_session_id=env['session']['role_session_id'], route=route, prompt='Structured payload.',
        response_schema=OutputContractV2(mode='json', json_schema={'type': 'object'}).model_dump(mode='json')))
    with pytest.raises(LatticeConflict, match='native-text cannot satisfy'):
        env['lattice'].seal(draft['draft_id'])


@pytest.mark.oracle
def test_real_process_native_transport_wraps_locally_and_retains_exact_journal(tmp_path, monkeypatch):
    base = next(p for p in adapters.DEFAULT_ADAPTERS if p.provider_code == 'openai')
    native = adapters.native_text_profile(base)
    answer = '# Native prose\n\nNo response envelope. {unquoted: value}\n'
    binary = tmp_path / 'codex'
    binary.write_text('#!' + sys.executable + '\nimport json,sys\nfrom pathlib import Path\n'
        'if "--version" in sys.argv: print("fixture-native-protocol"); raise SystemExit\n'
        'assert "--output-schema" not in sys.argv\n'
        'assert "web_search=\\"disabled\\"" in sys.argv\n'
        'assert "shell_tool" in sys.argv and "unified_exec" in sys.argv\n'
        'prompt=sys.stdin.read()\nassert prompt=="Exact task."\n'
        f'Path(sys.argv[sys.argv.index("--output-last-message")+1]).write_text({answer!r})\n'
        f'print({stream(answer)!r},end="")\n')
    binary.chmod(0o755)
    monkeypatch.setattr(adapters.shutil, 'which', lambda _: str(binary))
    for mode in ('conversation', 'text', 'markdown'):
        contract = OutputContractV2(mode=mode)
        payload, journal = adapters.invoke_subscription(native, prompt='Exact task.',
            schema=contract.provider_schema(), output_mode=mode, runs_dir=tmp_path / 'runs', subject='native-prose', timeout=10)
        assert payload == ({'response': answer, 'artifacts': []} if mode == 'conversation' else {'content': answer})
        request = json.loads((journal / 'request.json').read_text())
        assert request['response_format'] == 'native-text'
        assert request['metadata']['adapter']['profile_id'] == native.profile_id
        assert (journal / 'stdout.log').read_text() == stream(answer)


@pytest.mark.contract
def test_native_research_compiles_only_the_declared_web_surface(tmp_path):
    route = ProviderRoute(provider='openai', harness='codex', model='gpt-6.1-sol',
        response_transport='native-text', execution_profile='research-fresh',
        tools=['web_search'], network_policy='provider_managed')
    adapter = adapters.route_adapter(route.model_dump())
    from lattice.contracts import execution_policy
    policy = adapters.validate_execution_policy(adapter, **execution_policy(route.model_dump()))
    command, _, _ = adapters.build_command(adapter, binary='codex', isolated=tmp_path,
        schema_path=tmp_path / 'schema.json', output_path=tmp_path / 'answer.txt', effort='high',
        prompt='Inspect public evidence.', effective_policy=policy)
    assert '--output-schema' not in command
    assert '--ephemeral' in command
    assert 'web_search="live"' in command
    assert command[command.index('shell_tool') - 1] == '--disable'
    assert command[command.index('unified_exec') - 1] == '--disable'


@pytest.mark.oracle
@pytest.mark.asyncio
async def test_supervisor_passes_native_output_contract_and_persists_prose(lattice_env, monkeypatch):
    from lattice.contracts import ExecuteRequest
    from lattice.supervisor import ExecutionSupervisor
    env = lattice_env
    route = ProviderRoute(provider='openai', harness='codex', model=env['route'].model, response_transport='native-text')
    draft = env['store'].create_draft(DraftCreate(project_id=env['project']['project_id'],
        role_session_id=env['session']['role_session_id'], route=route, prompt='A prose answer.',
        response_schema=OutputContractV2(mode='markdown').model_dump(mode='json')))
    invocation = env['lattice'].seal(draft['draft_id'])
    # Run the real process path above independently; here isolate supervisor assembly.
    from lattice.execution import create_run_journal, bind_request, finish_run_journal
    observed = []

    def provider(adapter, **kw):
        observed.append((adapter.response_mode, kw['output_mode']))
        journal = create_run_journal('codex', subject=kw['subject'], model=adapter.model_code,
            effort='high', timeout=10, runs_dir=kw['runs_dir'])
        bind_request(journal, prompt=kw['prompt'], response_format='native-text', resume_strategy='codex',
            metadata={'cli_version': 'oracle', 'binary': 'oracle', 'isolation': []})
        finish_run_journal(journal, 'success')
        return {'content': 'Exact ordinary prose.'}, journal.root

    monkeypatch.setattr('lattice.supervisor.invoke_subscription', provider)
    supervisor = ExecutionSupervisor(env['store'])
    attempt = await supervisor.execute(invocation['invocation_id'], ExecuteRequest(idempotency_key='native-supervisor'))
    await supervisor._tasks[attempt['attempt_id']]
    result = env['store'].get_attempt(attempt['attempt_id'])
    assert result['state'] == 'succeeded', result
    assert observed == [('native_output_file', 'markdown')]
    completed = env['store'].get_invocation(invocation['invocation_id'])
    assert env['store'].get_block(completed['output_block_id'])['content'] == 'Exact ordinary prose.'
    await supervisor.stop()
