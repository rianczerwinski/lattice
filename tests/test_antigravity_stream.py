"""Bounded synthetic protocol, real process/journal and durable ledger checks.

Native field names come from the retained official CLI type metadata. Tool
contents are planted sentinels, never claims about a live read_url execution.
"""
from __future__ import annotations

import json
import os
import sys
import threading
import time
from pathlib import Path

import pytest

from lattice.execution import adapters
from lattice.execution.checkpoint import load_checkpoint
from lattice.execution.provider_evidence import channel_declarations
from lattice.execution.providers import antigravity


SCHEMA = {'type': 'object', 'properties': {'answer': {'type': 'string'}}, 'required': ['answer'], 'additionalProperties': False}
SESSION = '00000000-0000-4000-8000-000000000001'
URL = 'https://example.invalid/qualification-sentinel'
INIT = {'event': 'init', 'conversation_id': SESSION, 'init': {}}
STEP = {'event': 'step_update', 'step_update': {
    'conversation_id': SESSION, 'step_index': 1, 'state': 'DONE',
    'step_type': 'tool', 'tool_name': 'read_url',
    'tool_info': {'name': 'read_url', 'parameters': {'url': URL}, 'output': 'EXPOSED-PAGE-SENTINEL café\u2028tail'},
}}
SEARCH_STARTED = {'event': 'step_update', 'step_update': {
    'conversation_id': SESSION, 'step_index': 2, 'state': 'ACTIVE',
    'step_type': 'tool', 'tool_name': 'search_web',
    'tool_info': {'name': 'search_web', 'parameters': {'query': 'public acoustic prior art'}},
}}
SEARCH_DONE = {'event': 'step_update', 'step_update': {**SEARCH_STARTED['step_update'], 'state': 'DONE'}}


def terminal(payload=None, **kwargs):
    result = {'conversation_id': SESSION, 'status': 'SUCCESS', 'response': '{"answer":"fallback"}', 'structured_output': {'answer': 'final'} if payload is None else payload}
    result.update(kwargs)
    return {'event': 'result', 'result': result}


def wire(*events):
    return ''.join(json.dumps(event, ensure_ascii=False) + '\n' for event in events).encode()


def test_only_native_terminal_supplies_the_structured_answer():
    # Domain keys that resemble provider controls stay ordinary caller data.
    payload = {'response': 'caller', 'toolSummary': 'caller', 'toolAction': 'caller', 'event': 'result', 'result': {'answer': 'nested'}}
    tool = {**STEP, 'step_update': {**STEP['step_update'], 'text_delta': json.dumps({'answer': 'source only'})}}
    assert antigravity.parse_stream_output(wire(INIT, tool, terminal(payload))) == payload
    assert antigravity.parse_stream_output(wire(terminal(structured_output=None))) == {'answer': 'fallback'}
    assert antigravity.parse_stream_output(wire(terminal(structured_output=None, response='```json\n{"answer":"fenced"}\n```'))) == {'answer': 'fenced'}


@pytest.mark.parametrize('raw', [
    b'', wire(INIT, STEP), wire({'event': 'result'}),
    wire(terminal(), terminal()), wire(terminal(), STEP),
    wire(terminal(status='ERROR')), wire(terminal(status='INTERRUPTED')),
    wire(terminal(error='native error')), wire(terminal(payload=[])),
    wire(terminal(structured_output=None, response='text {"answer":"must not salvage"}')),
    wire({'event': 'result', 'result': {'conversation_id': SESSION, 'status': 'SUCCESS'}}),
    wire(INIT, terminal(conversation_id='different')),
    wire(INIT) + b'not-json\n' + wire(terminal()),
    wire(STEP) + b'[]\n' + wire(terminal()),
    b'{"event":"step_update","step_update":{"text_delta":"\xff"}}\n' + wire(terminal()),
    wire(terminal()) + b'garbage',
    b'{"event":"result","result":{"conversation_id":"id","status":"ERROR","status":"SUCCESS","response":"{}"}}\n',
    wire(terminal(structured_output=None, response='{"answer":"first","answer":"forged"}')),
])
def test_malformed_or_incomplete_stream_cannot_publish_an_answer(raw):
    with pytest.raises(antigravity.AntigravityBoundaryError):
        antigravity.parse_stream_output(raw)


def test_lf_framing_preserves_literal_unicode_separators():
    payload = {'answer': 'one\u2028two\u2029three'}
    assert antigravity.parse_stream_output(wire(STEP, terminal(payload))) == payload


def run_native_fixture(tmp_path, monkeypatch, raw, *, tail='', **options):
    """Compile the production command, substitute only the native executable.

    The real bounded runner, byte journal, checkpoint and callbacks remain.
    No provider auth files, model discovery or model request is accessed.
    """
    profile = next(item for item in adapters.DEFAULT_ADAPTERS if item.provider_code == 'google')
    compile_command = antigravity.prepare
    empty_home = tmp_path / 'empty-source-home'
    empty_home.mkdir(exist_ok=True)
    monkeypatch.setattr(Path, 'home', classmethod(lambda cls: empty_home))
    monkeypatch.setattr(adapters.shutil, 'which', lambda _: sys.executable)
    monkeypatch.setattr(adapters, '_cli_version', lambda _: 'synthetic-protocol')
    monkeypatch.setattr(adapters, '_binary_sha256', lambda _: 'f' * 64)
    monkeypatch.setattr(antigravity, 'capability_probe', lambda *args, **kw: (True, 'fixture only'))

    def command(**kwargs):
        native, prompt, cwd, env, files = compile_command(**kwargs)
        assert native[native.index('--output-format') + 1] == 'stream-json'
        assert '--sandbox' in native
        assert '--mode' not in native
        settings = json.loads((Path(env['HOME']) / '.gemini/antigravity-cli/settings.json').read_text())
        assert settings['enableTerminalSandbox'] is True
        assert 'unsandboxed(*)' not in settings['permissions']['deny']
        assert settings['permissions']['allow'] == ['read_url(*)']
        for deny in ('read_file(*)', 'write_file(*)', 'command(*)', 'mcp(*)', 'execute_url(*)'):
            assert deny in settings['permissions']['deny']
        body = "import os,sys,time\nsys.stdin.buffer.read()\n" + f"sys.stdout.buffer.write({raw!r})\nsys.stdout.flush()\n" + tail
        return [sys.executable, '-c', body], prompt, cwd, env, files

    monkeypatch.setattr(antigravity, 'prepare', command)
    return adapters.invoke_subscription(
        profile, prompt=options.pop('prompt', 'Read only the supplied synthetic URL.'), schema=SCHEMA,
        runs_dir=tmp_path / 'runs', subject='gemini-evidence-regression', timeout=3,
        execution_profile='research-fresh', tools=['read_url'], network_policy='provider_managed', **options,
    )


def test_assembled_adapter_retains_exact_steps_and_terminal_before_callback(tmp_path, monkeypatch):
    raw = wire(INIT, STEP, terminal())
    roots = []
    observed = bytearray()

    def observe(channel, chunk):
        if channel == 'stdout':
            observed.extend(chunk)
            assert (roots[0] / 'stdout.log').read_bytes() == bytes(observed)

    payload, root = run_native_fixture(tmp_path, monkeypatch, raw, on_journal=roots.append, on_chunk=observe)
    assert payload == {'answer': 'final'}
    assert bytes(observed) == raw == (root / 'stdout.log').read_bytes()
    request = json.loads((root / 'request.json').read_text())
    assert request['metadata']['evidence_channels']['stdout']['parser'] == 'provider-jsonl'
    assert request['metadata']['evidence_channels']['stderr']['parser'] == 'opaque'
    assert set(p.name for p in root.iterdir()).isdisjoint(antigravity.SUBSCRIPTION_STATE_FILES)
    assert not (root / 'native-state').exists()
    assert load_checkpoint(root)['state'] == 'succeeded'


@pytest.mark.parametrize('mode,kind', [('cancel', 'operator_interruption'), ('timeout', 'timeout'), ('crash', 'execution_failure')])
def test_interruption_keeps_completed_steps_and_an_earlier_completed_request(tmp_path, monkeypatch, mode, kind):
    _, earlier = run_native_fixture(tmp_path, monkeypatch, wire(STEP, terminal()))
    prior = {name: (earlier / name).read_bytes() for name in ('stdout.log', 'request.json', 'terminal.json')}
    # Each invocation prepares from the actual compiler, not the earlier stub.
    monkeypatch.undo()
    cancel = threading.Event()
    raw = wire(INIT, STEP) + b'{"event":"step_update","step_update":'
    options = {'cancel_event': cancel}
    if mode == 'cancel':
        options['on_chunk'] = lambda channel, chunk: cancel.set() if channel == 'stdout' else None
    if mode == 'timeout':
        original = adapters.run_bounded
        monkeypatch.setattr(adapters, 'run_bounded', lambda *a, **kw: original(*a, **{**kw, 'timeout': .3}))
    with pytest.raises(adapters.SubscriptionInvocationFailed) as failure:
        run_native_fixture(tmp_path, monkeypatch, raw, tail='sys.exit(7)' if mode == 'crash' else 'time.sleep(10)', **options)
    if mode != 'crash':
        assert failure.value.kind == kind
    root = failure.value.journal
    assert root != earlier
    assert (root / 'stdout.log').read_bytes() == raw
    assert 'EXPOSED-PAGE-SENTINEL' in (root / 'stdout.log').read_text()
    assert (root / 'request.json').is_file()
    assert load_checkpoint(root)['state'] != 'succeeded'
    assert all((earlier / name).read_bytes() == value for name, value in prior.items())


@pytest.mark.parametrize('raw', [
    wire(INIT, STEP),
    wire(STEP) + b'not-json\n' + wire(terminal()),
    b'{"event":"step_update","text":"\xff"}\n' + wire(terminal()),
    wire(terminal({'wrong': 'schema'})),
    wire(terminal(), terminal()),
])
def test_assembled_adapter_rejects_malformed_output_and_keeps_raw_evidence(tmp_path, monkeypatch, raw):
    with pytest.raises(adapters.SubscriptionInvocationFailed) as failure:
        run_native_fixture(tmp_path, monkeypatch, raw)
    assert failure.value.kind == 'malformed_output'
    assert (failure.value.journal / 'stdout.log').read_bytes() == raw
    assert json.loads((failure.value.journal / 'terminal.json').read_text())['failure_kind'] == 'malformed_output'


def test_enforcement_receipt_does_not_promote_requested_controls_or_declared_tools(tmp_path, monkeypatch):
    _, root = run_native_fixture(tmp_path, monkeypatch, wire(terminal()))
    metadata = json.loads((root / 'request.json').read_text())['metadata']
    claims = metadata['isolation']['guarantees']
    assert 'sandboxed-plan-mode' not in claims
    assert 'terminal-sandbox-requested' in claims
    assert 'filesystem-command-mcp-execute-url-deny-configured' in claims
    assert metadata['effective_policy']['tools'] == ['read_url']
    assert metadata['adapter']['parser_revision'] == 'antigravity-stream-json/2'
    assert metadata['adapter']['capability_compiler'] == 'antigravity-isolation/2'
    assert not any('exercised' in claim or 'qualified' in claim for claim in claims)
    assert 'step_update' not in (root / 'stdout.log').read_text()  # no invented use


def test_stream_journal_read_failure_keeps_its_boundary_cause(tmp_path, monkeypatch):
    run = adapters.run_bounded
    read = Path.read_bytes

    def capture_then_refuse_read(*args, **kwargs):
        result = run(*args, **kwargs)

        def refuse(path):
            if path.name == 'stdout.log':
                raise OSError('synthetic journal read failure')
            return read(path)

        monkeypatch.setattr(Path, 'read_bytes', refuse)
        return result

    monkeypatch.setattr(adapters, 'run_bounded', capture_then_refuse_read)
    raw = wire(STEP, terminal())
    with pytest.raises(adapters.SubscriptionInvocationFailed) as failure:
        run_native_fixture(tmp_path, monkeypatch, raw)
    assert failure.value.kind == 'harness_failure'
    assert read(failure.value.journal / 'stdout.log') == raw
    assert json.loads((failure.value.journal / 'terminal.json').read_text())['failure_kind'] == 'harness_failure'


def test_new_channel_declaration_does_not_rewrite_a_historical_opaque_record(tmp_path):
    old = tmp_path / 'legacy-request.json'
    historical = b'{"metadata":{"evidence_channels":{"stdout":{"parser":"opaque"}}}}\n'
    old.write_bytes(historical)
    assert channel_declarations(tmp_path, 'google', {}, has_input=True)['stdout']['parser'] == 'provider-jsonl'
    # Reading a legacy envelope never manufactures missing step evidence.
    assert antigravity.parse_output(json.dumps(terminal()['result'])) == {'answer': 'final'}
    assert old.read_bytes() == historical


def test_new_operator_reads_prior_round_and_interrupted_step_bytes_from_durable_ledger(tmp_path, monkeypatch):
    from lattice import Lattice, LatticeConfig, LatticeStore
    from lattice.contracts import AttemptState, DirectActorBinding, DraftCreate, ProjectCreate, ProviderRoute
    from lattice.conversation_contracts import ConversationCreate, ConversationSend
    from lattice.conversations import ConversationStore
    from lattice.execution.provider_evidence import initial_membership
    from lattice.observations import ObservationStore

    config = LatticeConfig(data_root=tmp_path / 'data', port=9010, axisvi_root=None)
    store = LatticeStore(config)
    lattice = Lattice(store)
    project = store.create_project(ProjectCreate(title='Gemini synthetic evidence', purpose='Local regression only'))
    route = ProviderRoute(provider='google', model='gemini-3.8-flash-high', harness='antigravity', effort='high', execution_profile='research-fresh', tools=['read_url'], network_policy='provider_managed')
    conversations = ConversationStore(store)
    identity = conversations.create(ConversationCreate(project_id=project['project_id'], title='Retained Gemini rounds', owning_task_ref='task:gemini-regression', route=route, idempotency_key='create-gemini'))['conversation_id']
    attempts = []
    roots = []
    for ordinal in (1, 2):
        admitted = conversations.send(identity, ConversationSend(prompt=f'request {ordinal}', expected_revision=conversations.get(identity)['revision'], idempotency_key=f'send-gemini-{ordinal}'))
        draft = store.create_draft(DraftCreate(project_id=project['project_id'], actor_binding=DirectActorBinding(), prompt=f'request {ordinal}', route=route))
        invocation = lattice.seal(draft['draft_id'])
        conversations.bind_execution(admitted['round_id'], invocation['invocation_id'], {'mode': 'fresh'})
        attempt = store.create_attempt(invocation['invocation_id'], f'execute-{ordinal}', 'fixture', int(time.time()) + 100)
        store.mark_attempt_running(attempt['attempt_id'])
        attempts.append(attempt['attempt_id'])
        observations = ObservationStore(store)
        cancel = threading.Event()

        def on_journal(root):
            roots.append(root)
            store.record_event(project_id=project['project_id'], event_type='attempt.journal', subject_type='attempt', subject_id=attempt['attempt_id'], payload={'invocation_id': invocation['invocation_id'], **initial_membership(root, store.blobs)})

        def on_chunk(channel, chunk):
            observations.append(attempt['attempt_id'], channel, chunk, index=False)
            if ordinal == 2 and channel == 'stdout':
                cancel.set()

        if ordinal == 1:
            native_init = {**INIT, 'init': {'model': route.model, 'tools': ['search_web', 'read_url_content', 'finish']}}
            payload, root = run_native_fixture(tmp_path, monkeypatch, wire(native_init, SEARCH_STARTED, SEARCH_DONE, STEP, terminal()), prompt=f'request {ordinal}', on_journal=on_journal, on_chunk=on_chunk)
            store.finish_successful_attempt(attempt['attempt_id'], response=json.dumps(payload), artifacts=[], journal_path=str(root), runtime_receipt={'fixture': 'not-native-qualification'})
        else:
            with pytest.raises(adapters.SubscriptionInvocationFailed) as failure:
                run_native_fixture(tmp_path, monkeypatch, wire(INIT, STEP) + b'{"event":', prompt=f'request {ordinal}', tail='time.sleep(10)', cancel_event=cancel, on_journal=on_journal, on_chunk=on_chunk)
            assert failure.value.kind == 'operator_interruption'
            store.finish_attempt(attempt['attempt_id'], state=AttemptState.interrupted, failure_kind=failure.value.kind)
        monkeypatch.undo()

    replacement = LatticeStore(config)
    history = ConversationStore(replacement).get(identity)
    assert history['rounds'][0]['response'] == '{"answer": "final"}'
    assert history['rounds'][0]['state'] == 'completed'
    assert history['rounds'][1]['state'] == 'needs_attention'
    assert history['rounds'][1]['request']['prompt'] == 'request 2'
    observations = ObservationStore(replacement)
    for attempt_id, root in zip(attempts, roots):
        assert observations.bytes(attempt_id, 'stdout') == (root / 'stdout.log').read_bytes()
        observations.reindex(attempt_id, 'stdout')
        with replacement._connect() as connection:
            records = [json.loads(row[0]) for row in connection.execute("SELECT payload_json FROM events WHERE subject_type='attempt' AND subject_id=? AND event_type='attempt.observation' ORDER BY seq", (attempt_id,))]
        exact_frames = [replacement.blobs.get(record['sha256']) for record in records]
        assert wire(STEP) in exact_frames
        step = json.loads(wire(STEP))['step_update']['tool_info']
        assert step['parameters']['url'] == URL
        assert step['output'] == 'EXPOSED-PAGE-SENTINEL café\u2028tail'
    assert observations.index_status(attempts[1])['state'] == 'pending'  # partial tail remains bytes
    events = ConversationStore(replacement).observations(identity)['items']
    indexed = {e['subject_id']: [] for e in events}
    for e in events:
        if e['event_type'] == 'attempt.observation':
            indexed[e['subject_id']].extend(e['payload']['records'])
    sessions = [item for item in indexed[attempts[0]] if item['kind'] == 'session']
    assert sessions == [{'kind': 'session', 'session_id': SESSION, 'model': route.model,
                         'advertised_tools': ['search_web', 'read_url_content', 'finish']}]
    searches = [item for item in indexed[attempts[0]] if item.get('name') == 'search_web']
    assert [(r['native_state'], r['output_exposed']) for r in searches] == [('ACTIVE', False), ('DONE', False)]
    assert searches[0]['id'] == searches[1]['id'] == SESSION + ':2'
    assert searches[1]['arguments'] == {'query': 'public acoustic prior art'}
    assert indexed[attempts[1]] == [{'kind': 'tool-progress', 'id': SESSION + ':1', 'name': 'read_url',
                                    'native_state': 'DONE', 'arguments': {'url': URL}, 'output_exposed': True}]
