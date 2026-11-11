"""Finite provider duration is independent of ownership and client waiting."""
from __future__ import annotations

import asyncio
from dataclasses import replace
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import time

import pytest

from lattice.config import LatticeConfig
from lattice.contracts import DraftCreate, ExecuteRequest
from lattice.execution import SubscriptionInvocationFailed
from lattice.execution.checkpoint import bind_request
from lattice.execution.journal import create_run_journal, finish_run_journal
from lattice.execution.process import run_bounded
from lattice.execution.provider_evidence import channel_declarations
from lattice.supervisor import ExecutionSupervisor


def test_default_and_environment_duration_are_independent_of_lease(monkeypatch, tmp_path):
    monkeypatch.delenv('LATTICE_PROVIDER_EXECUTION_SECONDS', raising=False)
    assert LatticeConfig.from_environment().provider_execution_seconds == 900.0
    monkeypatch.setenv('LATTICE_PROVIDER_EXECUTION_SECONDS', '1800.5')
    config = LatticeConfig.from_environment()
    assert config.provider_execution_seconds == 1800.5
    assert config.lease_seconds == 900
    assert LatticeConfig(data_root=tmp_path, lease_seconds=2).provider_execution_seconds == 900.0


@pytest.mark.parametrize('raw', ['0', '-1', 'nan', 'inf', '-inf', '1e999', '', 'forever'])
def test_invalid_environment_duration_refuses(monkeypatch, raw):
    monkeypatch.setenv('LATTICE_PROVIDER_EXECUTION_SECONDS', raw)
    with pytest.raises(ValueError):
        LatticeConfig.from_environment()


@pytest.mark.parametrize('value', [0, -1, float('nan'), float('inf'), None, True, '900'])
def test_direct_config_cannot_bypass_finite_duration(tmp_path, value):
    with pytest.raises(ValueError, match='finite positive'):
        LatticeConfig(data_root=tmp_path, provider_execution_seconds=value)


def test_serve_entrypoint_resolves_environment_before_app(monkeypatch):
    import lattice.cli as cli
    monkeypatch.setenv('LATTICE_PROVIDER_EXECUTION_SECONDS', '1800.5')
    calls = []
    monkeypatch.setattr(cli, '_effective_config', lambda config, **kw: (config, None))
    monkeypatch.setattr(cli, 'create_app', lambda config: calls.append(config) or 'local-app')
    monkeypatch.setattr(cli.uvicorn, 'run', lambda app, **kw: calls.append((app, kw)))
    args = cli.parser().parse_args(['serve'])
    assert args.handler(args) == 0
    assert calls[0].provider_execution_seconds == 1800.5
    assert calls[0].lease_seconds == 900
    assert calls[1][0] == 'local-app'


@pytest.mark.asyncio
async def test_supervisor_local_process_outlives_lease_and_retains_timeout_checkpoint(monkeypatch, lattice_env, tmp_path):
    store = lattice_env['store']
    store.config = replace(store.config, lease_seconds=2, provider_execution_seconds=4.5)
    draft = store.create_draft(DraftCreate(project_id=lattice_env['project']['project_id'], role_session_id=lattice_env['session']['role_session_id'], prompt='Local duration regression; no provider.', route=lattice_env['route']))
    invocation = lattice_env['lattice'].seal(draft['draft_id'])
    calls = {'leases': [], 'heartbeats': [], 'journals': []}
    create_attempt = store.create_attempt
    heartbeat = store.heartbeat_attempt

    def create(*args):
        calls['leases'].append({'expires_at': args[3], 'now': int(time.time())})
        return create_attempt(*args)

    def renew(attempt_id, expires_at):
        calls['heartbeats'].append({'expires_at': expires_at, 'now': int(time.time())})
        heartbeat(attempt_id, expires_at)

    monkeypatch.setattr(store, 'create_attempt', create)
    monkeypatch.setattr(store, 'heartbeat_attempt', renew)

    def local_invoke(adapter, **kw):
        # Substitute only the external adapter; keep actual process, journal,
        # checkpoint, raw admission and supervisor lifecycle.
        calls['timeout'] = kw['timeout']
        journal = create_run_journal('local-duration-fixture', subject=kw['subject'], model='local', effort='none', timeout=kw['timeout'], runs_dir=kw['runs_dir'])
        calls['journals'].append(str(journal.root))
        bind_request(journal, prompt=kw['prompt'], response_format='json', resume_strategy='none', metadata={'evidence_channels': channel_declarations(journal.root, 'local', {}, has_input=False)})
        kw['on_journal'](journal.root)
        started = time.monotonic()

        def admit(channel, raw):
            kw['on_chunk'](channel, raw)
            elapsed = time.monotonic() - started
            if channel == 'stdout' and 'first_checkpoint' not in calls:
                calls['first_checkpoint'] = json.loads(journal.checkpoint.read_text())
                calls['first_checkpoint_elapsed'] = elapsed
                calls['early_stdout'] = journal.stdout.read_text()

        code = "import time\nprint('checkpoint-before-lease', flush=True)\nstart=time.monotonic()\nwhile True:\n print('after-lease' if time.monotonic()-start>2.2 else 'heartbeat', flush=True)\n time.sleep(.15)\n"
        try:
            run_bounded([sys.executable, '-I', '-B', '-u', '-c', code], timeout=kw['timeout'], stdout_journal=journal.stdout, stderr_journal=journal.stderr, on_chunk=admit, cancel_event=kw['cancel_event'], max_output_bytes=16384)
        except subprocess.TimeoutExpired as error:
            calls['elapsed'] = time.monotonic() - started
            calls['timeout_output'] = error.output
            finish_run_journal(journal, 'timeout', failure_kind='timeout')
            raise SubscriptionInvocationFailed('timeout', 'local fixture timed out', journal=journal.root) from error
        raise AssertionError('fixture unexpectedly completed')

    monkeypatch.setattr('lattice.supervisor.invoke_subscription', local_invoke)
    supervisor = ExecutionSupervisor(store)
    await supervisor.start()
    try:
        attempt = await supervisor.execute(invocation['invocation_id'], ExecuteRequest(idempotency_key='local-duration-check-0001'))
        await asyncio.wait_for(asyncio.gather(*list(supervisor._tasks.values())), timeout=15)
        final = store.get_attempt(attempt['attempt_id'])
    finally:
        await supervisor.stop()
    # Retain observations before assertions, including the causal false variant.
    report = {'calls': calls, 'attempt': final, 'module': str(Path(__import__('lattice.config', fromlist=['x']).__file__).resolve())}
    (tmp_path / 'duration-proof.json').write_text(json.dumps(report, indent=2) + '\n')
    assert calls['timeout'] == 4.5, 'provider duration must not alias renewable lease'
    assert len(calls['leases']) == 1
    assert all(item['expires_at'] - item['now'] == 2 for item in calls['leases'] + calls['heartbeats'])
    assert len(calls['heartbeats']) > 3
    assert calls['first_checkpoint_elapsed'] < 2
    # The runner fsyncs raw bytes before this callback and updates the derived
    # checkpoint after it. Early durability is established by the raw journal.
    assert calls['early_stdout'].startswith('checkpoint-before-lease\n')
    assert 4.5 <= calls['elapsed'] < 9
    assert 'after-lease' in calls['timeout_output']
    assert final['state'] == 'failed'
    assert final['failure_kind'] == 'timeout'
    journal = Path(calls['journals'][0])
    raw = (journal / 'stdout.log').read_bytes()
    assert raw.startswith(b'checkpoint-before-lease\n')
    assert b'after-lease\n' in raw
    assert json.loads((journal / 'start.json').read_text())['timeout_seconds'] == 4.5
    checkpoint = json.loads((journal / 'checkpoint.json').read_text())
    assert checkpoint['terminal_status'] == 'timeout'
    assert checkpoint['observed']['stdout_bytes'] == len(raw)
    receipt = final['runtime_receipt']
    assert receipt['files']['stdout.log']['sha256'] == hashlib.sha256(raw).hexdigest()
    assert receipt['terminal']['status'] == 'timeout'


@pytest.mark.asyncio
async def test_supervisor_dispatch_selects_execution_duration_not_lease(monkeypatch, lattice_env):
    store = lattice_env['store']
    store.config = replace(store.config, lease_seconds=2, provider_execution_seconds=4.5)
    draft = store.create_draft(DraftCreate(project_id=lattice_env['project']['project_id'], role_session_id=lattice_env['session']['role_session_id'], prompt='Dispatch seam only.', route=lattice_env['route']))
    invocation = lattice_env['lattice'].seal(draft['draft_id'])
    received = []

    def invoke(adapter, **kw):
        received.append(kw['timeout'])
        journal = create_run_journal('local-dispatch-fixture', subject=kw['subject'], model='local', effort='none', timeout=kw['timeout'], runs_dir=kw['runs_dir'])
        bind_request(journal, prompt=kw['prompt'], response_format='json', resume_strategy='none', metadata={'evidence_channels': channel_declarations(journal.root, 'local', {}, has_input=False)})
        kw['on_journal'](journal.root)
        finish_run_journal(journal, 'success')
        return {'response': 'Dispatch fixture complete.', 'artifacts': []}, journal.root

    monkeypatch.setattr('lattice.supervisor.invoke_subscription', invoke)
    supervisor = ExecutionSupervisor(store)
    await supervisor.start()
    try:
        attempt = await supervisor.execute(invocation['invocation_id'], ExecuteRequest(idempotency_key='dispatch-duration-check-0001'))
        await asyncio.gather(*list(supervisor._tasks.values()))
        final = store.get_attempt(attempt['attempt_id'])
    finally:
        await supervisor.stop()
    assert received == [4.5], 'provider duration must not alias renewable lease'
    assert final['state'] == 'succeeded'


def test_public_client_wait_deadline_only_stops_waiting(monkeypatch):
    from lattice.client import LatticeClient, LatticeClientError
    import lattice.client as module
    calls = []
    clock = iter([0.0, 0.02])
    monkeypatch.setattr(module.time, 'monotonic', lambda: next(clock))

    class Stream:
        def __enter__(self): return iter([b': heartbeat\n'])
        def __exit__(self, *args): return False

    def open_stream(request, timeout):
        calls.append((request.get_method(), request.full_url, timeout))
        return Stream()

    monkeypatch.setattr(module.urllib.request, 'urlopen', open_stream)
    client = LatticeClient('http://local.invalid', 'synthetic-local-test', 'local.invalid')
    with pytest.raises(LatticeClientError, match='did not finish within 0.01 seconds'):
        client.wait('project-key', 'operation-key', 'project-fixture', timeout=.01)
    assert calls == [('GET', 'http://local.invalid/api/v1/projects/project-fixture/events/stream?after=0', 1.0)]
