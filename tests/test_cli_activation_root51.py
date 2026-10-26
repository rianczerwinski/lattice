"""Root51: terminal legacy journals retain their raw validation contract."""
import hashlib
import json
import time

import pytest

from lattice import cli, snapshot, LatticeConfig, LatticeStore
from lattice.contracts import AttemptState, DraftCreate, ProjectCreate
from lattice.execution import bind_request, create_run_journal
from lattice.execution.checkpoint import observe_chunk
from lattice.execution.journal import finish_run_journal
from lattice.observations import ObservationStore
from test_snapshot_active import provider


@pytest.mark.parametrize('mixed', [False, True], ids=['legacy-terminal', 'mixed-declared-legacy'])
def test_doctor_restored_terminal_legacy_keeps_raw_validation(lattice_env, tmp_path, mixed):
    env = lattice_env
    store = env['store']
    expected = None
    if mixed:
        _, declared, expected, _ = provider(env)
        (declared/'start.json').write_text(json.dumps({'event': 'start', 'invocation_id': declared.name}))
        (declared/'progress.jsonl').write_bytes(b'{"unfinished":')

    # Same supported terminal membership shape as test_snapshot_restore_boundary:
    # path and request_ref only, without a declared provider evidence contract.
    draft = store.create_draft(DraftCreate(project_id=env['project']['project_id'], role_session_id=env['session']['role_session_id'], prompt='legacy terminal frontier', route=env['route']))
    invocation = env['lattice'].seal(draft['draft_id'])
    attempt = store.create_attempt(invocation['invocation_id'], 'legacy-terminal', 'old-boot', int(time.time()) + 100)
    journal = create_run_journal('codex', subject=invocation['invocation_id'], model='fixture', effort='high', timeout=5, runs_dir=env['config'].runs)
    bind_request(journal, prompt='legacy terminal frontier', response_format='json-schema', resume_strategy='codex')
    membership = {'path': str(journal.root), 'request_ref': 'lattice:blob/' + store.blobs.put(journal.request.read_bytes())}
    store.record_event(project_id=env['project']['project_id'], event_type='attempt.journal', subject_type='attempt', subject_id=attempt['attempt_id'], payload=membership)
    admitted = b'{"type":"turn.started"}\n'
    ObservationStore(store).append(attempt['attempt_id'], 'stdout', admitted, index=False)
    journal.stdout.write_bytes(admitted)
    observe_chunk(journal.root, 'stdout', admitted)
    finish_run_journal(journal, 'interrupted')
    store.finish_attempt(attempt['attempt_id'], state=AttemptState.interrupted, failure_kind='operator_interruption')

    saved = snapshot.create_online_snapshot(env['config'].data_root, reason='doctor-terminal-legacy')
    destination = tmp_path/'restored'
    snapshot.restore_snapshot(saved, destination)
    config = LatticeConfig(data_root=destination, axisvi_root=None)
    before = cli._database_status(config)
    assert before['model_runs']['run_count'] == 1 + int(mixed)
    assert before['model_runs']['terminal_count'] == 1
    assert before['model_runs']['historical_diagnostic_count'] == int(mixed)
    restored = destination/'model-runs'/journal.root.name
    assert (restored/'stdout.log').read_bytes() == admitted

    # Legacy raw data has no declared admission guarantee and must stay strict.
    progress = (restored/'progress.jsonl').read_bytes()
    (restored/'progress.jsonl').write_bytes(b'{"unfinished":')
    with pytest.raises(OSError, match='progress journal has invalid JSON'):
        cli._database_status(config)
    (restored/'progress.jsonl').write_bytes(progress)
    (restored/'prompt.txt').write_text('changed legacy prompt')
    with pytest.raises(OSError, match='checkpoint binding failed'):
        cli._database_status(config)
    (restored/'prompt.txt').write_bytes(journal.prompt.read_bytes())

    successor = LatticeStore(config)
    successor.create_project(ProjectCreate(title='Later work', purpose='valid restored history extension'))
    after = cli._database_status(config)
    assert after['state_digest'] != before['state_digest']
    assert after['model_runs'] == before['model_runs']
    if mixed:
        digest = hashlib.sha256(expected['stdout']).hexdigest()
        (destination/'blobs'/digest[:2]/digest).write_bytes(b'corrupt admitted CAS')
        with pytest.raises(OSError):
            cli._database_status(config)
