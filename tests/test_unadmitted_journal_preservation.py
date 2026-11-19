"""A failed initializer is retained evidence, not a missing admitted checkpoint."""
import hashlib
from importlib.metadata import PackageNotFoundError
import time

import pytest

from lattice import diagnostics, snapshot
from lattice.contracts import AttemptState, DraftCreate
from lattice.execution import checkpoint
from lattice.execution.journal import create_run_journal, finish_run_journal
from lattice.observations import ObservationStore
from conftest import completed_invocation


def initialize(env):
    draft = env['store'].create_draft(DraftCreate(project_id=env['project']['project_id'],
        role_session_id=env['session']['role_session_id'], route=env['route'], prompt='Retained first request.'))
    invocation = env['lattice'].seal(draft['draft_id'])
    attempt = env['store'].create_attempt(invocation['invocation_id'], 'initializer:'+invocation['invocation_id'], 'fixture-boot', int(time.time()) + 60)
    journal = create_run_journal('codex', subject=invocation['invocation_id'], model=env['route'].model,
        effort='low', timeout=5, runs_dir=env['config'].runs)
    return attempt, journal


def fail_before_checkpoint(env, monkeypatch, *, extra_prompts=False):
    attempt, journal = initialize(env)
    with monkeypatch.context() as patch:
        patch.setattr(checkpoint, 'version', lambda _name: (_ for _ in ()).throw(PackageNotFoundError('lattice')))
        with pytest.raises(PackageNotFoundError):
            checkpoint.bind_request(journal, prompt='Retained first request.', response_format='json-schema', resume_strategy='codex',
                provider_prompt='Provider-specific input' if extra_prompts else None,
                system_prompt='Retained system input' if extra_prompts else None)
    env['store'].finish_attempt(attempt['attempt_id'], state=AttemptState.failed,
        failure_kind='harness_failure', error_text='PackageNotFoundError: No package metadata was found for lattice')
    assert journal.request.is_file() and not journal.checkpoint.exists() and not journal.continuation.exists()
    return attempt, journal


def roster(root):
    return {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest() for p in root.rglob('*') if p.is_file()}


@pytest.mark.parametrize('extra_prompts', [False, True])
def test_failed_initializer_roundtrips_without_rewriting_evidence(lattice_env, tmp_path, monkeypatch, extra_prompts):
    env = lattice_env
    _, journal = fail_before_checkpoint(env, monkeypatch, extra_prompts=extra_prompts)
    accepted = completed_invocation(env, 'Later accepted work', 'Preserve this accepted response.')
    interrupted, partial = initialize(env)
    checkpoint.bind_request(partial, prompt='Retained first request.', response_format='json-schema', resume_strategy='codex')
    env['store'].record_event(project_id=env['project']['project_id'], event_type='attempt.journal',
        subject_type='attempt', subject_id=interrupted['attempt_id'], payload={'path': str(partial.root),
        'request_ref': 'lattice:blob/' + env['store'].blobs.put(partial.request.read_bytes())})
    admitted = b'{"type":"turn.started"}\n'
    ObservationStore(env['store']).append(interrupted['attempt_id'], 'stdout', admitted, index=False)
    partial.stdout.write_bytes(admitted)
    checkpoint.observe_chunk(partial.root, 'stdout', admitted)
    finish_run_journal(partial, 'interrupted')
    env['store'].finish_attempt(interrupted['attempt_id'], state=AttemptState.interrupted, failure_kind='operator_interruption')
    original = roster(journal.root)
    interrupted_original = roster(partial.root)
    assessed = diagnostics.assess_data_root(env['config'].data_root)
    assert assessed['model_runs']['unadmitted_initializer_count'] == 1
    saved = snapshot.create_snapshot(env['config'].data_root, reason='failed-initializer-preservation',
        source_revision='fixture', schema_version=None, state_digest=None)
    restored = tmp_path / 'restored'
    snapshot.restore_snapshot(saved, restored)
    assert roster(restored / 'model-runs' / journal.root.name) == original
    assert roster(journal.root) == original
    assert roster(restored / 'model-runs' / partial.root.name) == interrupted_original
    assert roster(partial.root) == interrupted_original
    report = diagnostics.assess_data_root(restored)
    assert report['model_runs']['unadmitted_initializer_count'] == 1
    with diagnostics._connect_read_only(restored / 'lattice.sqlite3') as db:
        assert db.execute('SELECT output_block_id FROM invocations WHERE invocation_id=?',
            (accepted['invocation_id'],)).fetchone()[0] == accepted['output_block_id']
        assert db.execute('SELECT state FROM attempts WHERE attempt_id=?', (interrupted['attempt_id'],)).fetchone()[0] == 'interrupted'
        digest = db.execute('SELECT content_sha256 FROM context_blocks WHERE block_id=?', (accepted['output_block_id'],)).fetchone()[0]
        assert (restored/'blobs'/digest[:2]/digest).read_bytes() == b'Preserve this accepted response.'
    partial_digest = hashlib.sha256(admitted).hexdigest()
    assert (restored/'blobs'/partial_digest[:2]/partial_digest).read_bytes() == admitted


@pytest.mark.parametrize('binding', ['event', 'event-id', 'attempt-path'])
def test_missing_admitted_checkpoint_is_not_reclassified(lattice_env, binding):
    env = lattice_env
    attempt, journal = initialize(env)
    checkpoint.bind_request(journal, prompt='Retained first request.', response_format='json-schema', resume_strategy='codex')
    if binding in {'event', 'event-id'}:
        env['store'].record_event(project_id=env['project']['project_id'], event_type='attempt.journal',
            subject_type='attempt', subject_id=attempt['attempt_id'], payload={'path': str(journal.root) if binding == 'event' else '/other/diagnostic',
            'journal_id': journal.root.name,
            'request_ref': 'lattice:blob/' + env['store'].blobs.put(journal.request.read_bytes())})
    env['store'].finish_attempt(attempt['attempt_id'], state=AttemptState.failed,
        failure_kind='harness_failure', journal_path=str(journal.root) if binding == 'attempt-path' else None)
    journal.checkpoint.unlink()
    journal.continuation.unlink()
    with pytest.raises(OSError, match='checkpoint pair is incomplete'):
        diagnostics.assess_data_root(env['config'].data_root)


@pytest.mark.parametrize('fault', ['provider-output', 'stderr', 'progress', 'changed-prompt', 'changed-subject', 'extra-file', 'terminal', 'continuation'])
def test_nonempty_or_unbound_fragments_remain_refusals(lattice_env, monkeypatch, fault):
    env = lattice_env
    _, journal = fail_before_checkpoint(env, monkeypatch)
    if fault == 'provider-output':
        journal.stdout.write_bytes(b'Unqualified provider activity\n')
    elif fault == 'stderr':
        journal.stderr.write_bytes(b'Unqualified provider activity\n')
    elif fault == 'progress':
        journal.progress.write_bytes(b'{"channel":"stdout"}\n')
    elif fault == 'changed-prompt':
        journal.prompt.write_text('Different bytes')
    elif fault == 'changed-subject':
        import json
        request = json.loads(journal.request.read_text())
        request['subject'] = 'different invocation'
        journal.request.write_text(json.dumps(request))
    elif fault == 'extra-file':
        (journal.root/'unclassified-output').write_text('Not an initializer input')
    else:
        (journal.root/(fault+'.json')).write_text('{}')
    with pytest.raises(OSError):
        diagnostics.assess_data_root(env['config'].data_root)


def test_no_relief_without_complete_admission_census(lattice_env, monkeypatch):
    _, journal = fail_before_checkpoint(lattice_env, monkeypatch)
    with pytest.raises(OSError, match='checkpoint pair is incomplete'):
        diagnostics._assess_model_runs(journal.root.parent)


def test_initializer_relief_cannot_hide_missing_admitted_blob(lattice_env, monkeypatch):
    env = lattice_env
    fail_before_checkpoint(env, monkeypatch)
    accepted = completed_invocation(env, 'Accepted work', 'Irreplaceable accepted response.')
    with env['store']._connect() as db:
        digest = db.execute('SELECT content_sha256 FROM context_blocks WHERE block_id=?',
            (accepted['output_block_id'],)).fetchone()[0]
    (env['config'].data_root / 'blobs' / digest[:2] / digest).unlink()
    with pytest.raises(OSError, match='missing blob'):
        diagnostics.assess_data_root(env['config'].data_root)
