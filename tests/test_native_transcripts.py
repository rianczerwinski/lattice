"""Planted local transcript bytes; no provider, network, or auth-home read."""
import base64
import hashlib
import json
import os
from pathlib import Path
import sys
import threading

import pytest

from lattice.execution import adapters
from lattice.execution.providers import antigravity

SESSION = '00000000-0000-4000-8000-000000000004'
OTHER = '00000000-0000-4000-8000-000000000099'
INIT = (json.dumps({'event': 'init', 'conversation_id': SESSION}) + '\n').encode()
FINAL = (json.dumps({'event': 'result', 'result': {'conversation_id': SESSION,
    'status': 'SUCCESS', 'response': '{"answer":"Example Domain"}',
    'structured_output': {'answer': 'Example Domain'}}}) + '\n').encode()
# Shape is a planted opaque transcript, not an asserted native transcript schema.
COMPACT = b'{"step":1,"truncated_fields":["output"],"tool":"read_url_content"}\n'
FULL = b'{"step":1,"tool":"read_url_content","url":"https://example.com/","output":"PLANTED-PAGE-RESULT Example Domain"}\n'
SCHEMA = {'type': 'object', 'properties': {'answer': {'type': 'string'}}, 'required': ['answer'], 'additionalProperties': False}


def unpack(raw):
    result = []
    for line in raw.splitlines():
        snap = json.loads(line)
        content = base64.b64decode(snap['content_base64'], validate=True)
        assert hashlib.sha256(content).hexdigest() == snap['sha256']
        assert len(content) == snap['byte_count']
        assert snap['conversation_id'] == SESSION
        result.append(content)
    return result


def snapshot_open(file):
    # Direct opener fixtures supply explicit credit; production uses the runner.
    from lattice.execution.process import MAX_MODEL_OUTPUT_BYTES, SidecarOutputLimit
    remaining = MAX_MODEL_OUTPUT_BYTES
    def reserve(size):
        nonlocal remaining
        if size > remaining:
            raise SidecarOutputLimit(size, remaining)
        remaining -= size
    return file.open_budgeted(reserve)


def setup_capture(tmp_path, init=INIT):
    isolated = tmp_path / 'native-state'
    isolated.mkdir()
    journal = tmp_path / 'journal'
    journal.mkdir()
    (journal / 'stdout.log').write_bytes(init)
    capture = antigravity.TranscriptCapture(isolated, journal)
    logs = isolated / 'home/.gemini/antigravity-cli/brain' / SESSION / '.system_generated/logs'
    logs.mkdir(parents=True)
    return capture, logs


def test_only_exact_files_and_identity_are_opened(tmp_path):
    capture, logs = setup_capture(tmp_path)
    (logs / 'transcript.jsonl').write_bytes(COMPACT)
    (logs / 'transcript_full.jsonl').write_bytes(FULL)
    # Credentials and other conversations are present, and must never be read.
    secret = capture.isolated / 'home/.gemini/antigravity-cli/oauth_creds.json'
    secret.write_bytes(b'PLANTED-AUTH-SECRET')
    unrelated = logs.parents[2] / OTHER / '.system_generated/logs'
    unrelated.mkdir(parents=True)
    (unrelated / 'transcript_full.jsonl').write_bytes(b'PLANTED-OTHER-HISTORY')
    files = capture.sidecars()
    assert set(files) == {'native-transcript.jsonl', 'native-transcript_full.jsonl', 'native-transcript-capture.jsonl'}
    observed = []
    for name in ('native-transcript.jsonl', 'native-transcript_full.jsonl'):
        with snapshot_open(files[name]) as source:
            observed.extend(unpack(source.read()))
    assert observed == [COMPACT, FULL]
    for path in (capture.status_path, files['native-transcript.jsonl'].spool, files['native-transcript_full.jsonl'].spool):
        raw = path.read_bytes()
        assert b'PLANTED-AUTH-SECRET' not in raw and b'PLANTED-OTHER-HISTORY' not in raw
    with pytest.raises(ValueError):
        antigravity._TranscriptFile(capture, 'oauth_creds.json')


@pytest.mark.parametrize('frame', [b'', INIT[:-1], b'{"event":', b'{"event":"result"}\n',
    b'{"event":"init","conversation_id":"../../oauth_creds.json"}\n',
    b'{"event":"init","conversation_id":"/tmp/leak"}\n',
    b'{"event":"init","conversation_id":"00000000-0000-4000-8000-000000000004","conversation_id":"evil"}\n',
    b'[]\n', b'\xff\n'])
def test_missing_partial_or_invalid_init_never_opens_a_transcript(tmp_path, frame):
    capture, logs = setup_capture(tmp_path, frame)
    (logs / 'transcript_full.jsonl').write_bytes(b'MUST-NOT-OPEN')
    file = capture.sidecars()['native-transcript_full.jsonl']
    with pytest.raises(OSError):
        snapshot_open(file)
    assert file.spool.read_bytes() == b''


@pytest.mark.parametrize('component', ['home', '.gemini', 'antigravity-cli', 'brain', SESSION, '.system_generated', 'logs', 'transcript_full.jsonl'])
def test_symlink_at_every_path_component_is_rejected(tmp_path, component):
    capture, logs = setup_capture(tmp_path)
    full = logs / 'transcript_full.jsonl'
    full.write_bytes(FULL)
    path = full
    while path.name != component:
        path = path.parent
    moved = tmp_path / 'redirected'
    path.rename(moved)  # Owned planted fixture only; no deletion.
    path.symlink_to(moved, target_is_directory=moved.is_dir())
    file = capture.sidecars()['native-transcript_full.jsonl']
    with pytest.raises(OSError):
        snapshot_open(file)
    assert file.spool.read_bytes() == b''
    assert json.loads(capture.status_path.read_bytes().splitlines()[-1])['state'] == 'unavailable'


@pytest.mark.parametrize('kind', ['hardlink', 'fifo', 'directory'])
def test_nonregular_or_linked_transcript_cannot_admit_credentials(tmp_path, kind):
    capture, logs = setup_capture(tmp_path)
    path = logs / 'transcript_full.jsonl'
    if kind == 'hardlink':
        credential = tmp_path / 'planted-credential'
        credential.write_bytes(b'NEVER-ADMIT')
        os.link(credential, path)
    elif kind == 'fifo':
        os.mkfifo(path)
    else:
        path.mkdir()
    file = capture.sidecars()['native-transcript_full.jsonl']
    with pytest.raises(OSError):
        snapshot_open(file)
    assert file.spool.read_bytes() == b''


def test_rewrites_empty_and_malformed_versions_are_preserved_without_interpretation(tmp_path):
    capture, logs = setup_capture(tmp_path)
    path = logs / 'transcript_full.jsonl'
    file = capture.sidecars()['native-transcript_full.jsonl']
    with pytest.raises(FileNotFoundError):
        snapshot_open(file)
    assert json.loads(capture.status_path.read_bytes().splitlines()[-1])['state'] == 'absent'
    versions = [b'', b'partial {', FULL, b'new-short-version']
    for content in versions:
        path.write_bytes(content)
        with snapshot_open(file) as source:
            assert unpack(source.read()) == versions[:versions.index(content) + 1]
    with snapshot_open(file) as source:
        assert unpack(source.read()) == versions  # unchanged bytes are not duplicated


def fixture_invoke(tmp_path, monkeypatch, *, tail='', raw=INIT + FINAL, on_sidecar=None, **options):
    empty = tmp_path / 'empty-home'
    empty.mkdir(exist_ok=True)
    monkeypatch.setattr(Path, 'home', classmethod(lambda cls: empty))
    monkeypatch.setattr(adapters.shutil, 'which', lambda _: sys.executable)
    monkeypatch.setattr(adapters, '_cli_version', lambda _: 'planted-transcript')
    monkeypatch.setattr(adapters, '_binary_sha256', lambda _: '0' * 64)
    monkeypatch.setattr(antigravity, 'capability_probe', lambda *a, **k: (True, 'fixture'))
    prepare = antigravity.prepare

    def command(**kwargs):
        native, prompt, cwd, env, files = prepare(**kwargs)
        logs = Path(env['HOME']) / '.gemini/antigravity-cli/brain' / SESSION / '.system_generated/logs'
        body = ('import os,sys,time\nfrom pathlib import Path\nsys.stdin.buffer.read()\n'
            + f'logs=Path({str(logs)!r}); logs.mkdir(parents=True)\n'
            + f'(logs/"transcript.jsonl").write_bytes({COMPACT!r})\n'
            + f'(logs/"transcript_full.jsonl").write_bytes({FULL!r})\n'
            + f'sys.stdout.buffer.write({raw!r}); sys.stdout.flush()\n' + tail)
        return [sys.executable, '-B', '-c', body], prompt, cwd, env, files

    monkeypatch.setattr(antigravity, 'prepare', command)
    profile = next(a for a in adapters.DEFAULT_ADAPTERS if a.provider_code == 'google')
    return adapters.invoke_subscription(profile, prompt='Planted transcript only', schema=SCHEMA,
        runs_dir=tmp_path / 'runs', subject='transcript-fixture', timeout=3, execution_profile='research-fresh',
        tools=['read_url'], network_policy='provider_managed', on_sidecar=on_sidecar, **options)


def test_real_runner_admits_transcripts_before_cleanup_and_keeps_terminal_parser(tmp_path, monkeypatch):
    admitted = {}
    def sidecar(name, offset, chunk, identity):
        current = admitted.setdefault(name, bytearray())
        assert len(current) == offset
        assert set(identity) == {'device', 'inode'}
        current.extend(chunk)
    payload, root = fixture_invoke(tmp_path, monkeypatch, on_sidecar=sidecar)
    assert payload == {'answer': 'Example Domain'}
    assert unpack(bytes(admitted['native-transcript_full.jsonl'])) == [FULL]
    assert unpack(bytes(admitted['native-transcript.jsonl'])) == [COMPACT]
    assert (root / 'sidecar-native-transcript_full.jsonl.observed.log').read_bytes() == admitted['native-transcript_full.jsonl']
    assert b'"state": "available"' in admitted['native-transcript-capture.jsonl']
    assert (root / 'stdout.log').read_bytes() == INIT + FINAL
    metadata = json.loads((root / 'request.json').read_bytes())['metadata']
    assert metadata['evidence_channels']['sidecar:native-transcript_full.jsonl']['continuity'] == 'observed-prefix'
    declaration = metadata['evidence_channels']['sidecar:native-transcript_full.jsonl']
    assert 'native-init-uuid' in declaration['native_source_template']
    assert declaration['source_path'].endswith('transcript_full.jsonl.snapshots.jsonl')
    assert declaration['encoding'] == 'AntigravityTranscriptSnapshot/1.0'
    assert not Path(metadata['isolation']['working_directory_path']).exists()


@pytest.mark.parametrize('outcome', ['cancel', 'malformed', 'changed-id'])
def test_interruption_and_bad_terminal_keep_already_exposed_transcript_bytes(tmp_path, monkeypatch, outcome):
    cancel = threading.Event()
    admitted = {}
    def sidecar(name, offset, chunk, identity):
        admitted.setdefault(name, bytearray()).extend(chunk)
        if outcome == 'cancel' and name == 'native-transcript_full.jsonl':
            cancel.set()
    raw = INIT + (b'{"event":' if outcome == 'cancel' else b'not-json\n' if outcome == 'malformed' else FINAL.replace(SESSION.encode(), OTHER.encode()))
    with pytest.raises(adapters.SubscriptionInvocationFailed) as failure:
        fixture_invoke(tmp_path, monkeypatch, raw=raw,
            tail='time.sleep(8)' if outcome == 'cancel' else '', on_sidecar=sidecar, cancel_event=cancel)
    assert failure.value.kind == ('operator_interruption' if outcome == 'cancel' else 'malformed_output')
    assert unpack(bytes(admitted['native-transcript_full.jsonl'])) == [FULL]
    assert (failure.value.journal / 'sidecar-native-transcript_full.jsonl.observed.log').read_bytes() == admitted['native-transcript_full.jsonl']
    assert (failure.value.journal / 'stdout.log').read_bytes() == raw


def test_replacement_operator_reads_prior_and_interrupted_transcripts_from_cas(tmp_path, monkeypatch):
    from lattice import Lattice, LatticeConfig, LatticeStore
    from lattice.contracts import AttemptState, DirectActorBinding, DraftCreate, ProjectCreate, ProviderRoute
    from lattice.execution.provider_evidence import initial_membership
    from lattice.observations import ObservationStore
    import time

    config = LatticeConfig(data_root=tmp_path / 'data', axisvi_root=None)
    store = LatticeStore(config)
    lattice = Lattice(store)
    project = store.create_project(ProjectCreate(title='Transcript boundary fixtures', purpose='No native call'))
    route = ProviderRoute(provider='google', harness='antigravity', model='gemini-3.8-flash-high', effort='high',
        execution_profile='research-fresh', tools=['read_url'], network_policy='provider_managed')
    attempts = []
    journals = []
    prior = None
    for ordinal in (1, 2):
        draft = store.create_draft(DraftCreate(project_id=project['project_id'], actor_binding=DirectActorBinding(), prompt='fixture', route=route))
        invocation = lattice.seal(draft['draft_id'])
        attempt = store.create_attempt(invocation['invocation_id'], f'exec-{ordinal}', 'fixture', int(time.time()) + 30)
        store.mark_attempt_running(attempt['attempt_id'])
        attempts.append(attempt['attempt_id'])
        observations = ObservationStore(store)
        cancel = threading.Event()

        def membership(root):
            journals.append(root)
            store.record_event(project_id=project['project_id'], event_type='attempt.journal', subject_type='attempt',
                subject_id=attempt['attempt_id'], payload={'invocation_id': invocation['invocation_id'], **initial_membership(root, store.blobs)})

        def admit(name, offset, chunk, source):
            observations.append(attempt['attempt_id'], f'sidecar:{name}', chunk, offset=offset, source=source, index=False)
            if ordinal == 2 and name == 'native-transcript_full.jsonl':
                cancel.set()

        options = {'on_journal': membership, 'on_sidecar': admit,
            'on_chunk': lambda channel, raw: observations.append(attempt['attempt_id'], channel, raw, index=False)}
        if ordinal == 1:
            payload, root = fixture_invoke(tmp_path, monkeypatch, **options)
            store.finish_successful_attempt(attempt['attempt_id'], response=json.dumps(payload), artifacts=[], journal_path=str(root), runtime_receipt={'fixture': True})
            prior = (root / 'sidecar-native-transcript_full.jsonl.observed.log').read_bytes()
        else:
            with pytest.raises(adapters.SubscriptionInvocationFailed) as failure:
                fixture_invoke(tmp_path, monkeypatch, raw=INIT, tail='time.sleep(8)', cancel_event=cancel, **options)
            assert failure.value.kind == 'operator_interruption'
            store.finish_attempt(attempt['attempt_id'], state=AttemptState.interrupted, failure_kind=failure.value.kind)
        monkeypatch.undo()

    replacement = LatticeStore(config)
    reader = ObservationStore(replacement)
    for identity, root in zip(attempts, journals):
        raw = reader.bytes(identity, 'sidecar:native-transcript_full.jsonl')
        assert unpack(raw) == [FULL]
        assert raw == (root / 'sidecar-native-transcript_full.jsonl.observed.log').read_bytes()
    assert prior == reader.bytes(attempts[0], 'sidecar:native-transcript_full.jsonl')
    assert replacement.get_attempt(attempts[0])['state'] == 'succeeded'
    assert replacement.get_attempt(attempts[1])['state'] == 'interrupted'


def test_terminal_only_stream_preserves_accepted_original_parser_behavior(tmp_path, monkeypatch):
    admitted = {}
    def admit(name, offset, raw, source):
        admitted.setdefault(name, bytearray()).extend(raw)
    payload, root = fixture_invoke(tmp_path, monkeypatch, raw=FINAL, on_sidecar=admit)
    assert payload == {'answer': 'Example Domain'}
    assert 'native-transcript_full.jsonl' not in admitted
    assert b'"state": "invalid-init"' in admitted['native-transcript-capture.jsonl']
    assert (root / 'stdout.log').read_bytes() == FINAL
