"""Planted byte/resource boundaries; no provider/auth-home/network access."""
import base64
import hashlib
import json
import os
from pathlib import Path
import sys
import threading

import pytest

from lattice.execution import adapters
from lattice.execution.process import ProcessOutputLimit, SidecarOutputLimit, run_bounded
from lattice.execution.providers import antigravity

SESSION = '00000000-0000-4000-8000-000000000006'
OTHER = '00000000-0000-4000-8000-000000000099'
INIT = (json.dumps({'event': 'init', 'conversation_id': SESSION}) + '\n').encode()
FINAL = (json.dumps({'event': 'result', 'result': {'conversation_id': SESSION, 'status': 'SUCCESS',
    'response': '{"answer":"Example Domain"}', 'structured_output': {'answer': 'Example Domain'}}}) + '\n').encode()


def setup(tmp_path):
    isolated = tmp_path / 'native-state'
    isolated.mkdir()
    journal = tmp_path / 'journal'
    journal.mkdir()
    (journal / 'stdout.log').write_bytes(INIT)
    capture = antigravity.TranscriptCapture(isolated, journal)
    logs = isolated / 'home/.gemini/antigravity-cli/brain' / SESSION / '.system_generated/logs'
    logs.mkdir(parents=True)
    return capture, logs, capture.sidecars()


def reconstruct(raw):
    """Independent snapshot-v1 reader, preserving incomplete tail as failure."""
    result = []
    assert not raw or raw.endswith(b'\n')
    for line in raw.splitlines():
        item = json.loads(line)
        data = base64.b64decode(item['content_base64'], validate=True)
        assert item['contract_version'] == 'AntigravityTranscriptSnapshot/1.0'
        assert item['conversation_id'] == SESSION
        assert item['file'] in antigravity.TranscriptCapture.names
        assert item['source_identity']['inode'] > 0
        assert hashlib.sha256(data).hexdigest() == item['sha256']
        assert len(data) == item['byte_count']
        result.append((item, data))
    return result


class Credit:
    def __init__(self, amount):
        self.remaining = amount
        self.consumed = 0

    def reserve(self, size):
        if size > self.remaining:
            raise SidecarOutputLimit(size, self.remaining)
        self.remaining -= size
        self.consumed += size


def read(file, credit):
    with file.open_budgeted(credit.reserve) as handle:
        return handle.read()


def test_growing_rewritten_versions_shared_credit_and_exact_reconstruction(tmp_path):
    capture, logs, files = setup(tmp_path)
    credit = Credit(20000)
    versions = [b'', b'partial {', b'x' * 600, b'y' * 100, b'z' * 1024]
    for name in capture.names:
        file = files['native-' + name]
        for i, content in enumerate(versions):
            (logs / name).write_bytes(content)
            raw = read(file, credit)
            assert [d for _, d in reconstruct(raw)] == versions[:i + 1]
        consumed = credit.consumed
        assert read(file, credit) == raw
        assert credit.consumed == consumed  # identical observed version is free
    assert credit.consumed == sum(files['native-' + n].spool.stat().st_size for n in capture.names)
    assert credit.consumed <= 20000


def test_exhaustion_precedes_encoding_and_staging_with_bounded_source_reads(tmp_path, monkeypatch):
    capture, logs, files = setup(tmp_path)
    file = files['native-transcript_full.jsonl']
    (logs / file.name).write_bytes(b'early')
    credit = Credit(900)
    prior = read(file, credit)
    (logs / file.name).write_bytes(b'g' * 300000)
    original = antigravity.os.fdopen
    reads = []

    class Reader:
        def __init__(self, handle): self.handle = handle
        def __enter__(self): return self
        def __exit__(self, *args): self.handle.close()
        def __getattr__(self, key): return getattr(self.handle, key)
        def read(self, size=-1):
            reads.append(size)
            assert 0 < size <= 49152
            return self.handle.read(size)

    def wrap(fd, mode):
        handle = original(fd, mode)
        return Reader(handle) if mode == 'rb' and os.fstat(fd).st_size == 300000 else handle

    monkeypatch.setattr(antigravity.os, 'fdopen', wrap)
    monkeypatch.setattr(antigravity.base64, 'b64encode', lambda _: pytest.fail('encoded before credit'))
    with pytest.raises(SidecarOutputLimit):
        read(file, credit)
    assert reads and max(reads) <= 49152
    assert file.spool.read_bytes() == prior
    status = json.loads(capture.status_path.read_bytes().splitlines()[-1])
    assert status['state'] == 'budget-exhausted'
    assert status['dropped_reason'] == 'shared-output-budget'
    assert status['consumed_bytes'] == status['dropped_bytes'] == 300000
    assert status['produced_bytes'] == 0
    assert status['remaining_credit'] == credit.remaining
    assert reconstruct(prior)[0][1] == b'early'


def test_exact_cost_and_large_valid_single_channel_are_accepted(tmp_path):
    capture, logs, files = setup(tmp_path)
    file = files['native-transcript_full.jsonl']
    content = b'abc' * 100000 + b'xy'
    (logs / file.name).write_bytes(content)
    refused = Credit(1)
    with pytest.raises(SidecarOutputLimit) as failure:
        read(file, refused)
    cost = failure.value.requested
    credit = Credit(cost)
    raw = read(file, credit)
    assert len(raw) == cost and credit.remaining == 0
    assert reconstruct(raw)[0][1] == content
    assert read(file, credit) == raw  # no separate per-channel allowance


def test_same_bytes_new_inode_preserves_native_file_identity(tmp_path):
    capture, logs, files = setup(tmp_path)
    file = files['native-transcript_full.jsonl']
    path = logs / file.name
    path.write_bytes(b'same')
    credit = Credit(4000)
    first = read(file, credit)
    path.rename(logs / 'retained-previous')
    path.write_bytes(b'same')
    items = reconstruct(read(file, credit))
    assert len(items) == 2
    assert items[0][0]['sha256'] == items[1][0]['sha256']
    assert items[0][0]['source_identity'] != items[1][0]['source_identity']
    assert first in file.spool.read_bytes()


def test_unbudgeted_staging_is_rejected(tmp_path):
    _, logs, files = setup(tmp_path)
    (logs / 'transcript.jsonl').write_bytes(b'no bypass')
    with pytest.raises(ValueError, match='shared runner credit'):
        files['native-transcript.jsonl'].open()
    assert files['native-transcript.jsonl'].spool.stat().st_size == 0


def test_interruption_and_false_snapshot_claim_preserve_earlier_version(tmp_path):
    capture, logs, files = setup(tmp_path)
    file = files['native-transcript_full.jsonl']
    path = logs / file.name
    path.write_bytes(b'completed-before-interruption')
    prior = read(file, Credit(3000))
    path.write_bytes(b'pending-request')
    def interrupted(size): raise InterruptedError('planted parent loss before staging')
    with pytest.raises(InterruptedError):
        file.open_budgeted(interrupted)
    assert file.spool.read_bytes() == prior
    assert reconstruct(prior)[0][1] == b'completed-before-interruption'
    for key, value in [('sha256', '0' * 64), ('conversation_id', OTHER), ('byte_count', 1)]:
        item = json.loads(prior)
        item[key] = value
        with pytest.raises(AssertionError):
            reconstruct((json.dumps(item) + '\n').encode())
    with pytest.raises(AssertionError): reconstruct(prior[:-1])


@pytest.mark.parametrize('fault', ['other-id', 'symlink', 'hardlink'])
def test_budgeted_entry_keeps_identity_path_and_auth_exclusion(tmp_path, fault):
    capture, logs, files = setup(tmp_path)
    secret = capture.isolated / 'home/.gemini/oauth_creds.json'
    secret.write_bytes(b'PLANTED-CREDENTIAL-NEVER-CAPTURE')
    unrelated = logs.parents[2] / OTHER / '.system_generated/logs'
    unrelated.mkdir(parents=True)
    (unrelated / 'transcript_full.jsonl').write_bytes(b'PLANTED-OTHER-CONVERSATION')
    path = logs / 'transcript_full.jsonl'
    if fault == 'other-id':
        (capture.journal / 'stdout.log').write_bytes(b'{"event":"init","conversation_id":"../../oauth_creds.json"}\n')
    elif fault == 'symlink': path.symlink_to(secret)
    else: os.link(secret, path)
    with pytest.raises(OSError): read(files['native-transcript_full.jsonl'], Credit(3000))
    assert files['native-transcript_full.jsonl'].spool.read_bytes() == b''
    assert b'PLANTED-CREDENTIAL' not in capture.status_path.read_bytes()
    assert b'PLANTED-OTHER-CONVERSATION' not in capture.status_path.read_bytes()


def test_runner_shares_stdout_credit_and_preserves_terminal_without_false_success(tmp_path):
    capture, logs, files = setup(tmp_path)
    (capture.journal / 'stdout.log').write_bytes(b'')
    admitted = {}
    def output(channel, raw):
        if channel == 'stdout':
            (logs / 'transcript.jsonl').write_bytes(b'early-complete')
            (logs / 'transcript_full.jsonl').write_bytes(b'f' * 10000)
    def sidecar(name, offset, raw, identity):
        data = admitted.setdefault(name, bytearray())
        assert len(data) == offset
        data.extend(raw)
    with pytest.raises(ProcessOutputLimit) as failure:
        run_bounded([sys.executable, '-B', '-c', f'import sys; sys.stdout.buffer.write({INIT + FINAL!r})'],
            timeout=2, stdout_journal=capture.journal / 'stdout.log', stderr_journal=capture.journal / 'stderr.log',
            observed_files=files, on_sidecar=sidecar, on_chunk=output, max_output_bytes=3000)
    assert failure.value.stdout.encode() == INIT + FINAL
    # A parseable successful terminal must not override failed evidence transport.
    assert antigravity.parse_stream_output(failure.value.stdout.encode()) == {'answer': 'Example Domain'}
    assert reconstruct(bytes(admitted['native-transcript.jsonl']))[0][1] == b'early-complete'
    assert files['native-transcript_full.jsonl'].spool.stat().st_size == 0
    assert sum(len(v) for v in admitted.values()) + len(INIT + FINAL) <= 3000
    assert b'shared-output-budget' in capture.status_path.read_bytes()


def test_real_runner_reserved_transport_is_not_double_charged_and_cancel_keeps_admission(tmp_path):
    capture, logs, files = setup(tmp_path)
    (logs / 'transcript_full.jsonl').write_bytes(b'durable-tool-result')
    cancel = threading.Event()
    admitted = {}
    # Use one source and no status so the exact shared boundary is observable.
    file = files['native-transcript_full.jsonl']
    with pytest.raises(SidecarOutputLimit) as request:
        read(file, Credit(1))
    cost = request.value.requested
    from lattice.execution.process import ProcessCancelled
    def sidecar(name, offset, raw, identity):
        admitted.setdefault(name, bytearray()).extend(raw)
        cancel.set()
    with pytest.raises(ProcessCancelled):
        run_bounded([sys.executable, '-B', '-c', 'import time; time.sleep(3)'], timeout=2,
            stdout_journal=capture.journal / 'stdout.log', stderr_journal=capture.journal / 'stderr.log',
            observed_files={'native-transcript_full.jsonl':file}, on_sidecar=sidecar,
            max_output_bytes=cost, cancel_event=cancel)
    raw = bytes(admitted['native-transcript_full.jsonl'])
    assert len(raw) == cost
    assert reconstruct(raw)[0][1] == b'durable-tool-result'
    assert raw == (capture.journal / 'sidecar-native-transcript_full.jsonl.observed.log').read_bytes()


def test_fixture_adapter_maps_budget_failure_without_claiming_terminal_success(tmp_path, monkeypatch):
    # Exercise the installed adapter seam with a local fixture executable only.
    empty = tmp_path / 'empty-home'; empty.mkdir()
    monkeypatch.setattr(Path, 'home', classmethod(lambda cls: empty))
    monkeypatch.setattr(adapters.shutil, 'which', lambda _: sys.executable)
    monkeypatch.setattr(adapters, '_cli_version', lambda _: 'planted')
    monkeypatch.setattr(adapters, '_binary_sha256', lambda _: '0' * 64)
    monkeypatch.setattr(antigravity, 'capability_probe', lambda *a, **k: (True, 'fixture'))
    original_prepare = antigravity.prepare
    def prepare(**kwargs):
        _, prompt, cwd, env, files = original_prepare(**kwargs)
        logs = Path(env['HOME']) / '.gemini/antigravity-cli/brain' / SESSION / '.system_generated/logs'
        code = f'from pathlib import Path\nimport sys\nsys.stdin.read()\np=Path({str(logs)!r});p.mkdir(parents=True)\n(p/"transcript_full.jsonl").write_bytes(b"x"*10000)\nsys.stdout.buffer.write({INIT + FINAL!r})\nsys.stdout.flush()'
        return [sys.executable, '-B', '-c', code], prompt, cwd, env, files
    monkeypatch.setattr(antigravity, 'prepare', prepare)
    actual_run = adapters.run_bounded
    def bounded(*args, **kwargs):
        kwargs['max_output_bytes'] = 2500
        return actual_run(*args, **kwargs)
    monkeypatch.setattr(adapters, 'run_bounded', bounded)
    profile = next(a for a in adapters.DEFAULT_ADAPTERS if a.provider_code == 'google')
    with pytest.raises(adapters.SubscriptionInvocationFailed) as failure:
        adapters.invoke_subscription(profile, prompt='Planted', schema={'type':'object','properties':{'answer':{'type':'string'}},'required':['answer']},
            runs_dir=tmp_path / 'runs', subject='budget-fixture', timeout=2, execution_profile='research-fresh',
            tools=['read_url'], network_policy='provider_managed')
    assert failure.value.kind == 'output_limit'


def test_rewrite_during_reserved_staging_rejects_new_version_keeps_prior(tmp_path, monkeypatch):
    capture, logs, files = setup(tmp_path)
    file = files['native-transcript_full.jsonl']
    path = logs / file.name
    path.write_bytes(b'earlier-admitted')
    credit = Credit(4000)
    prior = read(file, credit)
    path.write_bytes(b'new-version')
    original = antigravity.base64.b64encode
    def rewrite(raw):
        path.write_bytes(b'changed-while-staging')
        return original(raw)
    monkeypatch.setattr(antigravity.base64, 'b64encode', rewrite)
    with pytest.raises(OSError, match='changed while staging'):
        read(file, credit)
    spool = file.spool.read_bytes()
    assert spool.startswith(prior)
    assert len(spool) <= credit.consumed
    assert reconstruct(prior)[0][1] == b'earlier-admitted'
    with pytest.raises(AssertionError): reconstruct(spool)
    assert b'unstable-source' in capture.status_path.read_bytes()


def test_replacement_operator_retrieves_completed_snapshot_from_cas_after_budget_refusal(tmp_path):
    from lattice import Lattice, LatticeConfig, LatticeStore
    from lattice.contracts import AttemptState, DirectActorBinding, DraftCreate, ProjectCreate, ProviderRoute
    from lattice.observations import ObservationStore
    import time
    config = LatticeConfig(data_root=tmp_path / 'data', axisvi_root=None)
    store = LatticeStore(config)
    lattice = Lattice(store)
    project = store.create_project(ProjectCreate(title='Budget fixture', purpose='Planted bytes only'))
    route = ProviderRoute(provider='google', harness='antigravity', model='gemini-3.8-flash-high', effort='high',
        execution_profile='research-fresh', tools=['read_url'], network_policy='provider_managed')
    draft = store.create_draft(DraftCreate(project_id=project['project_id'], actor_binding=DirectActorBinding(), prompt='fixture', route=route))
    invocation = lattice.seal(draft['draft_id'])
    attempt = store.create_attempt(invocation['invocation_id'], 'budget-fixture', 'fixture', int(time.time()) + 30)
    store.mark_attempt_running(attempt['attempt_id'])
    capture, logs, files = setup(tmp_path)
    file = files['native-transcript_full.jsonl']
    path = logs / file.name
    path.write_bytes(b'completed-result-before-refusal')
    credit = Credit(1500)
    raw = read(file, credit)
    ObservationStore(store).append(attempt['attempt_id'], 'sidecar:native-transcript_full.jsonl', raw,
        offset=0, source={'device':1,'inode':2}, index=False)
    path.write_bytes(b'z' * 10000)
    with pytest.raises(SidecarOutputLimit): read(file, credit)
    store.finish_attempt(attempt['attempt_id'], state=AttemptState.failed, failure_kind='output_limit')
    replacement = LatticeStore(config)
    retrieved = ObservationStore(replacement).bytes(attempt['attempt_id'], 'sidecar:native-transcript_full.jsonl')
    assert retrieved == raw
    assert reconstruct(retrieved)[0][1] == b'completed-result-before-refusal'
    assert replacement.get_attempt(attempt['attempt_id'])['state'] == 'failed'


def test_two_snapshot_channels_compete_with_stdout_for_one_lifetime_credit(tmp_path):
    capture, logs, files = setup(tmp_path)
    (capture.journal / 'stdout.log').write_bytes(b'')
    admitted = {}
    def output(channel, raw):
        if channel == 'stdout':
            for name in capture.names: (logs / name).write_bytes(b'x' * 800)
    def sidecar(name, offset, raw, identity): admitted.setdefault(name, bytearray()).extend(raw)
    with pytest.raises(ProcessOutputLimit):
        run_bounded([sys.executable, '-B', '-c', f'import sys; sys.stdout.buffer.write({INIT + FINAL!r})'],
            timeout=2, stdout_journal=capture.journal / 'stdout.log', stderr_journal=capture.journal / 'stderr.log',
            observed_files=files, on_sidecar=sidecar, on_chunk=output, max_output_bytes=2500)
    assert len(reconstruct(bytes(admitted['native-transcript.jsonl']))) == 1
    assert files['native-transcript_full.jsonl'].spool.stat().st_size == 0
    assert sum(len(v) for v in admitted.values()) + len(INIT + FINAL) <= 2500


def test_repeated_rewrites_never_stage_more_than_lifetime_credit(tmp_path):
    capture, logs, files = setup(tmp_path)
    credit = Credit(4000)
    versions = {name:[] for name in capture.names}
    for index in range(30):
        name = capture.names[index % 2]
        content = str(index).encode() * (100 + index)
        path = logs / name
        path.write_bytes(content)
        file = files['native-' + name]
        before = file.spool.read_bytes()
        try:
            raw = read(file, credit)
        except SidecarOutputLimit:
            assert file.spool.read_bytes() == before
            break
        versions[name].append(content)
        assert [d for _, d in reconstruct(raw)] == versions[name]
    else: pytest.fail('repeated versions escaped shared credit')
    assert sum(files['native-' + n].spool.stat().st_size for n in capture.names) == credit.consumed <= 4000
